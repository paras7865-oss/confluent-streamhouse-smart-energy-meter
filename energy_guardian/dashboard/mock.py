"""Offline feed for the dashboard (`uv run dashboard --mock`): no Kafka, no keys.

It plays the real simulated morning (`simulator.morning`) and stands in for the pipeline with
plain Python that follows the same rules as `pipeline/01` and `pipeline/02`: 5-reading windows, a
spike when a window jumps well above the last one, sustained load above 1500 W, power mismatch
under 0.5, standing conditions checked on the half hour. The "agent" is a rule that follows the
priority order in `pipeline/04`, so the decisions match the scenario table in docs/walkthrough.md.

`events_for_morning` is a pure generator, which is what the tests drive.
"""

from __future__ import annotations

import time
from collections.abc import Iterator

from energy_guardian.dashboard.state import GridState
from energy_guardian.households import HOUSEHOLDS, Household, clock, minutes
from energy_guardian.simulator import DEFAULT_START, WINDOW_SEC, morning

END = "10:00"
SECONDS_PER_MINUTE = 1.0
PAUSE_BETWEEN_MORNINGS_SEC = 5
TRAINING_WINDOWS = 12  # like the real detector, say nothing for a meter's first windows
SPIKE_JUMP_W = 600
SUSTAINED_W = 1500
AGENT_DELAY_MINUTES = 3  # the real agent takes a few seconds per decision

BY_ID = {house.meter_id: house for house in HOUSEHOLDS}


def profile_record(house: Household) -> dict:
    return {
        "meter_id": house.meter_id,
        "household_name": house.household_name,
        "city": house.city,
        "sanctioned_load_w": house.sanctioned_load_w,
        "tariff_plan": house.tariff_plan,
        "known_appliances": house.known_appliances,
    }


def running_long_past_usual(house: Household, minute: int) -> str | None:
    """Name of an appliance still on more than 30 minutes after its usual hours end, if any."""
    usual_end = {a.name: minutes(a.usual_end) for a in house.appliances}
    for run in house.runs_today:
        if minutes(run.start) <= minute < minutes(run.end) and minute > usual_end[run.appliance] + 30:
            return run.appliance
    return None


def decide(house: Household, signal: dict, minute: int) -> dict:
    """Stand in for the energy_guardian agent: the same priority order as its prompt."""
    power, limit = signal["avg_power_w"], house.sanctioned_load_w
    late = running_long_past_usual(house, minute)
    message = None
    if "POWER_MISMATCH" in signal["signals"]:
        decision = "FLAG_UTILITY"
        reason = (
            f"The meter reports {power:.0f} W while voltage x current is about "
            f"{signal['avg_voltage_v'] * signal['avg_current_a']:.0f} VA, a ratio of {signal['pf_ratio']:.2f} "
            "against a normal 0.95, which points to tampering or a faulty meter."
        )
    elif power >= 0.9 * limit:
        decision = "NOTIFY_HOUSEHOLD"
        reason = f"The load is {power / 1000:.1f} kW, {100 * power / limit:.0f} percent of the {limit} W sanctioned load."
        message = (
            f"You are drawing {power / 1000:.1f} kW on a {limit / 1000:.0f} kW connection. "
            "Switch off one heavy appliance to avoid a penalty."
        )
    elif late:
        decision = "NOTIFY_HOUSEHOLD"
        reason = f"The {late} is still running at {signal['household_clock']}, long past its usual hours."
        message = f"Your {late} still seems to be on. Switch it off if you do not need it, to avoid a higher bill."
    else:
        decision = "IGNORE"
        reason = "The load matches known appliances running in their usual hours, well under the sanctioned load."
    return {
        "meter_id": house.meter_id,
        "household_name": house.household_name,
        "household_clock": signal["household_clock"],
        "signals": signal["signals"],
        "avg_power_w": power,
        "sanctioned_load_w": limit,
        "pf_ratio": signal["pf_ratio"],
        "decision": decision,
        "reason": reason,
        "household_message": message,
        "agent_status": "SUCCESS",
        "raw_response": f"Decision: {decision}\nReason: {reason}\nHousehold Message: {message or 'N/A'}",
    }


def events_for_morning(seed: int = 42, start: str = DEFAULT_START, end: str = END) -> Iterator[tuple[int, str, dict]]:
    """Yield (minute, kind, record) for one morning, in order.

    kind is one of: profile, reading, features, signal, action.
    """
    for house in HOUSEHOLDS:
        yield minutes(start), "profile", profile_record(house)

    window: dict[str, list[dict]] = {house.meter_id: [] for house in HOUSEHOLDS}
    previous_avg: dict[str, float] = {}
    windows_seen = dict.fromkeys(window, 0)
    pending: list[tuple[int, dict]] = []  # (minute due, action)

    for minute, readings in morning(start, end, seed):
        for due, action in [p for p in pending if p[0] <= minute]:
            yield minute, "action", action
        pending = [p for p in pending if p[0] > minute]

        for reading in readings:
            yield minute, "reading", reading
            meter = reading["meter_id"]
            window[meter].append(reading)
            if len(window[meter]) < WINDOW_SEC:
                continue
            rows, window[meter] = window[meter], []
            house = BY_ID[meter]
            avg_power = sum(r["power_w"] for r in rows) / len(rows)
            pf_ratio = sum(r["power_w"] for r in rows) / sum(r["voltage_v"] * r["current_a"] for r in rows)
            trained = windows_seen[meter] >= TRAINING_WINDOWS
            expected_max = previous_avg[meter] + SPIKE_JUMP_W if trained else None
            is_spike = trained and avg_power > expected_max
            previous_avg[meter] = avg_power
            windows_seen[meter] += 1
            features = {
                "meter_id": meter,
                "household_clock": rows[-1]["household_clock"],
                "window_start": clock(minute - WINDOW_SEC + 1),
                "avg_power_w": round(avg_power, 1),
                "max_power_w": max(r["power_w"] for r in rows),
                "avg_voltage_v": round(sum(r["voltage_v"] for r in rows) / len(rows), 1),
                "avg_current_a": round(sum(r["current_a"] for r in rows) / len(rows), 2),
                "pf_ratio": round(pf_ratio, 3),
                "expected_max_power_w": round(expected_max, 1) if expected_max is not None else None,
                "is_spike": bool(is_spike),
                "is_sustained_load": avg_power > SUSTAINED_W,
                "is_power_mismatch": pf_ratio < 0.5,
            }
            yield minute, "features", features

            near_limit = avg_power >= 0.9 * house.sanctioned_load_w
            standing = features["is_sustained_load"] or features["is_power_mismatch"] or near_limit
            half_hour = (minute - WINDOW_SEC + 1) % 30 == 0
            if not (is_spike or (standing and half_hour)):
                continue
            names = [
                name
                for name, on in (
                    ("SPIKE", is_spike),
                    ("SUSTAINED_LOAD", features["is_sustained_load"]),
                    ("NEAR_OR_OVER_SANCTIONED_LOAD", near_limit),
                    ("POWER_MISMATCH", features["is_power_mismatch"]),
                )
                if on
            ]
            signal = {
                **{k: features[k] for k in ("meter_id", "household_clock", "window_start", "avg_power_w", "max_power_w")},
                "signals": ", ".join(names),
                "expected_max_power_w": features["expected_max_power_w"],
                "avg_voltage_v": features["avg_voltage_v"],
                "avg_current_a": features["avg_current_a"],
                "pf_ratio": features["pf_ratio"],
                **{k: v for k, v in profile_record(house).items() if k != "meter_id"},
            }
            yield minute, "signal", signal
            pending.append((minute + AGENT_DELAY_MINUTES, decide(house, signal, minute)))

    for _, action in pending:
        yield minutes(end), "action", action


def run_mock(state: GridState, stop, seconds_per_minute: float = SECONDS_PER_MINUTE) -> None:
    """Play mornings into `state` until `stop` is set. A new morning starts with a clean board."""
    routes = {
        "profile": state.update_profile,
        "reading": state.update_reading,
        "features": state.update_features,
        "signal": state.add_signal,
        "action": state.add_action,
    }
    while not stop.is_set():
        began = time.time()
        first = None
        for minute, kind, record in events_for_morning():
            if stop.is_set():
                return
            first = minute if first is None else first
            wait = began + (minute - first) * seconds_per_minute - time.time()
            if wait > 0 and stop.wait(wait):
                return
            routes[kind](record)
        stop.wait(PAUSE_BETWEEN_MORNINGS_SEC)
