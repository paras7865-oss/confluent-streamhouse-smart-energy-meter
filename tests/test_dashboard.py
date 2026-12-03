"""The dashboard's state object and its offline feed (no network, no Kafka)."""

import json
import re
from collections import Counter
from datetime import datetime

from energy_guardian import config
from energy_guardian.dashboard import mock
from energy_guardian.dashboard.state import DECISIONS, MAX_ACTIONS, MAX_SIGNALS, PROFILE_FIELDS, GridState
from energy_guardian.households import HOUSEHOLDS, minutes
from energy_guardian.pipeline import PIPELINE_DIR

EVENTS = list(mock.events_for_morning())


def of_kind(kind: str) -> list[tuple[int, dict]]:
    return [(minute, record) for minute, k, record in EVENTS if k == kind]


def final_select_columns(prefix: str) -> set[str]:
    (path,) = PIPELINE_DIR.glob(f"{prefix}-*.sql")
    text = path.read_text(encoding="utf-8")
    final = text[text.rindex("\nSELECT") + len("\nSELECT") : text.rindex("\nFROM")]
    # Split on top-level commas only: CONCAT_WS(...) and REGEXP_EXTRACT(...) contain commas of their own.
    parts, depth, current = [], 0, ""
    for char in final:
        depth += char == "("
        depth -= char == ")"
        if char == "," and depth == 0:
            parts.append(current)
            current = ""
        else:
            current += char
    parts.append(current)
    names = set()
    for part in (p.strip() for p in parts):
        names.add(re.split(r"\bAS\s+", part)[-1].strip("` \n") if re.search(r"\bAS\s", part) else part.split(".")[-1].strip("` \n"))
    return names


def table_columns(filename: str) -> set[str]:
    return set(re.findall(r"^  `(\w+)` ", (config.SQL_DIR / filename).read_text(encoding="utf-8"), flags=re.MULTILINE))


# ---- the mock produces records shaped like the real topics ------------------


def test_mock_records_have_exactly_the_real_columns():
    assert set(of_kind("reading")[0][1]) | {"event_time"} == table_columns("01-source-meter-readings.sql")
    assert set(of_kind("profile")[0][1]) == table_columns("02-source-household-profile.sql")
    assert set(of_kind("features")[0][1]) == final_select_columns("01")
    assert set(of_kind("signal")[0][1]) == final_select_columns("02")
    assert set(of_kind("action")[0][1]) == final_select_columns("05")


def test_state_reads_only_columns_the_topics_have():
    assert set(PROFILE_FIELDS) <= table_columns("02-source-household-profile.sql")
    assert set(PROFILE_FIELDS) <= final_select_columns("02")


# ---- the mock follows the scenario table -------------------------------------


def decisions_for(meter: str) -> list[tuple[int, str]]:
    return [(minutes(a["household_clock"]), a["decision"]) for _, a in of_kind("action") if a["meter_id"] == meter]


def test_every_decision_is_one_of_the_three():
    assert {a["decision"] for _, a in of_kind("action")} == set(DECISIONS)
    assert len(of_kind("action")) == len(of_kind("signal"))


def test_m001_is_always_ignored():
    assert decisions_for("M001") and {d for _, d in decisions_for("M001")} == {"IGNORE"}


def test_m002_is_ignored_at_first_then_notified_after_half_past_seven():
    decisions = decisions_for("M002")
    assert all(d == "IGNORE" for at, d in decisions if at < minutes("07:30"))
    late = [d for at, d in decisions if at >= minutes("07:30")]
    assert late and set(late) == {"NOTIFY_HOUSEHOLD"}


def test_m003_is_notified_once_the_geyser_joins_the_ac():
    decisions = decisions_for("M003")
    assert all(d == "IGNORE" for at, d in decisions if at < minutes("06:45"))
    assert "NOTIFY_HOUSEHOLD" in [d for at, d in decisions if minutes("06:45") <= at < minutes("07:35")]


def test_m004_is_flagged_from_seven_with_no_message_to_the_household():
    flagged = [a for _, a in of_kind("action") if a["meter_id"] == "M004" and a["decision"] == "FLAG_UTILITY"]
    assert flagged and all(minutes(a["household_clock"]) >= minutes("07:00") for a in flagged)
    assert all(a["household_message"] is None for a in flagged)
    assert all(d == "IGNORE" for at, d in decisions_for("M004") if at < minutes("07:00"))


def test_m005_raises_nothing():
    assert not [s for _, s in of_kind("signal") if s["meter_id"] == "M005"]


def test_only_notify_decisions_carry_a_message():
    for _, action in of_kind("action"):
        assert (action["household_message"] is not None) == (action["decision"] == "NOTIFY_HOUSEHOLD")


def test_no_spike_before_the_detector_has_trained():
    spikes = [minute for minute, s in of_kind("signal") if "SPIKE" in s["signals"]]
    assert spikes and min(spikes) >= minutes("04:45") + mock.TRAINING_WINDOWS * 5
    assert not any(f["is_spike"] for minute, f in of_kind("features") if minute < minutes("06:00"))


# ---- the state object -----------------------------------------------------------


def fed_state(until: str = "10:00") -> GridState:
    state = GridState()
    routes = {
        "profile": state.update_profile,
        "reading": state.update_reading,
        "features": state.update_features,
        "signal": state.add_signal,
        "action": state.add_action,
    }
    for minute, kind, record in EVENTS:
        if minute > minutes(until):
            break
        routes[kind](record)
    return state


def test_empty_state_is_locked_and_not_live():
    snap = GridState().snapshot()
    assert snap["houses"] == [] and snap["live"] is False and snap["connection_error"] is None
    assert snap["reveal"] == {"detection": False, "actions": False}
    assert snap["tally"] == dict.fromkeys(DECISIONS, 0)


def test_readings_alone_fill_the_cards_but_leave_the_agent_panel_locked():
    state = GridState()
    for minute, kind, record in EVENTS:
        if kind in ("profile", "reading") and minute <= minutes("05:00"):
            getattr(state, f"update_{kind}")(record)
    snap = state.snapshot()
    assert [h["meter_id"] for h in snap["houses"]] == [h.meter_id for h in HOUSEHOLDS]
    assert snap["live"] is True and snap["household_clock"] == "05:00"
    assert all(h["reading"]["power_w"] > 0 and len(h["history"]) == 16 for h in snap["houses"])
    assert snap["reveal"] == {"detection": False, "actions": False}


def test_a_full_morning_snapshot():
    snap = fed_state().snapshot()
    assert snap["reveal"] == {"detection": True, "actions": True}
    assert len(snap["signals"]) <= MAX_SIGNALS and len(snap["actions"]) <= MAX_ACTIONS
    # Newest first.
    clocks = [minutes(a["household_clock"]) for a in snap["actions"]]
    assert clocks == sorted(clocks, reverse=True)
    assert snap["tally"] == dict(Counter(a["decision"] for _, a in of_kind("action")))
    latest = {h["meter_id"]: (h["latest_action"] or {}).get("decision") for h in snap["houses"]}
    assert latest["M002"] == "NOTIFY_HOUSEHOLD" and latest["M004"] == "FLAG_UTILITY" and latest["M005"] is None
    assert latest["M001"] == "IGNORE"


def test_a_signal_fills_in_a_profile_the_profile_topic_never_delivered():
    state = GridState()
    _, signal = of_kind("signal")[0]
    state.add_signal(signal)
    (house,) = state.snapshot()["houses"]
    assert house["profile"]["sanctioned_load_w"] == signal["sanctioned_load_w"]


def test_errors_are_published_and_cleared():
    state = GridState()
    state.record_error("_AUTHENTICATION", "Kafka rejected the API key.")
    assert state.snapshot()["connection_error"]["code"] == "_AUTHENTICATION"
    state.clear_error()
    assert state.snapshot()["connection_error"] is None


def test_records_without_a_meter_are_dropped_and_odd_decisions_are_not_tallied():
    state = GridState()
    state.update_reading({"power_w": 100.0})
    state.update_profile({"household_name": "nobody"})
    state.add_action({"meter_id": "M001", "decision": None, "raw_response": "sorry"})
    snap = state.snapshot()
    assert [h["meter_id"] for h in snap["houses"]] == [] and sum(snap["tally"].values()) == 0
    assert snap["reveal"]["actions"] is True and snap["actions"][0]["raw_response"] == "sorry"


def test_snapshot_serializes_with_avro_timestamps():
    state = GridState()
    state.update_reading({"meter_id": "M001", "power_w": 200.0, "household_clock": "06:00", "event_time": datetime(2026, 12, 3)})
    assert '"2026-12-03 00:00:00"' in json.dumps(state.snapshot(), default=str)
