"""Thread-safe in-memory picture of the five houses, for the dashboard.

One `GridState` is shared by the feed thread (the Kafka consumer or the mock), which writes to it,
and the websocket loop, which reads `snapshot()`. Every access takes one lock; the writers are tiny.

The two pipeline panels unlock on their first record: `meter_features`/`meter_signals` do not exist
until `uv run pipeline` has run, and `energy_actions` has nothing until the agent answers.

`connection_error` carries the reason the feed is not flowing, so `live: false` never comes
without a cause someone can read.
"""

from __future__ import annotations

import threading
import time
from collections import deque

HISTORY = 150  # readings kept per meter for the sparkline: 2.5 hours at the house
MAX_SIGNALS = 30
MAX_ACTIONS = 40
DECISIONS = ("IGNORE", "NOTIFY_HOUSEHOLD", "FLAG_UTILITY")
PROFILE_FIELDS = ("household_name", "city", "sanctioned_load_w", "tariff_plan", "known_appliances")


class GridState:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._profiles: dict[str, dict] = {}
        self._readings: dict[str, dict] = {}
        self._history: dict[str, deque[float]] = {}
        self._features: dict[str, dict] = {}
        self._signals: deque[dict] = deque(maxlen=MAX_SIGNALS)
        self._actions: deque[dict] = deque(maxlen=MAX_ACTIONS)
        self._latest_action: dict[str, dict] = {}
        self._tally = dict.fromkeys(DECISIONS, 0)
        self._clock = ""
        self.seen_detection = False
        self.seen_actions = False
        self._last_msg_ts = 0.0
        self._connection_error: dict | None = None

    # --- errors -------------------------------------------------------------

    def record_error(self, code: str, detail: str) -> None:
        with self._lock:
            self._connection_error = {"code": code, "detail": detail, "ts": time.time()}

    def clear_error(self) -> None:
        """Records are arriving again, so drop the published error."""
        with self._lock:
            self._connection_error = None

    # --- writers, one per topic ----------------------------------------------

    def update_profile(self, record: dict) -> None:
        meter = record.get("meter_id")
        if not meter:
            return
        with self._lock:
            self._profiles[meter] = {field: record.get(field) for field in PROFILE_FIELDS}
            self._last_msg_ts = time.time()

    def update_reading(self, record: dict) -> None:
        meter = record.get("meter_id")
        if not meter:
            return
        with self._lock:
            self._readings[meter] = record
            if record.get("power_w") is not None:
                self._history.setdefault(meter, deque(maxlen=HISTORY)).append(float(record["power_w"]))
            if record.get("household_clock"):
                self._clock = record["household_clock"]
            self._last_msg_ts = time.time()

    def update_features(self, record: dict) -> None:
        meter = record.get("meter_id")
        if not meter:
            return
        with self._lock:
            self._features[meter] = record
            self.seen_detection = True
            self._last_msg_ts = time.time()

    def add_signal(self, record: dict) -> None:
        meter = record.get("meter_id")
        with self._lock:
            self._signals.append(record)
            # A signal carries the house profile, so the cards fill in even if the profile topic cannot be read.
            if meter and meter not in self._profiles and record.get("household_name"):
                self._profiles[meter] = {field: record.get(field) for field in PROFILE_FIELDS}
            self.seen_detection = True
            self._last_msg_ts = time.time()

    def add_action(self, record: dict) -> None:
        meter = record.get("meter_id")
        decision = record.get("decision")
        with self._lock:
            self._actions.append(record)
            if meter:
                self._latest_action[meter] = record
            if decision in self._tally:
                self._tally[decision] += 1
            self.seen_actions = True
            self._last_msg_ts = time.time()

    # --- reader -------------------------------------------------------------

    def snapshot(self) -> dict:
        """A JSON-serializable view (serialize with default=str: Avro timestamps are datetimes)."""
        with self._lock:
            meters = sorted(set(self._profiles) | set(self._readings))
            houses = []
            for meter in meters:
                action = self._latest_action.get(meter)
                houses.append(
                    {
                        "meter_id": meter,
                        "profile": self._profiles.get(meter),
                        "reading": self._readings.get(meter),
                        "history": list(self._history.get(meter, ())),
                        "features": self._features.get(meter),
                        "latest_action": action,
                    }
                )
            return {
                "household_clock": self._clock,
                "houses": houses,
                "signals": list(reversed(self._signals)),
                "actions": list(reversed(self._actions)),
                "tally": dict(self._tally),
                "reveal": {"detection": self.seen_detection, "actions": self.seen_actions},
                "live": (time.time() - self._last_msg_ts) < 10 if self._last_msg_ts else False,
                "connection_error": self._connection_error,
                "ts": time.time(),
            }
