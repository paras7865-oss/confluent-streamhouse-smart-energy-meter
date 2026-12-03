"""``meter-sim`` — stream smart-meter readings for five houses into `meter_readings`.

Plays one morning (04:45-10:00 by default). One real second is one minute at the houses, so a
morning takes 5.25 minutes; every tick produces one reading per meter. `event_time` is the real
wall clock (what Flink windows and watermarks on); `household_clock` is the time at the house
(what the agent compares with each appliance's usual hours).

  uv run meter-sim                          # one morning, live
  uv run meter-sim --loop                   # replay the morning until Ctrl-C
  uv run meter-sim --seconds-per-minute 2   # slower: a 9-minute morning
  uv run meter-sim --dry-run --fast         # print the readings, no Kafka, no waiting
  uv run meter-sim --seed 7                 # different noise, same scenarios

Run `uv run setup-tables` first: the simulator serializes with the schema Flink registered.
"""

from __future__ import annotations

import argparse
import json
import math
import random
import sys
import time
from collections.abc import Iterator

from energy_guardian import config
from energy_guardian.households import HOUSEHOLDS, Household, clock, minutes

TOPIC = "meter_readings"
NOMINAL_VOLTAGE = 230.0
POWER_FACTOR = 0.95  # so an honest meter reports power / (voltage x current) of about 0.95
# 75 quiet minutes before the first appliance at 06:00: the anomaly detector in pipeline/01 says
# nothing for a meter's first 12 five-second windows.
DEFAULT_START = "04:45"
WINDOW_SEC = 5  # pipeline/01 groups readings into 5-second windows


def real_load_w(house: Household, minute: int, rng: random.Random) -> float:
    """What the house really draws: a fridge-and-lights baseline plus whatever is switched on."""
    phase = int(house.meter_id[1:]) * 7
    baseline = 180 + 70 * math.sin(2 * math.pi * (minute + phase) / 40) + rng.gauss(0, 10)
    appliances = house.appliance_load_w(minute) * rng.uniform(0.97, 1.03)
    return max(60.0, baseline) + appliances


def morning(start: str, end: str, seed: int) -> Iterator[tuple[int, list[dict]]]:
    """Yield (minute of day, one reading per meter) for every minute from start to end inclusive.

    Deterministic for a seed. Readings carry no `event_time`: the caller stamps it when it sends them.
    """
    rng = random.Random(seed)
    energy_kwh = {house.meter_id: 0.0 for house in HOUSEHOLDS}
    for minute in range(minutes(start), minutes(end) + 1):
        readings = []
        for house in HOUSEHOLDS:
            load = real_load_w(house, minute, rng)
            voltage = NOMINAL_VOLTAGE + rng.gauss(0, 2.5)
            current = load / (voltage * (POWER_FACTOR + rng.uniform(-0.01, 0.01)))
            reported = load * house.reported_share(minute)
            energy_kwh[house.meter_id] += reported / 1000 / 60  # one minute at the reported power
            readings.append(
                {
                    "meter_id": house.meter_id,
                    "household_clock": clock(minute),
                    "voltage_v": round(voltage, 1),
                    "current_a": round(current, 2),
                    "power_w": round(reported, 1),
                    "energy_kwh": round(energy_kwh[house.meter_id], 4),
                }
            )
        yield minute, readings


class KafkaSink:
    """Avro producer for `meter_readings`, using the schema `setup-tables` registered."""

    def __init__(self) -> None:
        from confluent_kafka import Producer
        from confluent_kafka.schema_registry import SchemaRegistryClient
        from confluent_kafka.schema_registry.avro import AvroSerializer
        from confluent_kafka.serialization import MessageField, SerializationContext

        settings = config.load(config.KAFKA_KEYS)
        registry = SchemaRegistryClient(
            {
                "url": settings["SCHEMA_REGISTRY_URL"],
                "basic.auth.user.info": f"{settings['SCHEMA_REGISTRY_API_KEY']}:{settings['SCHEMA_REGISTRY_API_SECRET']}",
            }
        )
        try:
            registry.get_latest_version(f"{TOPIC}-value")
        except Exception as error:
            sys.exit(f"No schema for {TOPIC} yet ({error}).\n  Run `uv run setup-tables` first.")

        self._serialize = AvroSerializer(
            registry, schema_str=None, conf={"auto.register.schemas": False, "use.latest.version": True}
        )
        self._context = SerializationContext(TOPIC, MessageField.VALUE)
        self._producer = Producer(
            {
                "bootstrap.servers": settings["KAFKA_BOOTSTRAP"].split("://", 1)[-1],
                "security.protocol": "SASL_SSL",
                "sasl.mechanisms": "PLAIN",
                "sasl.username": settings["KAFKA_API_KEY"],
                "sasl.password": settings["KAFKA_API_SECRET"],
                "linger.ms": 50,
            }
        )
        self.failed = 0
        self._first_error = ""

    def _delivered(self, error, _message) -> None:
        if error is not None:
            self.failed += 1
            if not self._first_error:
                self._first_error = str(error)
                print(f"  Kafka delivery failed: {error}", file=sys.stderr)

    def send(self, readings: list[dict]) -> None:
        for reading in readings:
            self._producer.produce(
                TOPIC,
                key=reading["meter_id"].encode("utf-8"),
                value=self._serialize(reading, self._context),
                on_delivery=self._delivered,
            )
        self._producer.poll(0)

    def close(self) -> None:
        self._producer.flush(10)


class PrintSink:
    """--dry-run: one JSON line per reading on stdout."""

    failed = 0

    def send(self, readings: list[dict]) -> None:
        for reading in readings:
            print(json.dumps(reading))

    def close(self) -> None:
        pass


def play(sink, start: str, end: str, seed: int, seconds_per_minute: float, quiet: bool) -> int:
    """Send one morning, paced against absolute deadlines so it never drifts. Returns readings sent."""
    # Start on a 5-second wall-clock boundary so a load switching on lands at the start of a Flink window.
    began = time.time() if seconds_per_minute == 0 else math.ceil(time.time() / WINDOW_SEC) * WINDOW_SEC
    sent = 0
    for tick, (minute, readings) in enumerate(morning(start, end, seed)):
        wait = began + tick * seconds_per_minute - time.time()
        if wait > 0:
            time.sleep(wait)
        now_ms = int(time.time() * 1000)
        for reading in readings:
            reading["event_time"] = now_ms
        sink.send(readings)
        sent += len(readings)
        if not quiet:
            loads = "  ".join(f"{r['meter_id']} {r['power_w']:6.0f}W" for r in readings)
            print(f"{clock(minute)}  {loads}", file=sys.stderr)
    return sent


def main() -> None:
    parser = argparse.ArgumentParser(description="Stream smart-meter readings for five houses into meter_readings")
    parser.add_argument("--start", default=DEFAULT_START, help=f"Time at the houses when the run starts (default {DEFAULT_START})")
    parser.add_argument("--end", default="10:00", help="Time at the houses when the run ends (default 10:00)")
    parser.add_argument(
        "--seconds-per-minute",
        type=float,
        default=1.0,
        metavar="N",
        help="Real seconds per minute at the houses (default 1: a 5.25-minute morning)",
    )
    parser.add_argument("--seed", type=int, default=42, help="Seed for the reading noise (default 42)")
    parser.add_argument("--loop", action="store_true", help="Replay the morning until Ctrl-C")
    parser.add_argument("--dry-run", action="store_true", help="Print readings as JSON lines instead of producing")
    parser.add_argument("--fast", action="store_true", help="Do not wait between readings")
    parser.add_argument("--quiet", action="store_true", help="Do not print the per-minute load line")
    args = parser.parse_args()

    if minutes(args.end) < minutes(args.start):
        parser.error("--end must not be before --start")
    if args.seconds_per_minute <= 0:
        parser.error("--seconds-per-minute must be above 0")

    sink = PrintSink() if args.dry_run else KafkaSink()
    pace = 0.0 if args.fast else args.seconds_per_minute
    sent = 0
    try:
        while True:
            sent += play(sink, args.start, args.end, args.seed, pace, args.quiet or args.dry_run)
            if not args.loop:
                break
            print(f"Morning finished at {args.end}. Starting again at {args.start}.", file=sys.stderr)
    except KeyboardInterrupt:
        print("\nStopped.", file=sys.stderr)
    finally:
        sink.close()

    print(f"Sent {sent - sink.failed} readings ({sink.failed} failed).", file=sys.stderr)
    if sink.failed:
        sys.exit(1)


if __name__ == "__main__":
    main()
