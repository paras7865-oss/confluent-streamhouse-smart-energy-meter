# Energy Guardian

Smart-meter readings for five houses, streamed into Confluent Cloud in real time, for a streaming
agent to judge: is this spike a geyser doing its usual job, a penalty risk, or a tampered meter?

This first slice is the data foundation: the topics, tables and schemas, the house profiles, and
the live meter feed. Feature extraction, anomaly detection, the agent and Lightning Tables build on it.

It follows the layout of Confluent's
[quickstart-streamhouse](https://github.com/confluentinc/quickstart-streamhouse) pit-decisions lab:
source tables are Flink DDL files, a script submits them, and a seedable simulator produces Avro
with the schema Flink registered.

## What you need

- A Confluent Cloud environment with a Kafka cluster and a Flink compute pool, in the same AWS region.
- A Flink API key, a Kafka API key and a Schema Registry API key.
- [uv](https://docs.astral.sh/uv/).

## Run it

```bash
cp .env.example .env        # then fill it in
uv run setup-tables         # creates both tables and seeds the five profiles
uv run meter-sim            # streams one morning, 05:30-10:00, in 4.5 minutes
```

No keys yet? `uv run setup-tables --dry-run` prints the SQL to paste into a Flink SQL workspace, and
`uv run meter-sim --dry-run --fast` prints the readings.

Check the data in a SQL workspace:

```sql
SELECT * FROM `household_profile`;
SELECT meter_id, household_clock, power_w, power_w / (voltage_v * current_a) AS pf_ratio
FROM `meter_readings`;
```

| Command | What it does |
|---|---|
| `uv run setup-tables` | Submits `sql/*.sql` in order and waits for each. Safe to run twice. |
| `uv run setup-tables --drop` | Drops both tables (with their topics and schemas) first. |
| `uv run meter-sim --loop` | Replays the morning until Ctrl-C. |
| `uv run meter-sim --seconds-per-minute 2` | Slower clock: a 9-minute morning. |
| `uv run meter-sim --seed 7` | Different noise, same scenarios. |
| `uv run pytest` | Checks the scenarios and that the SQL matches the code. |

## Data model

`meter_readings` (append, Avro): one row per meter per reading, five rows a second.

| Column | Meaning |
|---|---|
| `meter_id` | `M001`-`M005` |
| `household_clock` | Time of day at the house, `HH:mm`. Compare it with an appliance's usual hours. |
| `voltage_v`, `current_a` | What the meter measures |
| `power_w` | Active power the meter *reports* |
| `energy_kwh` | Energy registered since the run started |
| `event_time` | Real wall-clock time, with a 5-second watermark. Window on this. |

`household_profile` (upsert by `meter_id`, Avro): `household_name`, `city`, `sanctioned_load_w`,
`tariff_plan`, and `known_appliances`, for example `geyser 2000W usually 06:00-06:45`.

An honest meter reports `power_w / (voltage_v * current_a)` of about 0.95.

## The morning

One real second is one minute at the houses. Apart from M003's overnight AC, nothing switches on
before 06:00, which gives anomaly detection 30 quiet readings per meter to learn from.

| Meter | What happens | Expected decision |
|---|---|---|
| M001 | Geyser 06:00-06:40 and a microwave at 07:30, both in usual hours | `IGNORE` |
| M002 | Geyser left on 06:00-09:30 (usual: 06:00-06:45) | `NOTIFY_HOUSEHOLD` |
| M003 | AC + geyser + iron reach about 4.8 kW at 07:00-07:30; sanctioned load is 3 kW | `NOTIFY_HOUSEHOLD` |
| M004 | From 07:00 the meter reports 30% of the real load (ratio about 0.29) | `FLAG_UTILITY` |
| M005 | Fridge and lights only | no signals |

The houses are defined once, in `energy_guardian/households.py`. After editing a profile there, run
`uv run setup-tables --write-seed` to re-render `sql/03-seed-household-profile.sql`.

## Layout

```
sql/                  Flink DDL and the profile seed, run in name order
energy_guardian/
  households.py       the five houses: profile and what each does today
  simulator.py        uv run meter-sim
  setup_tables.py     uv run setup-tables
  config.py           reads .env
tests/                uv run pytest
```
