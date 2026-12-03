# Energy Guardian

Smart-meter readings for five houses, streamed into Confluent Cloud in real time, for a streaming
agent to judge: is this spike a geyser doing its usual job, a penalty risk, or a tampered meter?

Flink detects the anomalies (`ML_DETECT_ANOMALIES` plus two SQL rules); a streaming agent judges each
one against the house's profile and decides `IGNORE`, `NOTIFY_HOUSEHOLD` or `FLAG_UTILITY`.
The step-by-step guide is [docs/walkthrough.md](docs/walkthrough.md).

It follows the layout of Confluent's
[quickstart-streamhouse](https://github.com/confluentinc/quickstart-streamhouse) pit-decisions lab:
one `uv run deploy` builds the environment from your Confluent login, source tables are Flink DDL
files, and a seedable simulator produces Avro with the schema Flink registered. `terraform/core` is
adapted from that repo (Apache-2.0).

## What you need

- A Confluent Cloud account with a payment method. To create a new environment your user needs
  OrganizationAdmin; to deploy into one you already have, EnvironmentAdmin on it is enough.
- [uv](https://docs.astral.sh/uv/), [Terraform](https://developer.hashicorp.com/terraform/install) and the
  [Confluent CLI](https://docs.confluent.io/confluent-cli/current/install.html).

You do not create or paste any API keys.

## Run it

```bash
confluent login             # only needed once; deploy starts it for you if you are signed out
uv run deploy               # about 10 minutes: environment, cluster, Flink pool, keys, tables, profiles
uv run pipeline             # features, signals, model, agent, decisions
uv run meter-sim            # streams one morning, 04:45-10:00, in about 5 minutes
```

Then query `energy_actions` in the Flink SQL workspace; see the [walkthrough](docs/walkthrough.md).

`uv run deploy` works from your `confluent login` session:

1. It creates one Cloud API key with the Confluent CLI.
2. Terraform (`terraform/core`) uses that key to create a new environment, a Standard cluster on AWS
   (`us-east-1` by default), a Flink compute pool, two service accounts and their API keys.
3. It writes those keys to `.env`, which `setup-tables` and `meter-sim` read.
4. It creates the tables and seeds the five house profiles.

When it finishes it prints the catalog and database to select in the Flink SQL workspace. `.env`,
`credentials.env` and the Terraform state hold secrets and are gitignored.

> [!WARNING]
> The deployment costs money while it exists (cluster, Stream Governance Advanced, Flink when
> statements run). Run `uv run destroy` when you are done.

Want to look before deploying? `uv run setup-tables --dry-run` prints the SQL, and
`uv run meter-sim --dry-run --fast` prints the readings.

### Deploy into an environment you already have

```bash
uv run deploy --environment env-xxxxx
```

Deploy then creates no environment and no service accounts. It adds a new cluster and Flink pool to
your environment, and you own the API keys. Later runs of `uv run deploy` stay in that environment.
What is different from a new environment:

- The environment must already have Schema Registry (Stream Governance) enabled.
- Flink statements run as you, not as a service account, and Confluent stops user-run statements
  after 4 hours. Fine for a demo; resubmit them for a longer run.
- `uv run destroy` keeps your environment and removes only the cluster, pool and keys. The table
  schemas stay in the environment's Schema Registry.

<details>
<summary>Use a cluster you already have instead</summary>

Deploy always creates its own cluster. To use an existing one, skip `uv run deploy`: copy
`.env.example` to `.env`, fill in your IDs and API keys, then run `uv run setup-tables` and
`uv run meter-sim`.

</details>

Check the data in a SQL workspace:

```sql
SELECT * FROM `household_profile`;
SELECT meter_id, household_clock, power_w, power_w / (voltage_v * current_a) AS pf_ratio
FROM `meter_readings`;
```

| Command | What it does |
|---|---|
| `uv run deploy` | Builds everything from your Confluent login. Safe to run again. `--environment env-xxxxx` uses an existing environment; `--region` picks another AWS region. |
| `uv run destroy` | Deletes what deploy created and the local `.env`. An existing environment is kept. |
| `uv run setup-tables` | Submits `sql/*.sql` in order and waits for each. Deploy runs it; safe to run again. |
| `uv run setup-tables --drop` | Drops both tables (with their topics and schemas) first. |
| `uv run pipeline` | Submits `pipeline/*.sql` in order: features, signals, model, agent, decisions. `--reset` rebuilds, `--drop` removes. |
| `uv run dashboard` | Live dashboard at http://localhost:8002: the five houses, what Flink flagged, what the agent decided. `--mock` runs it offline with no keys. |
| `uv run setup-rtce` | Connects Claude Code to your Lightning Tables through the Real-Time Context Engine. `--check` only tests the connection. |
| `uv run meter-sim --loop` | Replays the morning until Ctrl-C. |
| `uv run meter-sim --seconds-per-minute 2` | Slower clock: a 10.5-minute morning. |
| `uv run meter-sim --seed 7` | Different noise, same scenarios. |
| `uv run pytest` | Checks the scenarios and that the SQL matches the code. |

## Dashboard

`uv run dashboard` opens a live view in your browser: one card per house with its load against the
sanctioned limit, the signals Flink raised, and the agent's decisions with the SMS it would send
and a running count of how many alerts it avoided. It reads the topics with the keys in `.env` and
only consumes, so it costs no Flink compute. The detection and agent panels stay locked until
`uv run pipeline` has produced data. To see it without a deployment, run `uv run dashboard --mock`.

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

One real second is one minute at the houses, from 04:45 to 10:00. Apart from M003's overnight AC,
nothing switches on before 06:00, which gives anomaly detection 75 quiet seconds to learn from.

| Meter | What happens | Expected decision |
|---|---|---|
| M001 | Geyser 06:00-06:40 and a microwave at 07:30, both in usual hours | `IGNORE` |
| M002 | Geyser left on 06:00-09:30 (usual: 06:00-06:45) | `NOTIFY_HOUSEHOLD` |
| M003 | Overnight AC, then geyser and iron: about 4.8 kW at 07:00-07:30; sanctioned load is 3 kW | `NOTIFY_HOUSEHOLD` |
| M004 | From 07:00 the meter reports 30% of the real load (ratio about 0.29) | `FLAG_UTILITY` |
| M005 | Fridge and lights only | no signals |

The houses are defined once, in `energy_guardian/households.py`. After editing a profile there, run
`uv run setup-tables --write-seed` to re-render `sql/03-seed-household-profile.sql`.

## Layout

```
terraform/core/       environment, cluster, Flink pool, service accounts, API keys
sql/                  Flink DDL and the profile seed, run in name order
pipeline/             detection, the agent and its decisions, run in name order
docs/walkthrough.md   the guide, start to finish
energy_guardian/
  deploy.py           uv run deploy
  destroy.py          uv run destroy
  infra.py            Confluent CLI and Terraform helpers
  households.py       the five houses: profile and what each does today
  simulator.py        uv run meter-sim
  pipeline.py         uv run pipeline
  setup_rtce.py       uv run setup-rtce
  dashboard/          uv run dashboard (FastAPI, websocket, static page)
  setup_tables.py     uv run setup-tables
  config.py           reads .env (written by deploy)
tests/                uv run pytest
```
