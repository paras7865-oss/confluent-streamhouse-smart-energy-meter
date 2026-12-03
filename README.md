# Energy Guardian

A real-time agent that watches household smart meters and decides what each unusual reading means:
a geyser doing its usual job, a household about to be penalised, or a tampered meter.

Built on Confluent Cloud with **Flink SQL**, a **Streaming Agent** and **Lightning Tables**.

![Energy Guardian dashboard: five house cards, the signals Flink flagged, and the agent's decisions](docs/images/dashboard.png)

## The idea

A sudden spike when a geyser, AC or iron switches on is usually normal. A fixed threshold alerts on
every one of them. Energy Guardian checks each spike against what that house usually does and only
escalates the real problems.

| Decision | When |
|---|---|
| `IGNORE` | The load is a known appliance in its usual hours, under the sanctioned load |
| `NOTIFY_HOUSEHOLD` | An appliance is running long past its usual hours, or the load is near or over the sanctioned load (penalty risk). The agent writes the SMS. |
| `FLAG_UTILITY` | The meter reports far less power than voltage × current implies: tampering or a faulty meter |

It is aimed at Indian power distribution companies (DISCOMs): fewer false alerts, early overload
warnings, and theft detection.

## How it works

```
meter-sim ──► meter_readings ──► meter_features ──► meter_signals ──► energy_guardian ──► energy_actions
              (5 readings/s)     5 s windows,       windows worth     streaming agent     IGNORE /
                                 ML spike +         judging, joined   (AI_RUN_AGENT)      NOTIFY_HOUSEHOLD /
                                 2 rules            with the profile                      FLAG_UTILITY
                                                         ▲
                                         household_profile (upsert, Lightning Table)
```

**Flink detects, the agent judges.**

1. **`meter_features`**: Flink groups each meter's readings into 5-second windows and flags a
   *spike* with `ML_DETECT_ANOMALIES`, a *sustained load* above 1500 W, and a *power mismatch* when
   reported power is under half of voltage × current.
2. **`meter_signals`**: only the flagged windows go on, each joined to its house profile
   (sanctioned load, known appliances and their usual hours).
3. **`energy_guardian`**: a Streaming Agent on Claude hosted in Confluent reads each signal and
   decides. `energy_actions` holds its decision, reason and SMS text.
4. **Lightning Tables** on `household_profile` and `energy_actions` serve the current state to apps
   and, through the Real-Time Context Engine, to AI agents such as Claude Code.

The same flow as Confluent Cloud's Stream Lineage shows it:

![Stream Lineage: meter_readings to meter_features to meter_signals to energy_actions, with household_profile joining in](docs/images/stream-lineage.png)

## What you need

- A **Confluent Cloud account** with a payment method. To create a new environment your user needs
  OrganizationAdmin; to deploy into an environment you already have, EnvironmentAdmin on it is enough.
- Your organization must be able to use **Confluent-hosted models** and **Streaming Agents** (Open Preview).
- **Git, uv, Terraform and the Confluent CLI**:

  <details>
  <summary>Install on Mac</summary>

  ```bash
  brew install git uv
  brew tap hashicorp/tap
  brew install hashicorp/tap/terraform
  brew install --cask confluent-cli
  ```

  </details>

  <details>
  <summary>Install on Windows (PowerShell)</summary>

  ```powershell
  winget install --id Git.Git -e --scope user --source winget
  winget install --id astral-sh.uv -e --source winget
  winget install --id Hashicorp.Terraform -e --source winget
  winget install --id ConfluentInc.Confluent-CLI -e --source winget
  ```

  Close PowerShell and open a new window afterwards.

  </details>

  Check that each prints a version: `git --version`, `uv --version`, `terraform -version`, `confluent version`.

You do not create or paste any API keys.

## Step-by-step guide

About 25 minutes, 10 of them waiting for deploy. Run every command from the repo folder.

### Step 1: Get the code

```bash
git clone https://github.com/paras7865-oss/confluent-streamhouse-smart-energy-meter.git
cd confluent-streamhouse-smart-energy-meter
```

### Step 2: Sign in to Confluent Cloud

```bash
confluent login
```

### Step 3: Deploy

Into a new environment:

```bash
uv run deploy
```

Or into an environment you already have:

```bash
uv run deploy --environment env-xxxxx
```

Answer `y` when it asks. Deploy takes about 10 minutes and:

1. creates one Cloud API key from your login,
2. runs Terraform (`terraform/core`): a Standard cluster on AWS (`us-east-1` by default), a Flink
   compute pool and the API keys, plus the environment and service accounts when it is a new environment,
3. writes the keys to `.env`,
4. creates the `meter_readings` and `household_profile` tables and seeds five house profiles.

**You should see** `Energy Guardian is deployed`, with the **catalog** and **database** names to use
in the Flink SQL workspace. Note them.

> [!WARNING]
> The deployment costs money while it exists (cluster, Stream Governance, Flink while statements
> run). Run `uv run destroy` when you are done.

<details>
<summary>What is different in an existing environment</summary>

- Deploy adds a new cluster and Flink pool to your environment, and you own the API keys.
- The environment must already have Schema Registry (Stream Governance) enabled.
- Flink statements run as you, and Confluent stops user-run statements after 4 hours. Run
  `uv run pipeline --reset` to restart them.
- `uv run destroy` keeps your environment and removes only the cluster, pool and keys.

</details>

### Step 4: Build the pipeline

```bash
uv run pipeline
```

It submits the five files in [`pipeline/`](pipeline) in order and waits for each to start:

| File | Creates | What it does |
|---|---|---|
| `01-meter-features.sql` | `meter_features` | 5-second windows, spike flag from `ML_DETECT_ANOMALIES`, two rule flags |
| `02-meter-signals.sql` | `meter_signals` | Flagged windows joined to the house profile |
| `03-model-energy-llm.sql` | `energy_llm` | Claude hosted in Confluent; no key |
| `04-agent-energy-guardian.sql` | `energy_guardian` | The streaming agent and its decision rules |
| `05-energy-actions.sql` | `energy_actions` | Runs the agent on each signal and splits the answer into columns |

**You should see** five lines starting with `ok`, three of them `RUNNING`.

### Step 5: Open the dashboard

In a **second terminal**:

```bash
uv run dashboard
```

It opens http://localhost:8002. The house cards fill in when the meters start; the two lower panels
unlock when the pipeline produces data. Leave it running. If the port is taken, add `--port 8009`.

### Step 6: Start the meters

In a **third terminal**:

```bash
uv run meter-sim
```

One real second is one minute at the houses: 04:45 to 10:00 in 5 minutes 15 seconds. The first 75
seconds are quiet on purpose, while the anomaly detector learns each meter's normal load.

**You should see** on the dashboard, as the morning plays:

| Time at the house | Meter | What happens | Expected decision |
|---|---|---|---|
| 06:00 | M001, M002 | Geyser switches on | `IGNORE`, usual hours |
| 06:30 | M004 | Geyser switches on | `IGNORE`, usual hours |
| 06:45 | M003 | Geyser on top of the AC: about 3.8 kW on a 3 kW connection | `NOTIFY_HOUSEHOLD` |
| 07:00 | M003 | Iron as well: about 4.8 kW | `NOTIFY_HOUSEHOLD` |
| from 07:00 | M004 | Meter reports 30% of the real load (power ratio about 0.29) | `FLAG_UTILITY` |
| 07:30 | M001 | Microwave | `IGNORE`, usual hours |
| from about 07:30 | M002 | Geyser still on, usual hours ended 06:45 | `NOTIFY_HOUSEHOLD` |
| all morning | M005 | Fridge and lights only | nothing to judge |

To keep it going for a demo, use `uv run meter-sim --loop` and stop it with Ctrl-C.

### Step 7: Check the data in Flink SQL

Open the [Flink SQL workspace](https://confluent.cloud/go/flink), select your environment, and set
the catalog and database from Step 3. Stop each `SELECT` when you are done with it.

```sql
-- What Flink flagged
SELECT meter_id, household_clock, avg_power_w, expected_max_power_w, pf_ratio,
       is_spike, is_sustained_load, is_power_mismatch
FROM `meter_features`;
```

```sql
-- What the agent decided, and why
SELECT meter_id, household_clock, signals, decision, reason, household_message
FROM `energy_actions`
WHERE decision <> 'IGNORE';
```

To see the flow as a graph, open **Stream Lineage** for the cluster in the Console.

### Step 8: Enable Lightning Tables

In the Console, open [Topics](https://confluent.cloud/go/topics), select your environment and
cluster, and click **+ Enable** in the **Lightning Tables** column for:

- `household_profile`
- `energy_actions`
- optionally `meter_signals` and `meter_features`, so an AI agent can explain how a decision came about

Each takes a couple of minutes. Wait for **Lightning Table is enabled**.

### Step 9: Ask Claude about the grid

The Real-Time Context Engine is the MCP endpoint in front of your Lightning Tables. Connect Claude
Code to it and you can question the live data in plain language.

Install Claude Code if you don't have it (`brew install --cask claude-code` on Mac,
`winget install --id Anthropic.ClaudeCode -e --source winget` on Windows), then:

```bash
uv run setup-rtce --check    # tests the connection and lists the queryable topics
uv run setup-rtce            # registers the MCP server with Claude Code
claude                       # start Claude Code in this folder
```

In Claude Code, run `/mcp` and check that `energy-guardian-rtce` shows as connected (it can take a
minute). Then ask:

```text
What topics do I have access to in the Real-Time Context Engine?
```

```text
Which houses did the Energy Guardian agent flag this morning, and why?
```

```text
How many signals did the agent ignore, compared with how many it escalated?
```

```text
You are the DISCOM's field operations lead. Using only live data, write the
inspection order for any meter suspected of tampering.
```

### Step 10: Run it again, or tear it down

```bash
uv run pipeline --reset     # fresh pipeline; then run meter-sim again
uv run destroy              # remove everything deploy created
```

Stop `meter-sim` and the dashboard with Ctrl-C first.

## Try it without a Confluent account

```bash
uv run dashboard --mock              # the dashboard on a built-in offline feed
uv run meter-sim --dry-run --fast    # print the readings
uv run setup-tables --dry-run        # print the table SQL
uv run pipeline --dry-run            # print the pipeline SQL
```

## Commands

| Command | What it does |
|---|---|
| `uv run deploy` | Builds everything from your Confluent login. Safe to run again. `--environment env-xxxxx` uses an existing environment; `--region` picks another AWS region. |
| `uv run destroy` | Deletes what deploy created and the local `.env`. An existing environment is kept. |
| `uv run setup-tables` | Creates the two source tables and seeds the profiles. Deploy runs it; safe to run again. `--drop` drops them first. |
| `uv run pipeline` | Submits `pipeline/*.sql` in order. `--reset` rebuilds, `--drop` removes. |
| `uv run meter-sim` | Streams one morning. `--loop` replays it, `--seconds-per-minute 2` slows it, `--seed 7` changes the noise. |
| `uv run dashboard` | Live dashboard at http://localhost:8002. `--mock` runs it offline, `--port` changes the port. |
| `uv run setup-rtce` | Connects Claude Code to your Lightning Tables. `--check` only tests, `--remove` unregisters. |
| `uv run pytest` | Checks the scenarios and that the SQL, the code and the dashboard agree. |

## Troubleshooting

- **Deploy fails partway.** Fix the cause it prints and run `uv run deploy` again; it picks up where it stopped.
- **`uv run pipeline` says a table already exists.** An earlier run built it. Use `uv run pipeline --reset`.
- **No spikes at 06:00.** The detector needs a quiet minute first. Run `uv run pipeline --reset`,
  then start `uv run meter-sim` from its default 04:45.
- **`meter_signals` is empty but `meter_features` has flagged rows.** Check
  `SELECT * FROM household_profile` returns five rows; if not, run `uv run setup-tables`.
- **`decision` is NULL in `energy_actions`.** Look at `raw_response` and `agent_status` in the same
  row. An empty response usually means Confluent-hosted models or Streaming Agents are not enabled
  for your organization.
- **The dashboard stays empty.** The reason is printed in its terminal and served at
  http://localhost:8002/healthz.
- **Statements stopped after a few hours.** In an existing environment they run as you and stop
  after 4 hours. Run `uv run pipeline --reset`.

More detail is in [docs/walkthrough.md](docs/walkthrough.md).

## Data model

`meter_readings` (append, Avro): one row per meter per reading, five rows a second.

| Column | Meaning |
|---|---|
| `meter_id` | `M001`-`M005` |
| `household_clock` | Time of day at the house, `HH:mm`. The agent compares it with an appliance's usual hours. |
| `voltage_v`, `current_a` | What the meter measures |
| `power_w` | Active power the meter *reports* |
| `energy_kwh` | Energy registered since the run started |
| `event_time` | Real wall-clock time, with a 5-second watermark. Flink windows on this. |

`household_profile` (upsert by `meter_id`, Avro): `household_name`, `city`, `sanctioned_load_w`,
`tariff_plan`, and `known_appliances`, for example `geyser 2000W usually 06:00-06:45`.

An honest meter reports `power_w / (voltage_v * current_a)` of about 0.95.

The five houses are defined once, in `energy_guardian/households.py`. After editing a profile there,
run `uv run setup-tables --write-seed` to re-render `sql/03-seed-household-profile.sql`.

## Repository layout

```
terraform/core/       cluster, Flink pool, API keys (and the environment and service accounts when new)
sql/                  Flink DDL for the source tables and the profile seed, run in name order
pipeline/             detection, the agent and its decisions, run in name order
docs/walkthrough.md   the longer guide
docs/images/          screenshots
energy_guardian/
  deploy.py           uv run deploy
  destroy.py          uv run destroy
  infra.py            Confluent CLI and Terraform helpers
  setup_tables.py     uv run setup-tables
  pipeline.py         uv run pipeline
  households.py       the five houses: profile and what each does today
  simulator.py        uv run meter-sim
  dashboard/          uv run dashboard (FastAPI, websocket, static page)
  setup_rtce.py       uv run setup-rtce
  config.py           reads .env (written by deploy)
tests/                uv run pytest
```

## Credits

The layout follows Confluent's
[quickstart-streamhouse](https://github.com/confluentinc/quickstart-streamhouse) Agentic Pit
Decisions lab. `terraform/core`, the dashboard structure and `setup-rtce` are adapted from that
repo (Apache-2.0). All meter data is synthetic.
