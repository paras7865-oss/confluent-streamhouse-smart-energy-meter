# Energy Guardian walkthrough

From an empty Confluent Cloud account to a streaming agent that judges smart-meter anomalies.
About 20 minutes, 10 of them waiting for deploy.

```
meter-sim ──► meter_readings ──► meter_features ──► meter_signals ──► energy_guardian ──► energy_actions
              (5 readings/s)     5 s windows,       windows worth     streaming agent     IGNORE /
                                 ML spike +         judging, joined   (AI_RUN_AGENT)      NOTIFY_HOUSEHOLD /
                                 2 rules            with the profile                      FLAG_UTILITY
                                                         ▲
                                         household_profile (upsert, Lightning Table)
```

Flink detects; the agent judges. `ML_DETECT_ANOMALIES` and two SQL rules look at every window.
Only the windows they flag reach the agent, each with the house's profile, and the agent decides
whether it is a geyser doing its usual job, a penalty risk, or a tampered meter.

## 1. Deploy

```bash
confluent login
uv run deploy                             # or: uv run deploy --environment env-xxxxx
```

Deploy prints the catalog and database to use in the Flink SQL workspace. It has already created
`meter_readings` and `household_profile` and seeded five house profiles.

## 2. Build the pipeline

Stop `meter-sim` if it is running, then:

```bash
uv run pipeline
```

It submits the five files in [`pipeline/`](../pipeline) in order and waits for each:

| File | Creates | What it does |
|---|---|---|
| `01-meter-features.sql` | `meter_features` | 5-second windows per meter, `ML_DETECT_ANOMALIES` spike flag, sustained-load and power-mismatch flags |
| `02-meter-signals.sql` | `meter_signals` | Keeps the flagged windows and joins each to its house profile |
| `03-model-energy-llm.sql` | `energy_llm` | Claude hosted in Confluent; no key |
| `04-agent-energy-guardian.sql` | `energy_guardian` | The streaming agent and its decision rules |
| `05-energy-actions.sql` | `energy_actions` | Runs the agent on every signal and splits the answer into columns |

Prefer the Console? Paste the files into a SQL workspace in the same order instead.

To change a statement or the agent's prompt, edit the file and run `uv run pipeline --reset`.

## 3. Start the morning

```bash
uv run meter-sim
```

One real second is one minute at the houses: 04:45 to 10:00 in 5 minutes 15 seconds. The first
75 seconds are quiet on purpose, because the anomaly detector says nothing for a meter's first
12 windows. Start the simulator after the pipeline, not before.

## 4. Watch it work

In the Flink SQL workspace (stop each `SELECT` when you are done):

```sql
-- Every window, with what Flink flagged
SELECT meter_id, household_clock, avg_power_w, expected_max_power_w, pf_ratio,
       is_spike, is_sustained_load, is_power_mismatch
FROM `meter_features`;
```

```sql
-- What the agent was asked about
SELECT meter_id, household_clock, signals, avg_power_w, sanctioned_load_w, known_appliances
FROM `meter_signals`;
```

```sql
-- What the agent decided
SELECT meter_id, household_clock, signals, decision, reason, household_message
FROM `energy_actions`;
```

What to expect as the morning plays:

| Time at the house | Meter | Signal | Expected decision |
|---|---|---|---|
| 06:00 | M001, M002 | Geyser switches on: `SPIKE` | `IGNORE`, usual hours |
| 06:30 | M004 | Geyser switches on: `SPIKE` | `IGNORE`, usual hours |
| 06:45 | M003 | Geyser on top of the AC, about 3.8 kW on a 3 kW connection | `NOTIFY_HOUSEHOLD` |
| 07:00 | M003 | Iron as well, about 4.8 kW | `NOTIFY_HOUSEHOLD` |
| from 07:00 | M004 | `POWER_MISMATCH`, ratio about 0.29 | `FLAG_UTILITY` |
| 07:30 | M001 | Microwave: `SPIKE` | `IGNORE`, usual hours |
| from about 07:30 | M002 | Geyser still on: `SUSTAINED_LOAD` every half hour | `NOTIFY_HOUSEHOLD` |
| all morning | M005 | nothing | no rows |

The standing conditions are checked every 30 seconds, so those rows arrive on the half minute.
The agent adds a few seconds per decision.

The demo query:

```sql
SELECT meter_id, household_clock, decision, reason, household_message
FROM `energy_actions`
WHERE decision <> 'IGNORE';
```

### See it on the dashboard

In another terminal:

```bash
uv run dashboard
```

It opens http://localhost:8002 with one card per house (load against the sanctioned limit, power
ratio, known appliances, latest decision), the signals Flink raised, and the agent's decisions
newest first, each with its reason and the SMS to the household. The count at the top of the agent
panel is the pitch: how many signals needed nobody's attention. Leave it open while the morning
plays. No deployment at hand? `uv run dashboard --mock` plays the same morning offline.

## 5. Lightning Tables

In the Console, open **Topics**, select your environment and cluster, and click **+ Enable** in the
Lightning Tables column for `household_profile` and `energy_actions`. Each takes a couple of
minutes. They make the profiles and the agent's decisions queryable by apps and by AI agents over
MCP, with the `LIGHTNING_*` values deploy wrote to `.env`.

## Ask Claude about the grid (Real-Time Context Engine)

The Real-Time Context Engine is the MCP endpoint in front of your Lightning Tables. Connect a coding
agent to it and it can list those tables and run SQL on them, so you can question the live data in
plain language. This is where the Lightning Tables from the previous step get used.

1. Make sure Lightning Tables are enabled on `household_profile` and `energy_actions`. Adding
   `meter_signals` and `meter_features` lets the agent explain how a decision came about.

2. Install Claude Code if you don't have it (`brew install --cask claude-code` on Mac,
   `winget install --id Anthropic.ClaudeCode -e --source winget` on Windows), then register the endpoint:

    ```bash
    uv run setup-rtce
    ```

    It tests the connection, prints the topics the agent will be able to query, and registers an MCP
    server named `energy-guardian-rtce` for this folder. `uv run setup-rtce --check` only tests.

3. Start Claude Code in this folder (`claude`), or restart it if it is open. Run `/mcp` and check
   that `energy-guardian-rtce` shows as connected; it can take a minute.

4. Ask:

    ```text
    What topics do I have access to in the Real-Time Context Engine?
    ```

    ```text
    Which houses did the Energy Guardian agent flag this morning, and why?
    ```

    ```text
    What is the sanctioned load for the Gupta residence, and did they go over it?
    ```

    ```text
    How many signals did the agent ignore, compared with how many it escalated?
    ```

    ```text
    You are the DISCOM's field operations lead. Using only live data, write the inspection
    order for any meter suspected of tampering.
    ```

No data? Check `uv run meter-sim` has run since the pipeline was built, and that
`uv run setup-rtce --check` lists the topic. A Lightning query returns at most 200 rows, so ask
for filtered or recent rows rather than whole tables.

## Run it again or tear it down

```bash
uv run pipeline --reset     # fresh pipeline, then: uv run meter-sim
uv run destroy              # remove everything deploy created
```

`uv run meter-sim --loop` replays the morning until Ctrl-C. Every replay sends a few dozen signals to
the model, so stop it when you are not demoing.

## Troubleshooting

- **`meter_features` is empty.** Windows close only when newer readings arrive, so nothing shows
  until `meter-sim` has run for about 10 seconds.
- **No spikes at 06:00.** The detector needs 12 windows per meter first. Run `uv run pipeline
  --reset`, then start `meter-sim` from its default 04:45.
- **`meter_signals` is empty but `meter_features` has flagged rows.** The join waits until
  `household_profile` has been quiet for 10 seconds. If it stays empty, check
  `SELECT * FROM household_profile` returns five rows.
- **`decision` is NULL but `raw_response` has text.** The model did not follow the format. Read
  `raw_response`, tighten the prompt in `pipeline/04`, and run `uv run pipeline --reset`.
- **`raw_response` is empty or `agent_status` is `FAILED`.** Check your organization can use
  Confluent-hosted models: `DESCRIBE MODEL energy_llm;` should show `'provider' = 'confluent'`.
  Streaming Agents are in Open Preview and may need enabling for your organization.
- **Statements stopped after a few hours.** In an existing environment they run as you, and
  Confluent stops user-run statements after 4 hours. Run `uv run pipeline --reset`.
