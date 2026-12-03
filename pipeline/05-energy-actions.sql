-- Step 5: run the agent on every signal and split its answer into columns.
-- raw_response keeps the full answer, for when a column comes back NULL.
CREATE TABLE `energy_actions` DISTRIBUTED INTO 1 BUCKETS WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
SELECT
  s.meter_id,
  s.household_name,
  s.household_clock,
  s.signals,
  s.avg_power_w,
  s.sanctioned_load_w,
  s.pf_ratio,
  TRIM(REGEXP_EXTRACT(r.response, '\*{0,2}Decision:\*{0,2}\s*([A-Z_]+)', 1)) AS decision,
  TRIM(REGEXP_EXTRACT(r.response, '\*{0,2}Reason:\*{0,2}\s*([^\n]+)', 1)) AS reason,
  NULLIF(TRIM(REGEXP_EXTRACT(r.response, '\*{0,2}Household Message:\*{0,2}\s*([^\n]+)', 1)), 'N/A') AS household_message,
  r.agent_status,
  r.response AS raw_response
FROM `meter_signals` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ AS s,
LATERAL TABLE(AI_RUN_AGENT(
  'energy_guardian',
  CONCAT(
    'SIGNAL from meter ', s.meter_id, ' at ', s.household_clock, ' (time at the house)\n',
    'Signals raised: ', s.signals, '\n',
    '\nREADING (5-minute average):\n',
    '  Reported power: ', CAST(s.avg_power_w AS STRING), ' W (peak ', CAST(s.max_power_w AS STRING), ' W)\n',
    '  Voltage: ', CAST(s.avg_voltage_v AS STRING), ' V  Current: ', CAST(s.avg_current_a AS STRING), ' A\n',
    '  Reported power / (voltage x current): ', CAST(s.pf_ratio AS STRING), ' (an honest meter gives about 0.95)\n',
    '  Highest power the meter history predicted: ', COALESCE(CAST(s.expected_max_power_w AS STRING), 'not available yet'), ' W\n',
    '\nHOUSE PROFILE:\n',
    '  Household: ', s.household_name, ', ', s.city, '\n',
    '  Sanctioned load: ', CAST(s.sanctioned_load_w AS STRING), ' W (this reading is ',
    CAST(CAST(ROUND(100 * s.avg_power_w / s.sanctioned_load_w, 0) AS INT) AS STRING), ' percent of it)\n',
    '  Tariff plan: ', s.tariff_plan, '\n',
    '  Known appliances: ', s.known_appliances
  ),
  CONCAT(s.meter_id, '-', DATE_FORMAT(s.window_start, 'yyyyMMddHHmmss'))
)) AS r(agent_status, response);
