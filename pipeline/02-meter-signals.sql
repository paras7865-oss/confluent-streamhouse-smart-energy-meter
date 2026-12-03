-- Step 2: signals. The windows worth an agent's attention, each with the house's profile attached.
--
-- A spike is a signal at once. The two standing conditions (sustained load, power mismatch) and a
-- load near the sanctioned limit are checked every 30 seconds (30 minutes at the house), so a
-- geyser that stays on produces a handful of signals, not one per window.
--
-- The profile comes from a LATERAL SNAPSHOT join: Flink loads household_profile, treats it as
-- loaded once it has been quiet for 10 seconds, then joins each window once. Expect the first
-- signals about 10 seconds after this statement starts.
CREATE TABLE `meter_signals` DISTRIBUTED INTO 1 BUCKETS WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
SELECT
  f.meter_id,
  f.household_clock,
  f.window_start,
  CONCAT_WS(', ',
    CASE WHEN f.is_spike THEN 'SPIKE' END,
    CASE WHEN f.is_sustained_load THEN 'SUSTAINED_LOAD' END,
    CASE WHEN f.avg_power_w >= 0.9 * p.sanctioned_load_w THEN 'NEAR_OR_OVER_SANCTIONED_LOAD' END,
    CASE WHEN f.is_power_mismatch THEN 'POWER_MISMATCH' END
  ) AS signals,
  f.avg_power_w,
  f.max_power_w,
  f.expected_max_power_w,
  f.avg_voltage_v,
  f.avg_current_a,
  f.pf_ratio,
  p.household_name,
  p.city,
  p.sanctioned_load_w,
  p.tariff_plan,
  p.known_appliances
FROM `meter_features` /*+ OPTIONS('scan.startup.mode'='earliest-offset') */ AS f
JOIN LATERAL SNAPSHOT(
  input => TABLE `household_profile`,
  on_time => DESCRIPTOR($rowtime),
  load_completed_idle_timeout => INTERVAL '10' SECOND
) AS p ON f.meter_id = p.meter_id
WHERE f.is_spike
   OR (
     (f.is_sustained_load OR f.is_power_mismatch OR f.avg_power_w >= 0.9 * p.sanctioned_load_w)
     AND MOD(EXTRACT(SECOND FROM f.window_start), 30) = 0
   );
