-- Step 1: features and detection. One row per meter per 5-second window (5 minutes at the house).
--
-- Flink does the detecting here; the agent only judges what Flink flags.
--   is_spike           ML_DETECT_ANOMALIES (ARIMA) on the window's average power: a jump above what
--                      this meter's own recent history predicts. Upward only, so a load switching
--                      off is not a spike.
--   is_sustained_load  the window averages above 1500 W
--   is_power_mismatch  reported power is under half of voltage x current (an honest meter gives about 0.95)
--
-- The detector says nothing for a meter's first 12 windows (one minute), which is why the
-- simulator starts at 04:45, before anything switches on.
CREATE TABLE `meter_features` DISTRIBUTED INTO 1 BUCKETS WITH ('changelog.mode' = 'append', 'kafka.consumer.isolation-level' = 'read-uncommitted') AS
WITH windowed AS (
  SELECT
    window_start, window_end, window_time, meter_id,
    MAX(household_clock) AS household_clock,
    AVG(power_w) AS avg_power_w,
    MAX(power_w) AS max_power_w,
    AVG(voltage_v) AS avg_voltage_v,
    AVG(current_a) AS avg_current_a,
    SUM(power_w) / SUM(voltage_v * current_a) AS pf_ratio
  FROM TABLE(TUMBLE(TABLE `meter_readings`, DESCRIPTOR(event_time), INTERVAL '5' SECOND))
  GROUP BY window_start, window_end, window_time, meter_id
),
scored AS (
  SELECT *,
    ML_DETECT_ANOMALIES(avg_power_w, window_time,
      JSON_OBJECT('minTrainingSize' VALUE 12, 'maxTrainingSize' VALUE 60, 'confidencePercentage' VALUE 99.9, 'enableStl' VALUE FALSE))
      OVER (PARTITION BY meter_id ORDER BY window_time RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS spike
  FROM windowed
)
SELECT
  meter_id,
  household_clock,
  window_start,
  ROUND(avg_power_w, 1) AS avg_power_w,
  max_power_w,
  ROUND(avg_voltage_v, 1) AS avg_voltage_v,
  ROUND(avg_current_a, 2) AS avg_current_a,
  ROUND(pf_ratio, 3) AS pf_ratio,
  ROUND(spike.upper_bound, 1) AS expected_max_power_w,
  CASE WHEN spike.is_anomaly AND spike.actual_value > spike.upper_bound THEN true ELSE false END AS is_spike,
  avg_power_w > 1500 AS is_sustained_load,
  pf_ratio < 0.5 AS is_power_mismatch
FROM scored;
