-- The live smart-meter feed `uv run meter-sim` produces: one row per meter per reading.
-- Flink creates the topic and registers the Avro schema, so the simulator needs no schema of its own.
CREATE TABLE IF NOT EXISTS `meter_readings` (
  `meter_id` STRING COMMENT 'Smart meter identifier (M001-M005)',
  `household_clock` STRING COMMENT 'Time of day at the house when the reading was taken, HH:mm',
  `voltage_v` DOUBLE COMMENT 'Supply voltage in volts',
  `current_a` DOUBLE COMMENT 'Current drawn in amperes',
  `power_w` DOUBLE COMMENT 'Active power the meter reports, in watts',
  `energy_kwh` DOUBLE COMMENT 'Energy the meter has registered since the start of the run, in kWh',
  `event_time` TIMESTAMP(3) COMMENT 'Wall-clock time the reading was produced',
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECOND
)
DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'connector' = 'confluent',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'avro-registry'
);
