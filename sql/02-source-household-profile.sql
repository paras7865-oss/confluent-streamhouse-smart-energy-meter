-- One row per house: what the utility knows about it. Upsert, keyed by meter_id, so the
-- latest row per meter is the profile. This is the table to enable a Lightning Table on.
CREATE TABLE IF NOT EXISTS `household_profile` (
  `meter_id` STRING COMMENT 'Smart meter identifier (M001-M005)',
  `household_name` STRING COMMENT 'Name the household is known by',
  `city` STRING COMMENT 'City the house is in',
  `sanctioned_load_w` INT COMMENT 'Load the connection is sanctioned for, in watts; drawing more risks a penalty',
  `tariff_plan` STRING COMMENT 'Tariff plan of the connection',
  `known_appliances` STRING COMMENT 'High-wattage appliances and their usual hours, e.g. geyser 2000W usually 06:00-06:45',
  PRIMARY KEY (`meter_id`) NOT ENFORCED
) DISTRIBUTED BY (`meter_id`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'connector' = 'confluent',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'avro-registry'
);
