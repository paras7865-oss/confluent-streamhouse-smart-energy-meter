-- The five house profiles. Rendered from energy_guardian/households.py: edit the profiles there,
-- then run `uv run setup-tables --write-seed`. Running this again is harmless (upsert by meter_id).
INSERT INTO `household_profile` VALUES
  ('M001', 'Sharma residence', 'Rohtak', 5000, 'Domestic', 'geyser 2000W usually 06:00-06:45; microwave 1200W usually 07:15-08:00'),
  ('M002', 'Verma residence', 'Rohtak', 5000, 'Domestic', 'geyser 2000W usually 06:00-06:45'),
  ('M003', 'Gupta residence', 'Gurugram', 3000, 'Domestic', 'air conditioner 1500W usually 22:00-07:00; geyser 2000W usually 06:45-07:30; iron 1000W usually 07:00-07:30'),
  ('M004', 'Malik residence', 'Rohtak', 5000, 'Domestic', 'geyser 2000W usually 06:30-07:30; water pump 750W usually 08:00-08:30'),
  ('M005', 'Khan residence', 'Rohtak', 3000, 'Domestic', 'geyser 2000W usually 06:30-07:00');
