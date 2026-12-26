-- One vehicle's history, newest first: the trip query. Measured with
-- load/query_tuning.py on 2,000,000 rows: median 21.6 ms without, 1.2 ms with.
CREATE INDEX canonical_events_vehicle ON canonical_events (oem, vehicle_id, ts DESC);
