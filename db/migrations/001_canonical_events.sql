-- Canonical event v1. Mirrors meridian/canonical.py.
-- Value ranges are checked in the model only, so each rule lives in one place.
CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE canonical_events (
    event_id        uuid             NOT NULL,
    idempotency_key text             NOT NULL,
    oem             text             NOT NULL,
    vehicle_id      text             NOT NULL,
    ts              timestamptz      NOT NULL,
    lat             double precision,
    lon             double precision,
    speed_kmh       real,
    heading_deg     real,
    odometer_km     double precision,
    fuel_pct        real,
    battery_pct     real,
    engine_temp_c   real,
    ignition_on     boolean,
    mapping_version integer          NOT NULL,
    received_at     timestamptz      NOT NULL,
    -- TimescaleDB needs the partition column (ts) in every unique index.
    -- The key is built from the device timestamp, so same key means same ts.
    PRIMARY KEY (idempotency_key, ts)
);

-- Default 7-day chunks. No extra indexes until a query needs one.
SELECT create_hypertable(
    'canonical_events', by_range('ts'), create_default_indexes => FALSE
);
