CREATE TABLE geofences (
    id         serial      PRIMARY KEY,
    name       text        NOT NULL UNIQUE,
    area       geography(Polygon, 4326) NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX geofences_area ON geofences USING gist (area);

-- Which geofences the vehicle was inside at its last known position.
ALTER TABLE vehicle_state ADD COLUMN inside integer[] NOT NULL DEFAULT '{}';

CREATE TABLE alerts (
    id         bigserial   PRIMARY KEY,
    oem        text        NOT NULL,
    vehicle_id text        NOT NULL,
    kind       text        NOT NULL,
    ts         timestamptz NOT NULL,
    lat        double precision,
    lon        double precision,
    detail     text        NOT NULL,
    ref        text        NOT NULL DEFAULT '',  -- e.g. the geofence id
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (oem, vehicle_id, kind, ts, ref)
);
CREATE INDEX alerts_recent ON alerts (created_at DESC);
