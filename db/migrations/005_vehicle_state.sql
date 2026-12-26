-- The latest known state of each vehicle, kept by the analyzer for the map.
CREATE SEQUENCE vehicle_state_version;

CREATE TABLE vehicle_state (
    oem         text             NOT NULL,
    vehicle_id  text             NOT NULL,
    ts          timestamptz      NOT NULL,
    lat         double precision,
    lon         double precision,
    position_ts timestamptz,
    speed_kmh   real,
    heading_deg real,
    fuel_pct    real,
    battery_pct real,
    ignition_on boolean,
    -- Bumped on every change, so the API can ask "what is new since N".
    version     bigint           NOT NULL DEFAULT nextval('vehicle_state_version'),
    updated_at  timestamptz      NOT NULL DEFAULT now(),
    PRIMARY KEY (oem, vehicle_id)
);

CREATE INDEX vehicle_state_changes ON vehicle_state (version);
