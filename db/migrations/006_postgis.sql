-- Trips and geofences need PostGIS. Declare it in the schema, not only in the
-- Docker init script.
CREATE EXTENSION IF NOT EXISTS postgis;
