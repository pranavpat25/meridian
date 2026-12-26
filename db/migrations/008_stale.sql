-- Set once when a device falls silent, cleared by its next event.
ALTER TABLE vehicle_state ADD COLUMN stale boolean NOT NULL DEFAULT false;
