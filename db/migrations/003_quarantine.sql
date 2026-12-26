-- Payloads no mapping could read, loaded from quarantine.events. Never deleted.
CREATE TABLE quarantine (
    id                bigserial   PRIMARY KEY,
    oem               text        NOT NULL,
    payload           bytea       NOT NULL,
    reason            text        NOT NULL,
    received_at       timestamptz NOT NULL,
    source_topic      text        NOT NULL,
    source_partition  integer     NOT NULL,
    source_offset     bigint      NOT NULL,
    quarantined_at    timestamptz NOT NULL DEFAULT now(),
    status            text        NOT NULL DEFAULT 'pending'
                                  CHECK (status IN ('pending', 'replayed')),
    -- The newest mapping already tried, so a replay is attempted once per change.
    tried_mapping_id  integer     NOT NULL DEFAULT 0,
    replayed_at       timestamptz,
    UNIQUE (source_topic, source_partition, source_offset)
);

CREATE INDEX quarantine_pending ON quarantine (oem, id) WHERE status = 'pending';
