-- Versioned OEM mappings. The spec is data interpreted by meridian/mappings.py.
CREATE TABLE mappings (
    id         serial      PRIMARY KEY,
    oem        text        NOT NULL,
    version    integer     NOT NULL CHECK (version >= 1),
    spec       jsonb       NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (oem, version)
);
