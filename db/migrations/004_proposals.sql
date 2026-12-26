-- Mappings proposed by the agent, with their test results, awaiting a person.
CREATE TABLE proposals (
    id              serial      PRIMARY KEY,
    oem             text        NOT NULL,
    spec            jsonb       NOT NULL,
    report          jsonb       NOT NULL,
    provider        text        NOT NULL,
    status          text        NOT NULL DEFAULT 'pending'
                                CHECK (status IN ('pending', 'approved', 'rejected')),
    created_at      timestamptz NOT NULL DEFAULT now(),
    decided_at      timestamptz,
    mapping_version integer
);
