\connect incidents incidents
CREATE TABLE IF NOT EXISTS incidents (
    id           BIGSERIAL PRIMARY KEY,
    ticket       TEXT        NOT NULL UNIQUE,
    fingerprint  TEXT        NOT NULL,
    alertname    TEXT        NOT NULL,
    severity     TEXT        NOT NULL,
    priority     TEXT        NOT NULL,
    category     TEXT,
    service      TEXT,
    instance     TEXT,
    summary      TEXT        NOT NULL,
    description  TEXT,
    status       TEXT        NOT NULL DEFAULT 'OPEN' CHECK (status IN ('OPEN', 'RESOLVED')),
    runbook      TEXT,
    links        JSONB,
    labels       JSONB,
    occurrences  INTEGER     NOT NULL DEFAULT 1,
    started_at   TIMESTAMPTZ NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    resolved_at  TIMESTAMPTZ
);
CREATE UNIQUE INDEX IF NOT EXISTS incidents_open_fingerprint
    ON incidents (fingerprint) WHERE status = 'OPEN';
