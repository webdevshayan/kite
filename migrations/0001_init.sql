-- Kite initial schema.
-- `clicks` intentionally has no foreign key: the pipeline write path is
-- append-only and must never pay a FK check on the hot path.

CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE api_keys (
    id         uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name       TEXT NOT NULL,
    key_hash   TEXT NOT NULL UNIQUE,        -- sha256 hex of the plaintext key
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    revoked    BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE links (
    id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    code       TEXT NOT NULL UNIQUE,
    target     TEXT NOT NULL,
    api_key_id UUID REFERENCES api_keys(id) ON DELETE SET NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE clicks (
    link_id  UUID NOT NULL,
    ts       TIMESTAMPTZ NOT NULL,
    country  TEXT NOT NULL,
    referrer TEXT NOT NULL
);

-- The only access pattern is "all clicks for one link, time-bounded".
CREATE INDEX clicks_link_ts_idx ON clicks (link_id, ts DESC);
