-- 1. Pricing rules (control-plane authoritative, integer micros per 1K tokens; never float)
CREATE TABLE IF NOT EXISTS pricing_rules (
    pricing_version              TEXT   NOT NULL,
    provider                     TEXT   NOT NULL,
    upstream_model               TEXT   NOT NULL,
    currency                     TEXT   NOT NULL,
    input_micros_per_1k          BIGINT NOT NULL CHECK (input_micros_per_1k >= 0),
    output_micros_per_1k         BIGINT NOT NULL CHECK (output_micros_per_1k >= 0),
    cached_input_micros_per_1k   BIGINT NOT NULL DEFAULT 0 CHECK (cached_input_micros_per_1k >= 0),
    cache_creation_micros_per_1k BIGINT NOT NULL DEFAULT 0 CHECK (cache_creation_micros_per_1k >= 0),
    reasoning_micros_per_1k      BIGINT NOT NULL DEFAULT 0 CHECK (reasoning_micros_per_1k >= 0),
    PRIMARY KEY (pricing_version, provider, upstream_model)
);
ALTER TABLE pricing_rules ADD COLUMN IF NOT EXISTS cached_input_micros_per_1k BIGINT NOT NULL DEFAULT 0;
ALTER TABLE pricing_rules ADD COLUMN IF NOT EXISTS cache_creation_micros_per_1k BIGINT NOT NULL DEFAULT 0;
ALTER TABLE pricing_rules ADD COLUMN IF NOT EXISTS reasoning_micros_per_1k BIGINT NOT NULL DEFAULT 0;

-- 2. Usage audit reports (correlated with Billing via request_uuid; out-of-order safe)
CREATE TABLE IF NOT EXISTS usage_reports (
    event_id            TEXT        PRIMARY KEY,
    request_uuid        TEXT        NOT NULL,
    request_id          TEXT        NOT NULL,
    node_id             TEXT        NOT NULL,
    occurred_at         TIMESTAMPTZ NOT NULL,
    duration_ms         BIGINT      NOT NULL,
    ttfb_ms             BIGINT      NOT NULL,
    team_id             TEXT        NOT NULL,
    member_id           TEXT        NOT NULL,
    virtual_key_id      TEXT        NOT NULL,
    requested_model     TEXT        NOT NULL,
    upstream_model      TEXT        NOT NULL,
    api_path            TEXT        NOT NULL,
    response_code       INTEGER     NOT NULL,
    failure_reason      TEXT        NOT NULL,
    token_usage_source  TEXT        NOT NULL,
    prompt_tokens       BIGINT      NOT NULL,
    completion_tokens   BIGINT      NOT NULL,
    total_tokens        BIGINT      NOT NULL,
    config_generation   TEXT        NOT NULL,
    pricing_version     TEXT        NOT NULL,
    attempts_json       JSONB       NOT NULL,
    streamed              BOOLEAN     NOT NULL DEFAULT FALSE,
    ttft_ms               BIGINT      NOT NULL DEFAULT 0,
    tpot_ms               BIGINT      NOT NULL DEFAULT 0,
    cached_input_tokens   BIGINT      NOT NULL DEFAULT 0,
    cache_creation_tokens BIGINT      NOT NULL DEFAULT 0,
    reasoning_tokens      BIGINT      NOT NULL DEFAULT 0,
    user_prompt           TEXT        NOT NULL DEFAULT '',
    received_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
ALTER TABLE usage_reports ADD COLUMN IF NOT EXISTS ttft_ms BIGINT NOT NULL DEFAULT 0;
ALTER TABLE usage_reports ADD COLUMN IF NOT EXISTS tpot_ms BIGINT NOT NULL DEFAULT 0;
ALTER TABLE usage_reports ADD COLUMN IF NOT EXISTS cached_input_tokens BIGINT NOT NULL DEFAULT 0;
ALTER TABLE usage_reports ADD COLUMN IF NOT EXISTS cache_creation_tokens BIGINT NOT NULL DEFAULT 0;
ALTER TABLE usage_reports ADD COLUMN IF NOT EXISTS reasoning_tokens BIGINT NOT NULL DEFAULT 0;
ALTER TABLE usage_reports ADD COLUMN IF NOT EXISTS user_prompt TEXT NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS idx_usage_reports_request_uuid ON usage_reports (request_uuid);
CREATE INDEX IF NOT EXISTS idx_usage_reports_team_time ON usage_reports (team_id, occurred_at DESC);

-- 3. Raw billing events (event_id unique idempotency constraint)
CREATE TABLE IF NOT EXISTS billing_events (
    event_id                TEXT        PRIMARY KEY,
    request_uuid            TEXT        NOT NULL,
    request_id              TEXT        NOT NULL,
    reservation_id          TEXT        NOT NULL,
    idempotency_key         TEXT        NOT NULL,
    occurred_at             TIMESTAMPTZ NOT NULL,
    team_id                 TEXT        NOT NULL,
    member_id               TEXT        NOT NULL,
    virtual_key_id          TEXT        NOT NULL,
    event_type              TEXT        NOT NULL,
    currency                TEXT        NOT NULL,
    estimated_amount_micros BIGINT,
    actual_amount_micros    BIGINT,
    prompt_tokens           BIGINT      NOT NULL,
    completion_tokens       BIGINT      NOT NULL,
    total_tokens            BIGINT      NOT NULL,
    token_usage_source      TEXT        NOT NULL,
    pricing_version         TEXT        NOT NULL,
    reason                  TEXT        NOT NULL,
    config_generation       TEXT        NOT NULL,
    node_id                 TEXT        NOT NULL,
    attempts_json           JSONB       NOT NULL,
    received_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_billing_events_reservation_id ON billing_events (reservation_id);
CREATE INDEX IF NOT EXISTS idx_billing_events_request_uuid ON billing_events (request_uuid);

-- 4. Reservation state machine (serialized per reservation_id via SELECT ... FOR UPDATE)
CREATE TABLE IF NOT EXISTS billing_reservations (
    reservation_id    TEXT        PRIMARY KEY,
    request_uuid      TEXT        NOT NULL,
    team_id           TEXT        NOT NULL,
    member_id         TEXT        NOT NULL,
    virtual_key_id    TEXT        NOT NULL,
    state             TEXT        NOT NULL,
    currency          TEXT        NOT NULL,
    estimated_micros  BIGINT      NOT NULL DEFAULT 0,
    actual_micros     BIGINT,
    pricing_version   TEXT        NOT NULL,
    expires_at        TIMESTAMPTZ NOT NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_billing_res_state_expires ON billing_reservations (state, expires_at);
CREATE INDEX IF NOT EXISTS idx_billing_res_request_uuid ON billing_reservations (request_uuid);

-- 5. Immutable ledger entries (sum of delta_micros always reconciles with reservation)
CREATE TABLE IF NOT EXISTS ledger_entries (
    entry_id        BIGSERIAL   PRIMARY KEY,
    event_id        TEXT        NOT NULL,
    reservation_id  TEXT        NOT NULL,
    request_uuid    TEXT        NOT NULL,
    team_id         TEXT        NOT NULL,
    entry_type      TEXT        NOT NULL,
    currency        TEXT        NOT NULL,
    delta_micros    BIGINT      NOT NULL,
    reason          TEXT        NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (event_id, entry_type)
);
CREATE INDEX IF NOT EXISTS idx_ledger_entries_reservation_id ON ledger_entries (reservation_id);
