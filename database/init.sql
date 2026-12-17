BEGIN;

CREATE TABLE processed_offsets (
    partition_id integer PRIMARY KEY,
    last_offset bigint NOT NULL,
    cache_delta jsonb,
    valid bigint NOT NULL DEFAULT 0,
    healed bigint NOT NULL DEFAULT 0,
    suppressed bigint NOT NULL DEFAULT 0,
    quarantined bigint NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE incidents (
    id bigserial PRIMARY KEY,
    partition_id integer NOT NULL,
    source_offset bigint NOT NULL,
    event_id text,
    fault_id text,
    classification text NOT NULL CHECK (classification IN ('RECOVERABLE','UNRECOVERABLE')),
    outcome text NOT NULL CHECK (outcome IN ('HEALED','SUPPRESSED','DLQ')),
    reason_codes text[] NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (partition_id,source_offset)
);
CREATE INDEX incidents_fault ON incidents(fault_id,id DESC) WHERE fault_id IS NOT NULL;
CREATE INDEX incidents_outcome ON incidents(outcome,id DESC);

CREATE TABLE audit_logs (
    incident_id bigint PRIMARY KEY REFERENCES incidents(id) ON DELETE CASCADE,
    before_payload jsonb NOT NULL,
    after_payload jsonb NOT NULL,
    healing_actions jsonb NOT NULL CHECK (jsonb_typeof(healing_actions)='array'),
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE dlq_records (
    id bigint PRIMARY KEY REFERENCES incidents(id) ON DELETE CASCADE,
    payload jsonb NOT NULL,
    reason_codes text[] NOT NULL,
    replay_payload jsonb,
    replayed_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX dlq_open ON dlq_records(id DESC) WHERE replayed_at IS NULL;

CREATE TABLE pipeline_metrics (
    sampled_at timestamptz PRIMARY KEY,
    eps double precision NOT NULL,
    p95_ms double precision NOT NULL,
    health double precision NOT NULL CHECK (health BETWEEN 0 AND 100),
    valid bigint NOT NULL,
    healed bigint NOT NULL,
    suppressed bigint NOT NULL,
    quarantined bigint NOT NULL,
    lag bigint NOT NULL,
    pending bigint NOT NULL
);

CREATE TABLE outbox (
    id bigserial PRIMARY KEY,
    topic text NOT NULL CHECK (topic IN ('raw-events','clean-events','dlq-events')),
    message_key text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
COMMIT;
