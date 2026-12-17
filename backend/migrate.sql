SELECT pg_advisory_xact_lock(721402);
CREATE TABLE IF NOT EXISTS data_contracts (
    version bigint PRIMARY KEY,
    rules jsonb NOT NULL CHECK (jsonb_typeof(rules)='array'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS platform_state (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    low_health boolean NOT NULL DEFAULT false,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    last_sample timestamptz,
    available_seconds double precision NOT NULL DEFAULT 0
);
ALTER TABLE processed_offsets ADD COLUMN IF NOT EXISTS recovered_inr numeric NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS dlq_inr numeric NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS unknown_inr bigint NOT NULL DEFAULT 0;
INSERT INTO processed_offsets(partition_id,last_offset)
SELECT p,-1 FROM generate_series(0,3) p ON CONFLICT DO NOTHING;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM platform_state) THEN
        INSERT INTO platform_state DEFAULT VALUES;
        UPDATE processed_offsets p SET recovered_inr=COALESCE((
            SELECT sum((a.after_payload->>'amount')::numeric)
            FROM audit_logs a JOIN incidents i ON i.id=a.incident_id
            WHERE i.partition_id=p.partition_id AND i.outcome='HEALED'),0);
        WITH old AS (
            SELECT i.partition_id, CASE WHEN d.payload->>'currency'='INR' AND
               coalesce(d.payload->>'amount',d.payload->>'txn_amount') ~ '^[0-9]{1,12}([.][0-9]+)?$'
               THEN coalesce(d.payload->>'amount',d.payload->>'txn_amount')::numeric END amount
            FROM dlq_records d JOIN incidents i ON i.id=d.id
        ), amounts AS (
            SELECT partition_id,sum(amount) AS total,count(*)-count(amount) AS unknown
            FROM old GROUP BY partition_id
        )
        UPDATE processed_offsets p SET dlq_inr=coalesce(a.total,0),unknown_inr=a.unknown
        FROM amounts a WHERE a.partition_id=p.partition_id;
    END IF;
END $$;
ALTER TABLE incidents ADD COLUMN IF NOT EXISTS contract_version bigint;
ALTER TABLE pipeline_metrics ADD COLUMN IF NOT EXISTS partition_stats jsonb,
    ADD COLUMN IF NOT EXISTS stage_stats jsonb;
CREATE TABLE IF NOT EXISTS benchmark_runs (
    id text PRIMARY KEY,
    size int NOT NULL CHECK(size BETWEEN 100 AND 50000),
    version bigint NOT NULL REFERENCES data_contracts(version),
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz,
    status text NOT NULL DEFAULT 'RUNNING' CHECK(status IN ('RUNNING','COMPLETED','FAILED')),
    scorecard jsonb,
    failure text
);
CREATE UNIQUE INDEX IF NOT EXISTS one_running ON benchmark_runs(status) WHERE status='RUNNING';
CREATE TABLE IF NOT EXISTS benchmark_samples (
    run_id text NOT NULL REFERENCES benchmark_runs(id) ON DELETE CASCADE,
    seq int NOT NULL,
    kind text NOT NULL,
    outcome text NOT NULL,
    sent_us bigint NOT NULL,
    ack_us bigint,
    PRIMARY KEY(run_id,seq)
);
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS run_id text,
    ADD COLUMN IF NOT EXISTS seq integer;
CREATE TABLE IF NOT EXISTS incident_clusters (
    id bigserial PRIMARY KEY,
    failure_code text NOT NULL,
    field_name text NOT NULL,
    channel text NOT NULL,
    region text NOT NULL,
    first_seen timestamptz NOT NULL DEFAULT clock_timestamp(),
    last_seen timestamptz NOT NULL DEFAULT clock_timestamp(),
    occurrence_count bigint NOT NULL DEFAULT 0,
    affected_entities text[] NOT NULL DEFAULT '{}',
    status text NOT NULL DEFAULT 'AUTO_MITIGATED' CHECK(status IN ('OPEN','AUTO_MITIGATED','RESOLVED')),
    notified boolean NOT NULL DEFAULT false
);
CREATE UNIQUE INDEX IF NOT EXISTS active_incident_key
    ON incident_clusters(failure_code,field_name,channel,region) WHERE status<>'RESOLVED';
CREATE INDEX IF NOT EXISTS clusters_recent ON incident_clusters(last_seen DESC);
CREATE TABLE IF NOT EXISTS cluster_members (
    cluster_id bigint NOT NULL REFERENCES incident_clusters(id) ON DELETE CASCADE,
    incident_id bigint NOT NULL REFERENCES incidents(id) ON DELETE CASCADE,
    observed_at timestamptz NOT NULL,
    entity text,
    quarantine boolean NOT NULL,
    PRIMARY KEY(cluster_id,incident_id)
);
CREATE INDEX IF NOT EXISTS membership_clock ON cluster_members(cluster_id,observed_at);
CREATE TABLE IF NOT EXISTS alert_events (
    id bigserial PRIMARY KEY,
    fired_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    payload jsonb NOT NULL,
    delivery text NOT NULL,
    attempts integer NOT NULL DEFAULT 0,
    retry_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
UPDATE benchmark_runs SET status='FAILED',finished_at=clock_timestamp(),
    failure='Backend restarted during burst' WHERE status='RUNNING';
