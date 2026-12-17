# StreamGuard operations and API reference

[Return to the quick start](../README.md)

## Existing volumes and v1 migration

Stop the previous stack with `docker compose down` and back up all volumes. Keep the same Compose project name. If your existing database used a password rather than the generated volume, set `POSTGRES_PASSWORD` in your local, ignored `.env` before starting this version. The value must match the current PostgreSQL password. Changing an environment variable does not rotate an existing database password.

Fresh PostgreSQL volumes run database/init.sql. The backend runs backend/migrate.sql
on every startup under a transaction lock. It adds v2 columns and tables,
backfills v1 INR totals once and preserves the partition-zero checkpoint, outbox,
incident history, audits, DLQ and replay flags. The first contract version is
seeded only once. Old incidents retain a null contract version. Cluster tracking
and availability measurement start with v2. Kafka expands raw-events in place
to four partitions. Partition expansion changes key placement and is irreversible.
Stop v1 before migration and do not switch back to its single-partition worker.

## Dashboard controls

- **Data Contracts** shows the active version. Add the prefilled UPI maximum,
  then send the ₹2,00,001 test event. Inspect the resulting RULE_ incident.
  Toggle that rule off and repeat. The separate anomaly detector may still
  quarantine the value with AMOUNT_ZSCORE. To demonstrate a clean toggle,
  use a UPI cap of 850 and a test amount of 900 with the default baseline.
- **Benchmarks** runs a real, unthrottled burst alongside the synthetic stream.
  Run 10K or choose a smaller size. Select a previous timestamp to compare.
  Test traffic contributes to live counts, INR sums, baselines and alerts.
- **Overview** lets you select a partition or processing stage. Lag compares
  the broker end with the next committed offset. The four input rates are
  processed decisions per second. Edge rates count decisions routed to clean
  or DLQ, with suppressed duplicates shown in the healing detail. Stage means
  show record age on fetch, validation/routing and repair-check duration per
  input, then send-to-ack time per published output. A dash means no sample.
- **Incidents** groups failures by reason, field, channel and region over the
  preceding five minutes. Repeated members count once per incident and cause.
  OPEN indicates a quarantined member. Fully recovered or suppressed groups
  are AUTO_MITIGATED. Manual resolution or five minutes of inactivity closes a
  group and retains its final snapshot. New occurrences start a new group.
- **Quarantine** retains the original JSON. Correct the replay payload,
  including stale timestamps when necessary. One replay is allowed per row.
  The replay goes through the current contract and can produce a new incident.
- **Alerts** shows the last 50 payloads and delivery states. Alerts fire once
  per transition below 95% measured health and once per cluster crossing 25
  occurrences. Leave ALERT_WEBHOOK_URL empty for local inspection. An
  explicitly configured HTTP(S) destination receives JSON with a stable
  X-StreamGuard-Alert header, a four-second timeout and up to three attempts.
  The retained queue is bounded to 50 alerts including pending retries.

## REST and WebSocket contract

All backend routes use port 8000. The dashboard proxies /api/ and /ws/ on
port 3000. Use JSON content type for request bodies.

| Method | Route | Behavior |
| --- | --- | --- |
| GET | /health | 200 ready or 503 degraded |
| GET | /api/metrics | Latest sample and history |
| GET | /api/incidents | Optional limit, before, outcome, fault_id |
| GET | /api/dlq | Optional limit, before, include_replayed |
| POST | /api/dlq/{id}/replay | Empty object or corrected payload property |
| POST | /api/chaos | kind and count (4–1000) |
| GET | /api/contracts | Latest version or ?version=1 |
| POST | /api/contracts | Append a validated rule, return full version |
| PATCH | /api/contracts | id, optional expected_version and enabled or replacement rule |
| POST | /api/contracts/probe | Synthetic amount and channel through raw-events |
| POST | /api/benchmark/run | size (100–50000, multiple of 20), ?wait=false for 202 |
| GET | /api/benchmark/runs | Recent scorecards and running status |
| GET | /api/clusters | Rolling groups and closed snapshots |
| POST | /api/clusters/{id}/resolve | Close the current group |
| GET | /api/alerts | Latest 50 alerts, newest first |
| WS | /ws/telemetry | One snapshot per second |

Example rule body for POST /api/contracts

```json
{
  "field_name": "amount",
  "rule_type": "range",
  "parameters": {"maximum": 200000, "channel": "upi"},
  "severity": "QUARANTINE"
}
```

Snapshots retain all v1 keys and add contract_version, partitions, topology,
impact, clusters, alerts and benchmark. The incident inspector polls REST.
Contract writes are serialized and create immutable versions. The local
process swaps the compiled snapshot after SQL commit and publishes
contract_updated over Redis. The listener also reconciles SQL every three
seconds to recover missed notifications. Each batch retains one snapshot.
The response reload_ms measures the local write and activation duration.
Sub-100 ms activation is a target, not a hard real-time guarantee.

Rules may match one channel or all channels. Supported checks are RE2 regex
full matches, inclusive amount ranges, text enums and timestamp max_skew in
seconds. AUTO_HEAL applies repairs in this order – rename_field, coerce_numeric,
cache_impute (region only), clamp_range. All applicable checks must then
pass. QUARANTINE has no repair strategy. When rules are disabled, the core
record envelope still requires seven canonical fields, bounded safe IDs,
valid timestamp syntax, a finite positive amount up to 1e12, no unknown
fields, and a JSON payload up to 64 KiB. Duplicate IDs are suppressed before
repairs. Default amount maximum is 100 million INR.

## Metrics and guarantees

- Redis stores sg:seen:{event_id}, sg:entity:{entity_id}, sg:baseline and
  baseline:{channel}:{region}. Only accepted amounts train the windows.
  A cohort with fewer than 30 observations uses the global population
  mean and deviation. Scoring waits for 30 samples and floors sigma at 0.01.
- Four async consumers use streamguard-v1 with explicit partition ownership.
  SQL commits the decision, audit, pending cache delta, offset and outbox
  together. Cache deltas are recoverable. Redis state loss can shorten the
  deduplication window. Output is at least once. Downstream consumers can
  deduplicate on the outbox-id header after a publish-before-delete crash.
- Dashboard p95 is the 10-second event-weighted batch processing time from
  fetch return through persistence and cache update. Health is the percentage
  outside quarantine over up to 60 seconds, including suppressed duplicates.
  No observations display zero health without firing a low-health alert.
- Impact is cumulative INR face value at decision time. A replay never
  removes the original quarantine decision. Unreadable amounts are counted
  separately. Values do not represent money saved. SLA uptime estimates
  backend worker availability since migration using elapsed time and
  readiness heartbeats, crediting at most 1.5 seconds per healthy sample.
  Long gaps include stack shutdowns. It is not an external availability SLA.
- Benchmarks tag unique events with run ID, sequence and send time. Exactly
  10% contain numeric strings and 5% contain invalid amounts. The scorecard
  uses acknowledged outputs from that run only. Recovery percentage counts
  healed repairable injections divided by all repairable injections.
  Latency spans raw send to clean/DLQ broker acknowledgement. Percentiles
  use nearest ranks. Peak throughput counts the busiest sliding second of
  acknowledgements. Peak lag includes live traffic on each partition. Drain
  measures the time after burst acknowledgements until all final burst
  offsets have been committed. Concurrent runs return HTTP 409.
- The default generator rate is controlled by EVENTS_PER_SECOND (100).
  DEDUP_SECONDS (300), WINDOW_SIZE (500), Z_THRESHOLD (4.5) are runtime
  settings. MAX_SKEW_SECONDS (300) seeds the first version. Later changes
  use contract PATCH. Pipeline samples and benchmark detail rows expire
  after 24 hours. Scorecards and incident history persist. Monitor local
  storage and back up all volumes together.

## Verify

Use the default contract, no concurrent chaos jobs and an idle benchmark
runner. The integration checks insert test data and leave a disabled test
rule and persisted benchmark in the demo database. Use Bash, Git Bash or WSL.

```bash
docker compose exec -T backend python -m unittest -v
bash scripts/verify_v2.sh
```

The v2 test includes the v1 smoke suite, Pub/Sub, rule version conflicts,
a live probe, cohort state, threshold alerts and a 10K scorecard.
Internal endpoints remain kafka:9092, controller kafka:9093, redis:6379,
postgres:5432, producer:8100, backend:8000 and frontend:80.
This is a single-node reference deployment. Keep the unauthenticated console
on loopback. Public use requires identity, authorization, TLS, high
availability, secret management and environment-specific capacity tests.
