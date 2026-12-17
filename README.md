# StreamGuard

StreamGuard checks payment events as they arrive in Kafka. When an upstream service sends an amount as `"900.00"`, the default contract converts it to a number and records the change. When it sends `"unknown"`, StreamGuard quarantines the record so an operator can correct and replay it.

This single-node demo generates synthetic INR transactions. It runs locally without external accounts or API keys.

## Run locally

Install Docker Desktop with Linux containers or Docker Engine with Compose v2. Start from the repository root with ports 3000 and 8000 free.

> **Upgrading an existing StreamGuard installation?** Follow the [volume and password instructions](docs/operations.md#existing-volumes-and-v1-migration) first.

```sh
docker compose up --build -d
docker compose ps
```

Wait for the producer and frontend to report healthy, then open the [dashboard](http://127.0.0.1:3000). The [API explorer](http://127.0.0.1:8000/docs) and [readiness check](http://127.0.0.1:8000/health) run on port 8000. To stop the services and keep your data, run `docker compose down`.

## Try it in two minutes

1. **Inspect a repair.** In Overview, inject **Corrupted Types** with 100 events. Select **View last run** to compare the original and repaired JSON. A quarter of this batch contains unreadable amounts.
2. **Replay a failure.** In Quarantine, change an invalid amount to `900`, refresh the timestamp if needed, then replay the record. Replay passes through the current rules.
3. **Change a contract.** In Data Contracts, set the UPI maximum to `850` and add the rule. Send a test UPI payment of `900`. Inspect the rule violation, disable the rule and send a fresh test.
4. **Measure load.** Open Benchmarks and select **Run 10K Load Benchmark**. Compare partition lag, recovery rate, drain time and latency percentiles across runs.

## How it works

```mermaid
flowchart TD
    G[Python event generator] --> K[Kafka raw-events · 4 partitions]
    K --> V[Async workers · validation and repair]
    R[(Redis · deduplication and baselines)] <--> V
    V --> P[(PostgreSQL · checkpoints, audit and outbox)]
    P --> O[Outbox publisher]
    O --> C[Kafka clean-events]
    O --> Q[Kafka dlq-events]
    P --> A[FastAPI · cluster and metric queries]
    A -->|REST and WebSocket| U[React dashboard]
```

- **Contracts.** PostgreSQL stores versioned rules. Redis Pub/Sub signals updates. Each in-flight batch keeps its original rule snapshot.
- **Recovery.** Four asynchronous consumers validate batches of up to 256 events. Each batch commits decisions, offsets, pending Redis changes and outbox rows together. The publisher delivers at least once. Downstream consumers can deduplicate retries by the `outbox-id` header.
- **Detection.** Rolling Z-scores use the channel and region once the cohort has 30 observations. Similar incidents are grouped by failure code, field, channel and region over five minutes.
- **Measurement.** The 10,000-event test injects 1,000 numeric strings and 500 invalid amounts. The scorecard measures time from sending each event to Kafka acknowledging its output. Benchmark events share the live stream and affect dashboard totals.

## Verification

Run against a fresh demo with default rules and no active injection. Use Bash, Git Bash or WSL for the integration script. It creates test data, a disabled rule and a benchmark scorecard.

```sh
docker compose exec -T backend python -m unittest -v
bash scripts/verify_v2.sh
```

The integration checks exercise Kafka output, duplicate suppression, corrected replay, contract updates, incident clustering, alerts and the 10,000-event benchmark.

## Configuration and limits

- On a fresh installation, PostgreSQL uses a generated password stored in the `db-auth` Docker volume. Back it up with the database. No environment file is required.
- To override settings, copy [`.env.example`](.env.example) to a local `.env`. Keep that file private. Leave `ALERT_WEBHOOK_URL` blank for local alerts. A configured destination receives incident metadata.
- The dashboard and API bind to loopback. Use synthetic data only. This demo has no user authentication. Keep it off public networks.
- The deployment uses one Kafka broker and a single backend process with fixed partition assignments. Reported INR totals measure transaction values. Worker heartbeats provide an availability estimate.

See the [operations guide](docs/operations.md) for API routes, migration details, metric definitions and failure handling.
