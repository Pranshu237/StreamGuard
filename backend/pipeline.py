import asyncio
import json
import logging
import math
import time
from collections import Counter, deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewPartitions, NewTopic
from redis.asyncio import Redis

import observability as obs
from benchmark import Benchmarks
from config import (
    ACTIVE,
    BASELINE,
    BATCH,
    BROKER,
    CLEAN,
    DEAD,
    GROUP,
    PARTITIONS,
    PG,
    RAW,
    REDIS,
    WEBHOOK,
    settings,
)
from contracts import Contracts
from validation import ID, Window, decode, dumps, identifier, utc_string, validate

log = logging.getLogger("streamguard")
TPS = [TopicPartition(RAW, i) for i in range(PARTITIONS)]
CATEGORIES = ("valid", "healed", "suppressed", "quarantined")


async def ensure_topics():
    admin = AIOKafkaAdminClient(bootstrap_servers=BROKER)
    try:
        await admin.start()
        sizes = {RAW: PARTITIONS, CLEAN: 1, DEAD: 1}
        existing = set(await admin.list_topics())
        if RAW in existing:
            raw = (await admin.describe_topics([RAW]))[0]
            count = len(raw["partitions"])
            if 0 < count < PARTITIONS:
                await admin.create_partitions({RAW: NewPartitions(PARTITIONS)})
            if count > PARTITIONS:
                raise RuntimeError("Unexpected raw partition count")
        missing = [NewTopic(t, n, 1) for t, n in sizes.items() if t not in existing]
        if missing:
            await admin.create_topics(missing)
        for _ in range(30):
            meta = await admin.describe_topics(list(sizes))
            if len(meta) == 3 and all(
                t["error_code"] == 0
                and len(t["partitions"]) == sizes[t["topic"]]
                and all(p["leader"] >= 0 for p in t["partitions"])
                for t in meta
            ):
                return
            await asyncio.sleep(1)
        raise RuntimeError("Kafka topics unavailable")
    finally:
        await admin.close()


def fault_id(msg):
    value = dict(msg.headers or ()).get("fault-id")
    if value:
        text = value.decode("ascii", "replace")
        if ID.fullmatch(text):
            return text
    return None


def baseline(key):
    return "baseline:" + ":".join(key)


def window(items):
    return Window(float(item.rsplit(":", 1)[1]) for item in items)


class Pipeline:
    def __init__(self):
        self.db = None
        self.cache = Redis.from_url(
            REDIS, decode_responses=True, socket_timeout=4, socket_connect_timeout=4
        )
        self.tasks = []
        self.latencies = deque(maxlen=5000)
        self.history = deque(maxlen=60)
        self.snapshot = {}
        self.pulses = {}
        self.lags = [0] * PARTITIONS
        self.positions = [-1] * PARTITIONS
        self.notify = asyncio.Event()
        self.occupied = set()
        self.changed = asyncio.Condition()
        self.contracts = Contracts(self)
        self.bench = Benchmarks(self)
        self.times = obs.Timings()
        self.required = ["sample", "publish", "measure"] + [
            f"consumer-{p}" for p in range(PARTITIONS)
        ]

    async def start(self):
        self.db = await asyncpg.create_pool(
            **PG, min_size=3, max_size=14, command_timeout=30, timeout=8
        )
        await self.cache.ping()
        await ensure_topics()
        async with self.db.acquire() as conn, conn.transaction():
            await conn.execute(Path(__file__).with_name("migrate.sql").read_text())
        await self.contracts.setup()
        runs = await self.bench.history(1)
        self.bench.latest = runs[0] if runs else None
        for s in await self.db.fetch("SELECT * FROM processed_offsets ORDER BY updated_at"):
            if s["cache_delta"]:
                await self.apply_delta(
                    s["partition_id"], json.loads(s["cache_delta"]), s["last_offset"]
                )
        for pid in range(PARTITIONS):
            self.spawn("consumer-" + str(pid), self.consume, pid)
        for func in (self.publish, self.sample, self.measure, self.contracts.listen):
            self.spawn(func.__name__, func)
        if WEBHOOK:
            self.spawn("deliver", obs.deliver, self.db)

    def spawn(self, name, func, *args):
        self.tasks.append(asyncio.create_task(self.supervise(name, func, *args), name=name))

    async def close(self):
        if self.bench.task and not self.bench.task.done():
            self.bench.task.cancel()
            await asyncio.gather(self.bench.task, return_exceptions=True)
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        self.tasks.clear()
        if self.db:
            try:
                await asyncio.wait_for(self.db.close(), 10)
            except TimeoutError:
                self.db.terminate()
            self.db = None
        await self.cache.aclose()

    def beat(self, name):
        self.pulses[name] = time.monotonic()

    def operational(self):
        return all(time.monotonic() - self.pulses.get(name, -100) < 15 for name in self.required)

    def ready(self):
        return bool(self.snapshot) and self.operational()

    async def supervise(self, name, func, *args):
        delay = 1
        while True:
            started = time.monotonic()
            try:
                await func(*args)
            except Exception:
                self.pulses.pop(name, None)
                log.exception("%s failed, retrying", name)
            await asyncio.sleep(delay)
            delay = 1 if time.monotonic() - started > 30 else min(delay * 2, 10)

    @asynccontextmanager
    async def reserve(self, ids):
        async with self.changed:
            await self.changed.wait_for(lambda: self.occupied.isdisjoint(ids))
            self.occupied.update(ids)
        try:
            yield
        finally:
            async with self.changed:
                self.occupied.difference_update(ids)
                self.changed.notify_all()

    async def apply_delta(self, pid, delta, last):
        async with self.cache.pipeline(transaction=True) as pipe:
            for key in delta["seen"]:
                pipe.set("sg:seen:" + key, "1", pxat=delta["until"])
            for key, value in delta["entities"].items():
                pipe.set("sg:entity:" + key, value, pxat=delta["entity_until"])
            for key, samples in [(BASELINE, delta["samples"]), *delta.get("cohorts", {}).items()]:
                if samples:
                    pipe.zadd(key, samples)
                    pipe.zremrangebyrank(key, 0, -settings.window_size - 1)
                    if key != BASELINE:
                        pipe.expire(key, 86400)
            await pipe.execute()
        await self.db.execute(
            """UPDATE processed_offsets SET cache_delta=NULL
                               WHERE partition_id=$1 AND last_offset=$2""",
            pid,
            last,
        )

    def lag(self, pid, tail):
        value = max(0, tail - self.positions[pid] - 1)
        self.lags[pid] = value
        if self.bench.active:
            self.bench.peaks[pid] = max(value, self.bench.peaks[pid])

    async def measure(self):
        client = AIOKafkaConsumer(bootstrap_servers=BROKER, group_id=None, enable_auto_commit=False)
        try:
            await client.start()
            while True:
                ends = await client.end_offsets(TPS)
                for tp, tail in ends.items():
                    if "consumer-" + str(tp.partition) in self.pulses:
                        self.lag(tp.partition, tail)
                self.beat("measure")
                await asyncio.sleep(0.04 if self.bench.active else 0.3)
        finally:
            await client.stop()

    async def consume(self, pid):
        tp = TPS[pid]
        consumer = AIOKafkaConsumer(
            bootstrap_servers=BROKER,
            group_id=GROUP,
            enable_auto_commit=False,
            auto_offset_reset="none",
            fetch_max_wait_ms=60,
            fetch_min_bytes=4096,
            max_partition_fetch_bytes=2_000_000,
        )
        try:
            await consumer.start()
            consumer.assign([tp])
            state = await self.db.fetchrow(
                "SELECT * FROM processed_offsets WHERE partition_id=$1", pid
            )
            last = state["last_offset"]
            if state["cache_delta"]:
                await self.apply_delta(pid, json.loads(state["cache_delta"]), last)
            first = (await consumer.beginning_offsets([tp]))[tp]
            end = (await consumer.end_offsets([tp]))[tp]
            start = first if last == -1 else last + 1
            if not first <= start <= end:
                raise RuntimeError("Kafka retention gap or checkpoint mismatch")
            consumer.seek(tp, start)
            self.positions[pid] = start - 1
            self.lag(pid, end)
            while True:
                self.beat(f"consumer-{pid}")
                polled = await consumer.getmany(tp, timeout_ms=1000, max_records=BATCH)
                messages = polled.get(tp, [])
                if not messages:
                    continue
                self.lag(pid, consumer.highwater(tp) or 0)
                began = time.perf_counter()
                epoch = time.time() * 1000
                self.times.observe(
                    f"p{pid}", sum(max(0, epoch - m.timestamp) for m in messages), len(messages)
                )
                decoded = [decode(m.value) for m in messages]
                ids = sorted({k for obj, _ in decoded if (k := identifier(obj, "event_id"))})
                async with self.reserve(ids):
                    await self.process(pid, messages, last, decoded, ids)
                last = messages[-1].offset
                self.latencies.append(
                    (time.monotonic(), (time.perf_counter() - began) * 1000, len(messages))
                )
                await consumer.commit({tp: last + 1})
                self.positions[pid] = last
                self.lag(pid, consumer.highwater(tp) or 0)
        finally:
            await consumer.stop()

    async def process(self, pid, messages, last, decoded, ids):
        entities = sorted({k for obj, _ in decoded if (k := identifier(obj, "entity_id"))})
        keys = ["sg:seen:" + k for k in ids] + ["sg:entity:" + k for k in entities]
        values = await self.cache.mget(keys) if keys else []
        seen = {k for k, v in zip(ids, values) if v}
        regions = dict(zip(entities, values[len(ids) :]))
        need = set()
        for obj, _ in decoded:
            channel = identifier(obj, "channel")
            region = identifier(obj, "region") or regions.get(identifier(obj, "entity_id"))
            if channel and region:
                need.add((channel, region))
        ordered = sorted(need)
        async with self.cache.pipeline(transaction=False) as pipe:
            for key in [BASELINE, *map(baseline, ordered)]:
                pipe.zrange(key, -settings.window_size, -1)
            cached = await pipe.execute()
        samples = window(cached[0])
        cohorts = {k: window(records) for k, records in zip(ordered, cached[1:])}
        now = datetime.now(timezone.utc)
        ms = int(now.timestamp() * 1000)
        delta = dict(
            seen=[],
            entities={},
            samples={},
            cohorts={},
            until=ms + settings.dedup_seconds * 1000,
            entity_until=ms + 86400000,
        )
        counts = Counter()
        outputs, incidents, measures = [], [], []
        recovered = quarantined = Decimal(0)
        unknown = 0
        started = time.perf_counter_ns()
        healing = 0
        contract = self.contracts.snapshot
        for msg, (payload, error) in zip(messages, decoded):
            event = identifier(payload, "event_id")
            entity = identifier(payload, "entity_id")
            d = validate(
                payload, now, samples, regions.get(entity), event in seen, error, contract, cohorts
            )
            healing += d.repair_ns
            counts[d.outcome] += 1
            meta = self.bench.metadata(msg)
            tag = (None, None)
            if meta:
                rid, seq, kind, sent = meta
                tag = (rid, seq)
                measures.append(
                    (
                        rid,
                        seq,
                        kind,
                        d.outcome,
                        sent,
                        time.time_ns() // 1000 if d.outcome == "SUPPRESSED" else None,
                    )
                )
            if d.after is not None:
                entity = d.after["entity_id"]
                value = float(d.after["amount"])
                seen.add(event)
                delta["seen"].append(event)
                regions[entity] = delta["entities"][entity] = d.after["region"]
                key = (d.after["channel"], d.after["region"])
                if key not in cohorts:
                    cohorts[key] = Window()
                cohorts[key].add(value)
                samples.add(value)
                member = f"{pid}:{msg.offset}:{value}"
                stamp = time.time_ns() // 1000
                delta["samples"][member] = stamp
                delta["cohorts"].setdefault(baseline(key), {})[member] = stamp
                outputs.append((CLEAN, event, dumps(d.after), *tag))
                if d.outcome == "HEALED":
                    recovered += obs.amount(d.after) or Decimal(0)
            if d.outcome == "DLQ":
                value = obs.amount(d.before)
                unknown += int(value is None)
                quarantined += value or Decimal(0)
            if d.outcome != "VALID":
                incidents.append((msg, event, d, tag))
        self.times.observe(
            "validator", (time.perf_counter_ns() - started - healing) / 1e6, len(messages)
        )
        self.times.observe("healing", healing / 1e6, len(messages))
        new_last = messages[-1].offset
        async with self.db.acquire() as conn, conn.transaction():
            result = await conn.execute(
                """
                UPDATE processed_offsets SET last_offset=$2,cache_delta=$3,updated_at=now(),
                valid=valid+$4,healed=healed+$5,suppressed=suppressed+$6,quarantined=quarantined+$7,
                recovered_inr=recovered_inr+$9,dlq_inr=dlq_inr+$10,unknown_inr=unknown_inr+$11
                WHERE partition_id=$8 AND last_offset=$1 AND cache_delta IS NULL
            """,
                last,
                new_last,
                dumps(delta),
                counts["VALID"],
                counts["HEALED"],
                counts["SUPPRESSED"],
                counts["DLQ"],
                pid,
                recovered,
                quarantined,
                unknown,
            )
            if result != "UPDATE 1":
                raise RuntimeError("Stale partition writer")
            if incidents:
                await self.incidents(conn, pid, contract.version, incidents, outputs)
            if measures:
                await conn.executemany(
                    """INSERT INTO benchmark_samples(run_id,seq,kind,outcome,sent_us,ack_us)
                    VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING""",
                    measures,
                )
            if outputs:
                await conn.executemany(
                    """INSERT INTO outbox(topic,message_key,payload,run_id,seq)
                    VALUES($1,$2,$3,$4,$5)""",
                    outputs,
                )
        self.notify.set()
        await self.apply_delta(pid, delta, new_last)

    async def incidents(self, conn, pid, version, incidents, outputs):
        rows = await conn.fetchmany(
            """INSERT INTO incidents(partition_id,source_offset,event_id,fault_id,
            classification,outcome,reason_codes,contract_version)
            VALUES($1,$2,$3,$4,$5,$6,$7,$8) RETURNING id,source_offset""",
            [
                (
                    pid,
                    m.offset,
                    e,
                    fault_id(m),
                    "UNRECOVERABLE" if d.outcome == "DLQ" else "RECOVERABLE",
                    d.outcome,
                    d.reasons,
                    version,
                )
                for m, e, d, _ in incidents
            ],
        )
        offsets = {r["source_offset"]: r["id"] for r in rows}
        audits, dead, groups = [], [], []
        for msg, event, d, tag in incidents:
            key = offsets[msg.offset]
            groups.append((key, d))
            if d.outcome == "DLQ":
                dead.append((key, dumps(d.before), d.reasons))
                envelope = dict(
                    dlq_id=key,
                    reason_codes=d.reasons,
                    partition=pid,
                    contract_version=version,
                    source_offset=msg.offset,
                    payload=d.before,
                )
                if "OVERSIZE" in d.reasons:
                    envelope.update(payload=None, stored_in="dlq_records")
                outputs.append((DEAD, event or f"dlq-{key}", dumps(envelope), *tag))
            else:
                audits.append((key, dumps(d.before), dumps(d.after), dumps(d.actions)))
        if audits:
            await conn.executemany(
                """INSERT INTO audit_logs(incident_id,before_payload,after_payload,healing_actions)
                VALUES($1,$2,$3,$4)""",
                audits,
            )
        if dead:
            await conn.executemany(
                "INSERT INTO dlq_records(id,payload,reason_codes) VALUES($1,$2,$3)", dead
            )
        await obs.record_clusters(conn, groups)

    async def publish(self):
        producer = AIOKafkaProducer(
            bootstrap_servers=BROKER,
            enable_idempotence=True,
            acks="all",
            linger_ms=5,
            max_batch_size=65536,
        )
        try:
            await producer.start()
            while True:
                self.notify.clear()
                rows = await self.db.fetch("SELECT * FROM outbox ORDER BY id LIMIT 512")
                if rows:
                    receipts = []

                    def acknowledge(future, row, began):
                        if future.cancelled() or future.exception():
                            return
                        stamp = time.time_ns() // 1000
                        if row["run_id"]:
                            receipts.append((row["run_id"], row["seq"], stamp))
                        self.times.observe(row["topic"], (time.perf_counter() - began) * 1000, 1)

                    async with asyncio.timeout(30):
                        pending = []
                        for row in rows:
                            began = time.perf_counter()
                            future = await producer.send(
                                row["topic"],
                                row["payload"].encode(),
                                key=row["message_key"].encode(),
                                headers=[("outbox-id", str(row["id"]).encode())],
                            )
                            future.add_done_callback(lambda f, r=row, t=began: acknowledge(f, r, t))
                            pending.append(future)
                        await asyncio.gather(*pending)
                    async with self.db.acquire() as conn, conn.transaction():
                        if receipts:
                            await conn.executemany(
                                """UPDATE benchmark_samples SET ack_us=$3
                                WHERE run_id=$1 AND seq=$2 AND ack_us IS NULL""",
                                receipts,
                            )
                        await conn.execute(
                            "DELETE FROM outbox WHERE id=ANY($1::bigint[])", [r["id"] for r in rows]
                        )
                else:
                    try:
                        await asyncio.wait_for(self.notify.wait(), 0.5)
                    except TimeoutError:
                        pass
                self.beat("publish")
        finally:
            await asyncio.wait_for(producer.stop(), 10)

    def percentile(self, now):
        while self.latencies and self.latencies[0][0] < now - 10:
            self.latencies.popleft()
        rank = math.ceil(0.95 * sum(n for _, _, n in self.latencies))
        for _, duration, count in sorted(self.latencies, key=lambda x: x[1]):
            rank -= count
            if rank <= 0:
                return round(duration, 2)
        return 0.0

    async def counters(self):
        rows = await self.db.fetch("SELECT * FROM processed_offsets ORDER BY partition_id")
        totals = {k: sum(r[k] for r in rows) for k in CATEGORIES}
        sizes = [sum(r[k] for k in CATEGORIES) for r in rows]
        impact = {
            k: float(sum(r[k] for r in rows)) for k in ("recovered_inr", "dlq_inr", "unknown_inr")
        }
        return totals, sizes, impact

    async def sample(self):
        previous, old, _ = await self.counters()
        then = time.monotonic()
        cleanup = then
        while True:
            await asyncio.sleep(1)
            totals, sizes, impact = await self.counters()
            current = time.monotonic()
            duration = current - then
            counts = {k: totals[k] - previous[k] for k in CATEGORIES}
            eps = round(sum(counts.values()) / duration, 1)
            stages = self.times.read()
            parts = [
                dict(
                    id=i,
                    lag=self.lags[i],
                    eps=round((sizes[i] - old[i]) / duration, 1),
                    offset=self.positions[i],
                    age_ms=stages.get(f"p{i}"),
                )
                for i in range(PARTITIONS)
            ]
            topology = dict(
                stages=stages,
                input_eps=eps,
                clean_eps=round((counts["valid"] + counts["healed"]) / duration, 1),
                dlq_eps=round(counts["quarantined"] / duration, 1),
                suppressed_eps=round(counts["suppressed"] / duration, 1),
                healed_eps=round(counts["healed"] / duration, 1),
            )
            then, previous, old = current, totals, sizes
            sampled = datetime.now(timezone.utc)
            pending = await self.db.fetchval("SELECT count(*) FROM outbox")
            active = await self.cache.get(ACTIVE)
            p95 = self.percentile(current)
            self.history.append(dict(timestamp=utc_string(sampled), eps=eps, p95_ms=p95, **counts))
            recent = [
                x
                for x in self.history
                if (sampled - datetime.fromisoformat(x["timestamp"])).total_seconds() < 60
            ]
            breakdown = {k: sum(x[k] for x in recent) for k in CATEGORIES}
            total = sum(breakdown.values())
            health = 100 * (1 - breakdown["quarantined"] / total) if total else 0.0
            lag = sum(p["lag"] for p in parts)
            await self.db.execute(
                """INSERT INTO pipeline_metrics(sampled_at,eps,p95_ms,health,valid,healed,
                 suppressed,quarantined,lag,pending,partition_stats,stage_stats)
                 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)""",
                sampled,
                eps,
                p95,
                health,
                *[counts[k] for k in CATEGORIES],
                lag,
                pending,
                dumps(parts),
                dumps(topology),
            )
            self.beat("sample")
            impact["sla_uptime_pct"] = await obs.availability(
                self.db, self.operational(), health, total
            )
            await obs.expire_clusters(self.db)
            group_rows, alerts = await asyncio.gather(
                obs.clusters(self.db, 12), obs.alerts(self.db)
            )
            self.snapshot = dict(
                timestamp=utc_string(sampled),
                eps=eps,
                p95_ms=p95,
                health=round(health, 2),
                lag=lag,
                pending=pending,
                totals=totals,
                breakdown=breakdown,
                history=recent,
                active=json.loads(active) if active else None,
                partitions=parts,
                topology=topology,
                contract_version=self.contracts.snapshot.version,
                impact=impact,
                clusters=group_rows,
                alerts=alerts,
                benchmark=self.bench.status(),
            )
            if current >= cleanup:
                await self.db.execute(
                    "DELETE FROM pipeline_metrics WHERE sampled_at<now()-interval '24 hours'"
                )
                await self.db.execute(
                    "DELETE FROM benchmark_samples WHERE run_id IN (SELECT id FROM benchmark_runs WHERE finished_at<now()-interval '24 hours')"
                )
                cleanup = current + 600
