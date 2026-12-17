import asyncio
import json
import logging
import math
import random
import statistics
import time
from datetime import datetime, timezone
from uuid import uuid4

import asyncpg
from aiokafka import AIOKafkaProducer
from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field

from config import BROKER, PARTITIONS, RAW
from validation import dumps, utc_string

logger = logging.getLogger("streamguard.benchmark")


class Burst(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    size: int = Field(default=10000, ge=100, le=50000, multiple_of=20)


def pack(row):
    return {
        **dict(row),
        "started_at": utc_string(row["started_at"]),
        "finished_at": utc_string(row["finished_at"]) if row["finished_at"] else None,
        "scorecard": json.loads(row["scorecard"]) if row["scorecard"] else None,
    }


def peak_rate(times):
    times = sorted(times)
    left = best = 0
    for i, stamp in enumerate(times):
        while stamp - times[left] >= 1_000_000:
            left += 1
        best = max(best, i - left + 1)
    return best


def score(rows, peaks, drain_ms):
    durations = sorted((r["ack_us"] - r["sent_us"]) / 1000 for r in rows)
    if not durations or durations[0] < 0:
        raise ValueError("Invalid acknowledgement timestamps")
    count = len(rows)
    recovered = sum(r["kind"] == "repairable" and r["outcome"] == "HEALED" for r in rows)
    repairable = sum(r["kind"] == "repairable" for r in rows)
    bad = sum(r["kind"] == "invalid" for r in rows)
    return {
        "events": count,
        "injected_faults": repairable + bad,
        "repairable": repairable,
        "unrecoverable": bad,
        "recovered": recovered,
        "quarantined": sum(r["outcome"] == "DLQ" for r in rows),
        "peak_eps": peak_rate([r["ack_us"] for r in rows]),
        "mean_ms": round(statistics.fmean(durations), 2),
        **{f"p{p}_ms": round(durations[math.ceil(count * p / 100) - 1], 2) for p in (50, 95, 99)},
        "recovery_pct": round(100 * recovered / repairable, 2) if repairable else None,
        "peak_partition_lag": max(peaks),
        "partition_peaks": list(peaks),
        "drain_ms": round(drain_ms, 2),
    }


class Benchmarks:
    def __init__(self, engine):
        self.engine = engine
        self.active = None
        self.task = None
        self.latest = None
        self.peaks = [0] * PARTITIONS
        self.progress = 0

    async def history(self, limit=20):
        rows = await self.engine.db.fetch(
            "SELECT * FROM benchmark_runs ORDER BY started_at DESC LIMIT $1", limit
        )
        return [pack(row) for row in rows]

    def status(self):
        if self.active:
            return {**self.active, "processed": self.progress, "partition_peaks": list(self.peaks)}
        return self.latest

    async def start(self, size, wait):
        if not self.engine.ready():
            raise HTTPException(503, "Pipeline warming up")
        if self.active:
            raise HTTPException(409, "A benchmark is already running")
        run_id = uuid4().hex
        try:
            row = await self.engine.db.fetchrow(
                """INSERT INTO benchmark_runs(id,size,version)
                VALUES($1,$2,$3) RETURNING *""",
                run_id,
                size,
                self.engine.contracts.snapshot.version,
            )
        except asyncpg.UniqueViolationError:
            raise HTTPException(409, "A benchmark is already running")
        self.active = pack(row)
        self.peaks = list(self.engine.lags)
        self.progress = 0
        self.task = asyncio.create_task(self.run(run_id, size), name="benchmark")
        if wait:
            return await asyncio.shield(self.task)
        return self.status()

    def metadata(self, msg):
        if not self.active:
            return None
        headers = dict(msg.headers or ())
        if headers.get("benchmark") != self.active["id"].encode():
            return None
        try:
            seq = int(headers["seq"])
            sent = int(headers["sent-us"])
            if 0 <= seq < self.active["size"] and 0 < sent < 2**63:
                kind = "repairable" if seq % 20 < 2 else "invalid" if seq % 20 == 2 else "clean"
                return self.active["id"], seq, kind, sent
        except (KeyError, ValueError, TypeError):
            return None
        return None

    async def inject(self, producer, run_id, size):
        futures = []
        rng = random.Random(41)
        for i in range(size):
            entity = rng.randrange(120)
            amount = round(min(1450, max(350, rng.gauss(900, 190))), 2)
            if i % 20 < 2:
                amount = str(amount)
            elif i % 20 == 2:
                amount = "unknown"
            event_id = run_id + "-" + str(i)
            body = {
                "event_id": event_id,
                "entity_id": f"bench-{entity:03d}",
                "timestamp": utc_string(datetime.now(timezone.utc)),
                "amount": amount,
                "currency": "INR",
                "channel": rng.choice(("upi", "wallet", "card")),
                "region": ("north", "south", "east", "west")[entity % 4],
            }
            payload = dumps(body).encode()
            headers = [
                ("benchmark", run_id.encode()),
                ("seq", str(i).encode()),
                ("sent-us", str(time.time_ns() // 1000).encode()),
            ]
            futures.append(
                await producer.send(RAW, payload, key=event_id.encode(), headers=headers)
            )
            if i % 256 == 255:
                await asyncio.sleep(0)
        targets = [-1] * PARTITIONS
        for reply in await asyncio.gather(*futures):
            targets[reply.partition] = max(targets[reply.partition], reply.offset)
        return targets

    async def execute(self, run_id, size):
        producer = AIOKafkaProducer(
            bootstrap_servers=BROKER,
            acks="all",
            enable_idempotence=True,
            max_batch_size=131072,
            linger_ms=2,
        )
        try:
            await producer.start()
            targets = await self.inject(producer, run_id, size)
            end = time.perf_counter()
            while any(a < b for a, b in zip(self.engine.positions, targets)):
                await asyncio.sleep(0.005)
            drain = (time.perf_counter() - end) * 1000
            peaks = self.peaks.copy()
            while True:
                self.progress = await self.engine.db.fetchval(
                    "SELECT count(*) FROM benchmark_samples WHERE run_id=$1 AND ack_us IS NOT NULL",
                    run_id,
                )
                if self.progress >= size:
                    break
                await asyncio.sleep(0.08)
            rows = await self.engine.db.fetch(
                "SELECT * FROM benchmark_samples WHERE run_id=$1", run_id
            )
            return score(rows, peaks, drain)
        finally:
            await asyncio.wait_for(producer.stop(), 10)

    async def run(self, run_id, size):
        card = None
        failure = None
        try:
            async with asyncio.timeout(150):
                card = await self.execute(run_id, size)
        except asyncio.CancelledError:
            failure = "Backend shutting down"
        except Exception as exc:
            logger.exception("Burst %s failed", run_id)
            failure = type(exc).__name__ + ": " + str(exc)[:240]
        try:
            row = await self.engine.db.fetchrow(
                """UPDATE benchmark_runs SET
                status=$2,scorecard=$3,failure=$4,finished_at=clock_timestamp()
                WHERE id=$1 RETURNING *""",
                run_id,
                "FAILED" if failure else "COMPLETED",
                dumps(card) if card else None,
                failure,
            )
            self.latest = pack(row)
            return self.latest
        finally:
            self.active = None
