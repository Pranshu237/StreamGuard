import asyncio
import json
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Literal
from uuid import uuid4

from aiokafka import AIOKafkaProducer
from fastapi import (
    FastAPI,
    HTTPException,
    Path,
    Query,
    Request,
    WebSocket,
    WebSocketDisconnect,
)
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field
from starlette.middleware.trustedhost import TrustedHostMiddleware

import observability as obs
from benchmark import Burst
from config import BROKER, CHAOS, RAW
from contracts import Patch, Rule
from pipeline import Pipeline
from validation import MAX_BYTES, dumps, identifier, reject_unsafe, utc_string

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("streamguard.api")
engine = Pipeline()


@asynccontextmanager
async def lifespan(app):
    for attempt in range(1, 13):
        try:
            await engine.start()
            break
        except Exception:
            await engine.close()
            if attempt == 12:
                raise
            logger.exception("Startup attempt %s failed", attempt)
            await asyncio.sleep(min(attempt, 5))
    try:
        yield
    finally:
        await engine.close()


app = FastAPI(title="StreamGuard", version="2.0.0", lifespan=lifespan)
app.add_middleware(TrustedHostMiddleware, allowed_hosts=["localhost", "127.0.0.1", "backend"])
ORIGINS = {f"http://{host}:{port}" for host in ("localhost", "127.0.0.1") for port in (3000, 8000)}


@app.middleware("http")
async def local_only(request: Request, call_next):
    if request.method in ("POST", "PATCH"):
        origin = request.headers.get("origin")
        if origin and origin not in ORIGINS:
            return JSONResponse({"detail": "Origin rejected"}, status_code=403)
        length = request.headers.get("content-length", "")
        if not length.isdigit() or len(length) > 7 or int(length) > MAX_BYTES + 1024:
            return JSONResponse({"detail": "Missing or excessive content length"}, status_code=413)
        if (
            length != "0"
            and request.headers.get("content-type", "").split(";")[0] != "application/json"
        ):
            return JSONResponse({"detail": "Expected application/json"}, status_code=415)
    return await call_next(request)


class Fault(BaseModel):
    model_config = ConfigDict(extra="forbid")
    kind: Literal["schema_drift", "corrupted_types", "duplicate_storm", "anomaly_spike"]
    count: int = Field(default=50, ge=4, le=1000, strict=True)


class Replay(BaseModel):
    model_config = ConfigDict(extra="forbid")
    payload: dict | None = None


@app.get("/health")
async def health():
    ready = engine.ready()
    return JSONResponse(
        {"status": "ready" if ready else "degraded"}, status_code=200 if ready else 503
    )


@app.get("/api/metrics")
async def metrics():
    if not engine.snapshot:
        raise HTTPException(503, "Warming up")
    return {**engine.snapshot, "ready": engine.ready()}


def unpack(row):
    data = dict(row)
    for key in ("before_payload", "after_payload", "healing_actions", "payload", "replay_payload"):
        if data.get(key) is not None:
            data[key] = json.loads(data[key])
    return data


@app.get("/api/incidents")
async def incidents(
    limit: int = Query(40, ge=1, le=100),
    outcome: Literal["HEALED", "SUPPRESSED", "DLQ"] | None = None,
    fault_id: str | None = Query(None, max_length=80, pattern=r"^[A-Za-z0-9_-]+$"),
    before: int | None = Query(None, gt=0, lt=2**63),
):
    rows = await engine.db.fetch(
        """
        SELECT i.*, COALESCE(a.before_payload,d.payload) AS before_payload,
               a.after_payload,a.healing_actions,d.replayed_at
        FROM incidents i LEFT JOIN audit_logs a ON a.incident_id=i.id
        LEFT JOIN dlq_records d ON d.id=i.id
        WHERE ($1::text IS NULL OR i.outcome=$1)
          AND ($2::text IS NULL OR i.fault_id=$2)
          AND ($3::bigint IS NULL OR i.id<$3)
        ORDER BY i.id DESC LIMIT $4
    """,
        outcome,
        fault_id,
        before,
        limit,
    )
    return [unpack(row) for row in rows]


@app.get("/api/dlq")
async def dlq(
    limit: int = Query(40, ge=1, le=100),
    include_replayed: bool = False,
    before: int | None = Query(None, gt=0, lt=2**63),
):
    rows = await engine.db.fetch(
        """
        SELECT d.*,i.event_id,i.fault_id FROM dlq_records d JOIN incidents i ON i.id=d.id
        WHERE ($1::boolean OR d.replayed_at IS NULL)
          AND ($2::bigint IS NULL OR d.id<$2)
        ORDER BY d.id DESC LIMIT $3
    """,
        include_replayed,
        before,
        limit,
    )
    return [unpack(row) for row in rows]


@app.post("/api/dlq/{id}/replay", status_code=202)
async def replay(id: int = Path(gt=0, lt=2**63), body: Replay | None = None):
    async with engine.db.acquire() as conn, conn.transaction():
        row = await conn.fetchrow("SELECT * FROM dlq_records WHERE id=$1 FOR UPDATE", id)
        if not row:
            raise HTTPException(404, "DLQ record not found")
        if row["replayed_at"]:
            raise HTTPException(409, "Replay already queued")
        payload = json.loads(row["payload"])
        if body and body.payload is not None:
            payload = body.payload
        try:
            reject_unsafe(payload)
            encoded = dumps(payload)
        except (ValueError, OverflowError, RecursionError):
            raise HTTPException(422, "Unsupported JSON value")
        if len(encoded.encode()) > MAX_BYTES:
            raise HTTPException(413, "Provide a corrected payload up to 64 KiB")
        await conn.execute(
            """
            INSERT INTO outbox(topic,message_key,payload) VALUES($1,$2,$3)
        """,
            RAW,
            identifier(payload, "event_id") or f"replay-{id}",
            encoded,
        )
        await conn.execute(
            """
            UPDATE dlq_records SET replayed_at=now(),replay_payload=$2 WHERE id=$1
        """,
            id,
            encoded,
        )
    engine.notify.set()
    return {"id": id, "status": "queued"}


@app.post("/api/chaos", status_code=202)
async def inject(fault: Fault):
    if not engine.ready():
        raise HTTPException(503, "Pipeline unavailable")
    command = {"id": uuid4().hex, **fault.model_dump()}
    result = await engine.cache.eval(
        """
        if redis.call('LLEN',KEYS[1]) >= 8 then return 0 end
        return redis.call('RPUSH',KEYS[1],ARGV[1])
    """,
        1,
        CHAOS,
        dumps(command),
    )
    if not result:
        raise HTTPException(429, "Chaos queue full")
    return {**command, "status": "queued"}


@app.websocket("/ws/telemetry")
async def telemetry(ws: WebSocket):
    if ws.headers.get("origin") and ws.headers["origin"] not in ORIGINS:
        await ws.close(code=1008)
        return
    await ws.accept()
    try:
        while True:
            await asyncio.wait_for(ws.send_json({**engine.snapshot, "ready": engine.ready()}), 4)
            try:
                frame = await asyncio.wait_for(ws.receive(), 1)
                if frame["type"] == "websocket.disconnect":
                    break
                await ws.close(code=1008)
                break
            except TimeoutError:
                pass
    except (WebSocketDisconnect, TimeoutError, OSError):
        return


@app.get("/api/contracts")
async def contract(version: int | None = Query(None, gt=0, lt=2**63)):
    return await engine.contracts.read(version)


@app.post("/api/contracts", status_code=201)
async def create_rule(body: Rule):
    return await engine.contracts.save(body)


@app.patch("/api/contracts")
async def edit_rule(body: Patch):
    return await engine.contracts.save(body)


class Probe(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False, strict=True)
    channel: Literal["upi", "card", "wallet"] = "upi"
    amount: float = Field(default=200001, gt=0, le=100_000_000)


@app.post("/api/contracts/probe", status_code=202)
async def probe(body: Probe):
    if not engine.ready():
        raise HTTPException(503, "Stream unavailable")
    token = uuid4().hex
    event = dict(
        event_id=token,
        entity_id="probe-01",
        timestamp=utc_string(datetime.now(timezone.utc)),
        region="north",
        currency="INR",
        **body.model_dump(),
    )
    producer = AIOKafkaProducer(bootstrap_servers=BROKER, enable_idempotence=True)
    try:
        async with asyncio.timeout(10):
            await producer.start()
            sent = await producer.send_and_wait(
                RAW,
                dumps(event).encode(),
                key=token.encode(),
                headers=[("fault-id", token.encode())],
            )
            return {"id": token, "partition": sent.partition, "offset": sent.offset}
    finally:
        await producer.stop()


@app.post("/api/benchmark/run")
async def benchmark(body: Burst, wait: bool = True):
    result = await engine.bench.start(body.size, wait)
    return JSONResponse(result, status_code=200 if wait else 202)


@app.get("/api/benchmark/runs")
async def runs(limit: int = Query(20, ge=1, le=100)):
    return await engine.bench.history(limit)


@app.get("/api/clusters")
async def groups(limit: int = Query(30, ge=1, le=100)):
    return await obs.clusters(engine.db, limit)


@app.post("/api/clusters/{id}/resolve")
async def resolve(id: int = Path(gt=0, lt=2**63)):
    updated = await engine.db.fetchval(
        """UPDATE incident_clusters SET status='RESOLVED'
        WHERE id=$1 AND status<>'RESOLVED' RETURNING id""",
        id,
    )
    if not updated:
        raise HTTPException(404, "Unknown or already closed cluster")
    return {"id": id, "status": "RESOLVED"}


@app.get("/api/alerts")
async def feed():
    return await obs.alerts(engine.db)
