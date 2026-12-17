#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if command -v docker-compose >/dev/null; then
  compose=(docker-compose)
else
  compose=(docker compose)
fi
"${compose[@]}" exec -T backend python -m unittest -v
"${compose[@]}" exec -T backend python - <<'PY'
import asyncio
import json
import time
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from aiokafka import AIOKafkaConsumer, TopicPartition
from websockets import connect

from config import BROKER, CLEAN, DEAD

ROOT = "http://127.0.0.1:8000"


def api(route, body=None):
    req = Request(ROOT + route, data=None if body is None else json.dumps(body).encode(),
                  headers={"Content-Type": "application/json"})
    with urlopen(req, timeout=6) as response:
        return json.load(response)


async def poll(route, predicate, timeout=75):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            value = await asyncio.to_thread(api, route)
            if predicate(value):
                return value
        except URLError:
            pass
        await asyncio.sleep(0.4)
    raise RuntimeError("Timed out waiting for " + route)


async def exercise(observer):
    async with connect("ws://127.0.0.1:8000/ws/telemetry", open_timeout=6) as ws:
        frame = json.loads(await asyncio.wait_for(ws.recv(), 5))
        assert frame["ready"] and frame["history"] and 0 <= frame["health"] <= 100, frame
    print("PASS websocket telemetry")
    cases = {
        "schema_drift": {"HEALED": 8},
        "corrupted_types": {"HEALED": 6, "DLQ": 2},
        "duplicate_storm": {"SUPPRESSED": 7},
        "anomaly_spike": {"DLQ": 8},
    }
    runs = {}
    for kind, expected in cases.items():
        reply = await asyncio.to_thread(api, "/api/chaos", {"kind": kind, "count": 8})
        rows = await poll("/api/incidents?fault_id=" + reply["id"],
                          lambda records: len(records) >= sum(expected.values()))
        for status, count in expected.items():
            assert sum(r["outcome"] == status for r in rows) == count, (kind, rows)
        runs[kind] = rows
        print("PASS", kind, expected)
    healed = runs["schema_drift"][0]
    assert healed["before_payload"]["txn_amount"] == healed["after_payload"]["amount"]
    assert healed["healing_actions"][0]["op"] == "move"
    assert all(r["reason_codes"] == ["AMOUNT_ZSCORE"] for r in runs["anomaly_spike"])
    assert len({r["event_id"] for r in runs["duplicate_storm"]}) == 1
    broken = next(r for r in runs["corrupted_types"] if r["outcome"] == "DLQ")
    replay_id = broken["id"]
    payload = dict(broken["before_payload"], amount=900.0,
                   timestamp=datetime.now(timezone.utc).isoformat().replace("+00:00","Z"))
    path = f"/api/dlq/{replay_id}/replay"
    reply = await asyncio.to_thread(api, path, {"payload": payload})
    assert reply["status"] == "queued"
    try:
        await asyncio.to_thread(api, path, {"payload": payload})
    except HTTPError as error:
        assert error.code == 409
    else:
        raise AssertionError("A second replay was accepted")
    print("PASS replay and conflict protection")
    wanted = {"healed", "dead", "replayed", "original"}
    original = runs["duplicate_storm"][0]["event_id"]
    first_copies = 0
    deadline = time.monotonic() + 40
    while time.monotonic() < deadline and wanted:
        batches = await observer.getmany(timeout_ms=500, max_records=2048)
        for tp, batch in batches.items():
            for msg in batch:
                value = json.loads(msg.value)
                if tp.topic == DEAD and value["dlq_id"] == replay_id:
                    assert "INVALID_AMOUNT" in value["reason_codes"]
                    wanted.discard("dead")
                if tp.topic == CLEAN:
                    if value["event_id"] == original:
                        first_copies += 1
                        wanted.discard("original")
                    if value == healed["after_payload"]:
                        wanted.discard("healed")
                    if value == payload:
                        wanted.discard("replayed")
    assert not wanted, wanted
    assert first_copies == 1, first_copies
    print("PASS Kafka outputs, suppression and corrected payload")


async def main():
    await poll("/health", lambda v: v["status"] == "ready")
    await poll("/api/metrics", lambda m: m["totals"]["valid"] >= 40 and m["eps"] > 0)
    observer = AIOKafkaConsumer(bootstrap_servers=BROKER, group_id=None, enable_auto_commit=False)
    partitions = [TopicPartition(t, 0) for t in (CLEAN, DEAD)]
    try:
        await observer.start()
        observer.assign(partitions)
        for tp, offset in (await observer.end_offsets(partitions)).items():
            observer.seek(tp, offset)
        await exercise(observer)
    finally:
        await observer.stop()
    print("PASS StreamGuard smoke test")


asyncio.run(main())
PY
