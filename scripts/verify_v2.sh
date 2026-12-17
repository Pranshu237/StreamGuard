#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if command -v docker-compose >/dev/null; then
  compose=(docker-compose)
else
  compose=(docker compose)
fi
bash scripts/verify_pipeline.sh
"${compose[@]}" exec -T backend python - <<'PY'
import asyncio
import json
import time
from urllib.request import Request, urlopen
from urllib.error import HTTPError

from redis.asyncio import Redis
from websockets import connect

from config import CONTRACT_CHANNEL, REDIS

def call(path, body=None, method=None):
    request = Request("http://127.0.0.1:8000/api/"+path,
                      data=None if body is None else json.dumps(body).encode(),
                      headers={"Content-Type":"application/json"},method=method)
    with urlopen(request,timeout=170) as response:
        return json.load(response)


async def api(*args):
    return await asyncio.to_thread(call,*args)


async def poll(path, test, timeout=45):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        value=await api(path)
        if test(value):
            return value
        await asyncio.sleep(.25)
    raise RuntimeError("Timeout: "+path)


async def main():
    async with connect("ws://127.0.0.1:8000/ws/telemetry") as ws:
        frame=json.loads(await asyncio.wait_for(ws.recv(),5))
        assert {"contract_version","partitions","topology","impact","alerts","benchmark","clusters"} <= frame.keys()
        assert {p["id"] for p in frame["partitions"]}==set(range(4))
    redis=Redis.from_url(REDIS,decode_responses=True)
    try:
        assert await redis.zcard("baseline:upi:north")>0
        async with redis.pubsub() as sub:
            await sub.subscribe(CONTRACT_CHANNEL)
            await sub.get_message(timeout=2)
            original=await api("contracts")
            rule={"field_name":"amount","rule_type":"range","parameters":{"maximum":200000,"channel":"upi"},
                  "severity":"QUARANTINE"}
            result=await api("contracts",rule)
            rid=result["rules"][-1]["id"]
            try:
                update=await sub.get_message(timeout=2)
                assert json.loads(update["data"])["version"]==result["version"]
                assert result["version"]==original["version"]+1
                assert result["active_version"]==result["version"]
                former=await api("contracts?version="+str(original["version"]))
                assert former["rules"]==original["rules"]
                sample=await api("contracts/probe",{"amount":200001,"channel":"upi"})
                rows=await poll("incidents?fault_id="+sample["id"],bool)
                assert rows[0]["reason_codes"]==["RULE_"+rid]
                assert rows[0]["contract_version"]==result["version"]
                print("PASS version, publication, probe, activation ms",result["reload_ms"])
                assert result["reload_ms"]<100
                try:
                    await api("contracts",{"id":rid,"expected_version":original["version"],"enabled":False},"PATCH")
                except HTTPError as exc:
                    assert exc.code==409
                else:
                    raise AssertionError("Stale contract update accepted")
            finally:
                disabled=await api("contracts",{"id":rid,"enabled":False},"PATCH")
                assert not next(r for r in disabled["rules"] if r["id"]==rid)["enabled"]
    finally:
        await redis.aclose()
    sample=await api("contracts/probe",{"amount":200001})
    rows=await poll("incidents?fault_id="+sample["id"],bool)
    assert rows[0]["reason_codes"]==["AMOUNT_ZSCORE"]
    before=await api("metrics")
    job=await api("chaos",{"kind":"duplicate_storm","count":50})
    await poll("incidents?limit=100&fault_id="+job["id"],lambda rows:len(rows)==49)
    clusters=await poll("clusters?limit=100",lambda rows:any(
        r["failure_code"]=="DUPLICATE_ID" and r["occurrence_count"]>=49 for r in rows))
    item=next(r for r in clusters if r["failure_code"]=="DUPLICATE_ID" and r["occurrence_count"]>=49)
    assert item["affected_entities"] and item["status"]=="AUTO_MITIGATED"
    alerts=await poll("alerts",lambda rows:any(x["payload"]["type"]=="CLUSTER_THRESHOLD" for x in rows))
    assert len(alerts)<=50
    print("PASS clustering, alerts, cohort state, toggle")
    run=await api("benchmark/run",{"size":10000})
    assert run["status"]=="COMPLETED",run
    card=run["scorecard"]
    assert card["events"]==10000 and card["injected_faults"]==1500
    assert card["repairable"]==1000 and card["unrecoverable"]==500
    assert 0<card["p50_ms"]<=card["p95_ms"]<=card["p99_ms"]
    assert len(card["partition_peaks"])==4 and card["peak_eps"]>0
    assert card["drain_ms"]>=0 and 0<=card["recovery_pct"]<=100
    assert (await api("benchmark/runs"))[0]["scorecard"]==card
    await poll("metrics",lambda m:m["impact"]["recovered_inr"]>before["impact"]["recovered_inr"])
    print("PASS v2 scorecard",json.dumps(card,indent=2))

asyncio.run(main())
PY
