import asyncio
import json
import logging
import re
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal
from urllib.parse import urlsplit

import aiohttp

from config import WEBHOOK
from validation import dumps, identifier, utc_string

log = logging.getLogger("streamguard.observability")


def amount(payload):
    if not isinstance(payload, dict) or payload.get("currency") != "INR":
        return None
    val = payload.get("amount", payload.get("txn_amount"))
    if type(val) not in (float, int, str):
        return None
    if isinstance(val, str) and not re.fullmatch(r"[0-9]{1,12}(?:\.[0-9]+)?", val.strip()):
        return None
    number = Decimal(str(val))
    return number if number.is_finite() and 0 < number <= Decimal("1e12") else None


def causes(decision):
    if decision.outcome == "HEALED":
        return {
            (code, action["path"].lstrip("/"))
            for code, action in zip(decision.reasons, decision.actions)
        }
    return {
        (
            code,
            code.split("_", 1)[1].lower()
            if i and code.startswith(("MISSING_", "INVALID_"))
            else decision.field_name,
        )
        for i, code in enumerate(decision.reasons)
    }


async def alert(conn, kind, details):
    body = {
        "type": kind,
        "at": utc_string(datetime.now(timezone.utc)),
        "source": "streamguard",
        **details,
    }
    await conn.execute("SELECT pg_advisory_xact_lock(721405)")
    await conn.execute(
        "INSERT INTO alert_events(payload,delivery) VALUES($1,$2)",
        dumps(body),
        "PENDING" if WEBHOOK else "LOCAL",
    )
    await conn.execute("""DELETE FROM alert_events WHERE id IN
                        (SELECT id FROM alert_events ORDER BY id DESC OFFSET 50)""")


async def alerts(db):
    rows = await db.fetch("SELECT * FROM alert_events ORDER BY id DESC LIMIT 50")
    return [
        dict(
            id=r["id"],
            payload=json.loads(r["payload"]),
            delivery=r["delivery"],
            attempts=r["attempts"],
        )
        for r in rows
    ]


async def deliver(db):
    target = urlsplit(WEBHOOK)
    if target.scheme not in ("http", "https") or not target.hostname or target.username:
        raise ValueError("Invalid webhook endpoint")
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=4)) as session:
        while True:
            row = await db.fetchrow("""SELECT * FROM alert_events WHERE delivery='PENDING'
                AND retry_at<=clock_timestamp() ORDER BY id LIMIT 1""")
            if not row:
                await asyncio.sleep(0.5)
                continue
            try:
                async with session.post(
                    WEBHOOK,
                    json=json.loads(row["payload"]),
                    allow_redirects=False,
                    headers={"X-StreamGuard-Alert": str(row["id"])},
                ) as response:
                    ok = 200 <= response.status < 300
            except (aiohttp.ClientError, TimeoutError, ValueError):
                ok = False
            state = "SENT" if ok else ("FAILED" if row["attempts"] >= 2 else "PENDING")
            await db.execute(
                """UPDATE alert_events SET delivery=$2,attempts=attempts+1,
                 retry_at=clock_timestamp()+interval '2 seconds'*(attempts+1) WHERE id=$1""",
                row["id"],
                state,
            )


async def record_clusters(conn, rows):
    # A single ordered lock sequence avoids deadlocks between partition transactions.
    groups = defaultdict(list)
    for incident_id, decision in rows:
        src = decision.after or decision.before
        channel = identifier(src, "channel") or "unknown"
        region = identifier(src, "region") or "unknown"
        entity = identifier(src, "entity_id")
        for code, field in causes(decision):
            groups[code, field, channel, region].append(
                (incident_id, entity, decision.outcome == "DLQ")
            )
    if not groups:
        return
    pending = []
    for key, members in sorted(groups.items()):
        await conn.execute(
            """UPDATE incident_clusters SET status='RESOLVED'
            WHERE failure_code=$1 AND field_name=$2 AND channel=$3 AND region=$4
            AND status<>'RESOLVED' AND last_seen<=clock_timestamp()-interval '5 minutes'""",
            *key,
        )
        cluster = await conn.fetchval(
            """INSERT INTO incident_clusters(failure_code,field_name,channel,region)
            VALUES($1,$2,$3,$4) ON CONFLICT(failure_code,field_name,channel,region)
            WHERE status<>'RESOLVED' DO UPDATE SET last_seen=clock_timestamp() RETURNING id""",
            *key,
        )
        await conn.execute(
            """INSERT INTO cluster_members(cluster_id,incident_id,entity,quarantine,observed_at)
            SELECT $1,x.id,x.entity,x.q,statement_timestamp() FROM
            unnest($2::bigint[],$3::text[],$4::boolean[]) AS x(id,entity,q)
            ON CONFLICT DO NOTHING""",
            cluster,
            *[list(col) for col in zip(*members)],
        )
        result = await conn.fetchrow(
            """WITH stats AS (
            SELECT count(*) AS n,min(observed_at) AS first,max(observed_at) AS last,
              coalesce(array_agg(DISTINCT entity) FILTER(WHERE entity IS NOT NULL),'{}') AS names,
              bool_or(quarantine) AS bad FROM cluster_members
            WHERE cluster_id=$1 AND observed_at>statement_timestamp()-interval '5 minutes')
            UPDATE incident_clusters SET occurrence_count=stats.n, first_seen=stats.first,
              last_seen=stats.last,affected_entities=stats.names,
              status=CASE WHEN stats.bad THEN 'OPEN' ELSE 'AUTO_MITIGATED' END
              FROM stats WHERE id=$1 RETURNING occurrence_count,notified,status""",
            cluster,
        )
        if result["occurrence_count"] > 25 and not result["notified"]:
            await conn.execute("UPDATE incident_clusters SET notified=true WHERE id=$1", cluster)
            pending.append(
                dict(
                    cluster_id=cluster,
                    occurrence_count=result["occurrence_count"],
                    failure_code=key[0],
                    field_name=key[1],
                    channel=key[2],
                    region=key[3],
                    status=result["status"],
                    threshold=25,
                )
            )
    for details in pending:
        await alert(conn, "CLUSTER_THRESHOLD", details)


async def clusters(db, limit=30):
    rows = await db.fetch(
        """WITH recent AS (
        SELECT * FROM incident_clusters ORDER BY last_seen DESC LIMIT $1)
        SELECT c.id,c.failure_code,c.field_name,c.channel,c.region,
            CASE WHEN c.status='RESOLVED' OR a.n=0 THEN 'RESOLVED'
                 WHEN a.bad THEN 'OPEN' ELSE 'AUTO_MITIGATED' END AS status,
            CASE WHEN c.status='RESOLVED' OR a.n=0 THEN c.occurrence_count ELSE a.n END AS occurrence_count,
            CASE WHEN c.status='RESOLVED' OR a.n=0 THEN c.affected_entities ELSE a.entities END AS affected_entities,
            CASE WHEN c.status='RESOLVED' OR a.n=0 THEN c.first_seen ELSE a.first END AS first_seen,c.last_seen
        FROM recent c CROSS JOIN LATERAL (
           SELECT count(*) AS n,min(observed_at) AS first,bool_or(quarantine) AS bad,
               coalesce(array_agg(DISTINCT entity) FILTER (WHERE entity IS NOT NULL),'{}') AS entities
           FROM cluster_members WHERE cluster_id=c.id AND observed_at>now()-interval '5 minutes'
        ) a ORDER BY c.last_seen DESC""",
        limit,
    )
    return [
        {
            **dict(r),
            "first_seen": utc_string(r["first_seen"]),
            "last_seen": utc_string(r["last_seen"]),
        }
        for r in rows
    ]


async def availability(db, healthy, health, total):
    async with db.acquire() as conn, conn.transaction():
        state = await conn.fetchrow(
            "SELECT *,clock_timestamp() AS stamp FROM platform_state FOR UPDATE"
        )
        now = state["stamp"]
        gap = max(0, (now - (state["last_sample"] or state["started_at"])).total_seconds())
        available = state["available_seconds"] + (min(1.5, gap) if healthy else 0)
        low = health < 95 if total else state["low_health"]
        await conn.execute(
            """UPDATE platform_state SET low_health=$1,last_sample=$2,available_seconds=$3""",
            low,
            now,
            available,
        )
        if low and not state["low_health"]:
            await alert(
                conn,
                "HEALTH_BELOW_THRESHOLD",
                dict(health=health, threshold=95, window_seconds=60, events=total),
            )
    return round(
        min(100, 100 * available / max(0.001, (now - state["started_at"]).total_seconds())), 3
    )


class Timings:
    def __init__(self):
        self.values = defaultdict(lambda: [0.0, 0])

    def observe(self, name, duration_ms, n):
        row = self.values[name]
        row[0] += max(0, duration_ms)
        row[1] += n

    def read(self):
        output = {k: round(total / max(1, count), 5) for k, (total, count) in self.values.items()}
        self.values.clear()
        return output


async def expire_clusters(db):
    # Lock only clusters requiring expiry. Busy keys are revisited on the next tick.
    await db.execute("""WITH due AS MATERIALIZED (
        SELECT id FROM incident_clusters WHERE status<>'RESOLVED'
          AND first_seen<=statement_timestamp()-interval '5 minutes'
        ORDER BY id LIMIT 250 FOR UPDATE SKIP LOCKED
    ), reduced AS (
        SELECT d.id,count(m.incident_id) AS n,min(m.observed_at) AS oldest,
            coalesce(array_agg(DISTINCT m.entity) FILTER(WHERE m.entity IS NOT NULL),'{}') AS names,
            bool_or(m.quarantine) AS bad
        FROM due d LEFT JOIN cluster_members m ON d.id=m.cluster_id AND
             m.observed_at>statement_timestamp()-interval '5 minutes' GROUP BY d.id
    )
    UPDATE incident_clusters c SET
        status=CASE WHEN s.n=0 THEN 'RESOLVED' WHEN s.bad THEN 'OPEN' ELSE 'AUTO_MITIGATED' END,
        first_seen=coalesce(s.oldest,c.first_seen),
        occurrence_count=CASE WHEN s.n=0 THEN c.occurrence_count ELSE s.n END,
        affected_entities=CASE WHEN s.n=0 THEN c.affected_entities ELSE s.names END
    FROM reduced s WHERE s.id=c.id""")
