import asyncio
import json
import logging
import time
from dataclasses import dataclass
from typing import Literal
from uuid import uuid4

import re2
from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field, model_validator
from redis.exceptions import RedisError

from config import CONTRACT_CHANNEL, settings

FieldName = Literal["event_id", "entity_id", "timestamp", "amount", "currency", "region", "channel"]
Action = Literal["coerce_numeric", "cache_impute", "clamp_range", "rename_field"]
TOKEN = r"^[a-zA-Z0-9_-]{1,64}$"


class Closed(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False)


class Params(Closed):
    minimum: float | None = Field(default=None, ge=0, le=1e12)
    maximum: float | None = Field(default=None, gt=0, le=1e12)
    pattern: str | None = Field(default=None, min_length=1, max_length=256)
    values: list[str] | None = Field(default=None, min_length=1, max_length=64)
    seconds: int | None = Field(default=None, ge=0, le=31536000)
    source: str | None = Field(default=None, pattern=TOKEN)
    channel: str | None = Field(default=None, pattern=TOKEN)


def regex(pattern):
    opts = re2.Options()
    opts.log_errors = False
    opts.max_mem = 1024 * 1024
    try:
        return re2.compile(pattern, options=opts)
    except re2.error as exc:
        raise ValueError("Invalid or unsupported RE2 expression") from exc


class Rule(Closed):
    field_name: FieldName
    rule_type: Literal["regex", "range", "enum", "max_skew"]
    parameters: Params
    severity: Literal["AUTO_HEAL", "QUARANTINE"]
    repair_strategy: Action | None = None
    enabled: bool = True

    @model_validator(mode="after")
    def consistent(self):
        p, field, kind, repair = (
            self.parameters,
            self.field_name,
            self.rule_type,
            self.repair_strategy,
        )
        if (self.severity == "AUTO_HEAL") != bool(repair):
            raise ValueError("AUTO_HEAL requires one strategy, QUARANTINE requires none")
        if "\x00" in (p.pattern or "") or any(
            not v or len(v) > 80 or "\x00" in v for v in p.values or []
        ):
            raise ValueError("Invalid pattern or enum value")
        used = set(p.model_dump(exclude_none=True)) - {"channel"}
        if repair == "rename_field":
            if not p.source or p.source in FieldName.__args__ or field == "event_id":
                raise ValueError("Alias requires a noncanonical source and a non-routing target")
            used.discard("source")
        if kind == "range":
            if field != "amount" or not used or used - {"minimum", "maximum"}:
                raise ValueError("Amount range requires minimum or maximum")
            if p.minimum is not None and p.maximum is not None and p.minimum > p.maximum:
                raise ValueError("Inverted range")
            if repair == "clamp_range" and p.minimum == 0:
                raise ValueError("Clamped amounts must be positive")
        elif kind == "max_skew":
            if field != "timestamp" or used != {"seconds"}:
                raise ValueError("Timestamp max_skew requires seconds")
        elif kind == "regex":
            if used != {"pattern"}:
                raise ValueError("Regex requires a pattern")
            regex(p.pattern)
        elif used != {"values"} or field == "amount":
            raise ValueError("Enum requires values and a text field")
        if repair in ("clamp_range", "coerce_numeric") and kind != "range":
            raise ValueError("Numeric repairs require a range")
        if repair == "cache_impute" and field != "region":
            raise ValueError("Only region has a cache")
        return self


class Stored(Rule):
    id: str = Field(pattern=TOKEN)


class Patch(Closed):
    id: str = Field(pattern=TOKEN)
    enabled: bool | None = None
    expected_version: int | None = None
    rule: Rule | None = None

    @model_validator(mode="after")
    def changes(self):
        if self.enabled is None and self.rule is None:
            raise ValueError("Supply enabled or rule")
        return self


def defaults():
    def make(name, field, kind, repair=None, **parameters):
        return Stored(
            id=name,
            field_name=field,
            rule_type=kind,
            parameters=parameters,
            severity="AUTO_HEAL" if repair else "QUARANTINE",
            repair_strategy=repair,
        )

    return [
        make("alias_amount", "amount", "range", "rename_field", source="txn_amount", minimum=0),
        make("numeric_amount", "amount", "range", "coerce_numeric", minimum=0),
        make("amount_bounds", "amount", "range", minimum=0, maximum=100_000_000),
        make(
            "region_cache",
            "region",
            "enum",
            "cache_impute",
            values=["north", "south", "east", "west"],
        ),
        make("currency", "currency", "enum", values=["INR"]),
        make("channel", "channel", "enum", values=["upi", "card", "wallet"]),
        make("timestamp_skew", "timestamp", "max_skew", seconds=settings.max_skew_seconds),
        make("entity_format", "entity_id", "regex", pattern=r"^[A-Za-z0-9_-]{1,80}$"),
    ]


@dataclass(frozen=True)
class Snapshot:
    version: int
    rules: tuple
    patterns: dict

    @classmethod
    def build(cls, version, rules):
        active = tuple(r for r in rules if r.enabled)
        return cls(
            version,
            active,
            {r.id: regex(r.parameters.pattern) for r in active if r.rule_type == "regex"},
        )


DEFAULT = Snapshot.build(1, defaults())


class Contracts:
    def __init__(self, engine):
        self.engine = engine
        self.snapshot = DEFAULT
        self.lock = asyncio.Lock()
        self.reload_ms = 0

    async def setup(self):
        await self.engine.db.execute(
            "INSERT INTO data_contracts(version,rules) VALUES(1,$1) ON CONFLICT DO NOTHING",
            json.dumps([r.model_dump(exclude_none=True) for r in defaults()]),
        )
        await self.refresh()

    async def read(self, version=None, conn=None):
        db = conn or self.engine.db
        row = await db.fetchrow(
            """SELECT * FROM data_contracts WHERE $1::bigint IS NULL
            OR version=$1 ORDER BY version DESC LIMIT 1""",
            version,
        )
        if not row:
            raise HTTPException(404, "Unknown contract version")
        return dict(
            version=row["version"],
            rules=json.loads(row["rules"]),
            created_at=row["created_at"].isoformat(),
            active_version=self.snapshot.version,
            reload_ms=self.reload_ms,
        )

    async def refresh(self):
        row = await self.read()
        if row["version"] >= self.snapshot.version:
            self.snapshot = Snapshot.build(row["version"], [Stored(**r) for r in row["rules"]])

    async def save(self, change):
        async with self.lock:
            start = time.perf_counter()
            async with self.engine.db.acquire() as conn, conn.transaction():
                await conn.execute("SELECT pg_advisory_xact_lock(721403)")
                current = await self.read(conn=conn)
                rules = [Stored(**rule) for rule in current["rules"]]
                if isinstance(change, Patch):
                    if (
                        change.expected_version is not None
                        and change.expected_version != current["version"]
                    ):
                        raise HTTPException(409, "Version changed. Refresh and retry.")
                    for i, rule in enumerate(rules):
                        if rule.id == change.id:
                            data = (change.rule or rule).model_dump()
                            data["id"] = rule.id
                            if change.enabled is not None:
                                data["enabled"] = change.enabled
                            rules[i] = Stored(**data)
                            break
                    else:
                        raise HTTPException(404, "Unknown rule")
                else:
                    if len(rules) >= 128:
                        raise HTTPException(
                            409, "Contract limit reached. Replace an existing rule."
                        )
                    rules.append(Stored(id=uuid4().hex, **change.model_dump()))
                version = current["version"] + 1
                compiled = Snapshot.build(version, rules)
                body = [r.model_dump(exclude_none=True) for r in rules]
                await conn.execute(
                    "INSERT INTO data_contracts(version,rules) VALUES($1,$2)",
                    version,
                    json.dumps(body),
                )
            self.snapshot = compiled
            self.reload_ms = round((time.perf_counter() - start) * 1000, 3)
            try:
                await self.engine.cache.publish(
                    CONTRACT_CHANNEL, json.dumps({"event": CONTRACT_CHANNEL, "version": version})
                )
            except RedisError:
                logging.getLogger("streamguard.contracts").exception(
                    "Contract committed; retry through reconciliation"
                )
            return await self.read(version)

    async def listen(self):
        async with self.engine.cache.pubsub() as pub:
            await pub.subscribe(CONTRACT_CHANNEL)
            await self.refresh()
            next_check = time.monotonic() + 3
            while True:
                message = await pub.get_message(ignore_subscribe_messages=True, timeout=1)
                if message or time.monotonic() >= next_check:
                    await self.refresh()
                    next_check = time.monotonic() + 3
