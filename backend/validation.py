import base64
import json
import math
import re
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from config import settings
from contracts import DEFAULT

ID = re.compile(r"^[A-Za-z0-9_-]{1,80}$")
Identifier = Annotated[str, Field(pattern=ID.pattern)]
MAX_BYTES = 65536


class Event(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")
    event_id: Identifier
    entity_id: Identifier
    timestamp: str
    amount: float = Field(gt=0, le=1e12, allow_inf_nan=False)
    currency: Identifier
    region: Identifier
    channel: Identifier


@dataclass(slots=True)
class Decision:
    outcome: str
    before: object
    after: dict | None
    reasons: list[str] = field(default_factory=list)
    actions: list[dict] = field(default_factory=list)
    field_name: str = "record"
    repair_ns: int = 0


class Window:
    """Bounded population statistics for accepted INR transactions."""

    def __init__(self, samples=()):
        self.values = deque(maxlen=settings.window_size)
        self.total = self.squares = 0.0
        for amount in samples:
            self.add(amount)

    def add(self, amount):
        if len(self.values) == self.values.maxlen:
            old = self.values.popleft()
            self.total -= old
            self.squares -= old * old
        self.values.append(amount)
        self.total += amount
        self.squares += amount * amount

    def score(self, amount):
        n = len(self.values)
        if n < 30:
            return None
        mean = self.total / n
        sigma = math.sqrt(max(0, self.squares / n - mean * mean))
        return (amount - mean) / max(0.01, sigma)


def identifier(payload, field_name):
    value = payload.get(field_name) if isinstance(payload, dict) else None
    return value if isinstance(value, str) and ID.fullmatch(value) else None


def dumps(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def reject_unsafe(value, depth=0):
    if depth > 16:
        raise ValueError("JSON nesting limit")
    if isinstance(value, str):
        if "\x00" in value:
            raise ValueError("NUL")
        value.encode("utf-8")
    elif isinstance(value, float) and not math.isfinite(value):
        raise ValueError("Nonfinite")
    elif isinstance(value, int) and value.bit_length() > 512:
        raise ValueError("Integer too large")
    elif isinstance(value, dict):
        for key, child in value.items():
            reject_unsafe(key, depth + 1)
            reject_unsafe(child, depth + 1)
    elif isinstance(value, list):
        for child in value:
            reject_unsafe(child, depth + 1)


def unique_keys(pairs):
    obj = dict(pairs)
    if len(pairs) != len(obj):
        raise ValueError("Repeated field")
    return obj


def decode(raw):
    if raw is None:
        return None, "EMPTY_RECORD"
    if len(raw) > MAX_BYTES:
        return {"raw_base64": base64.b64encode(raw).decode()}, "OVERSIZE"
    try:
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_keys)
        reject_unsafe(value)
        return value, None
    except (ValueError, OverflowError, RecursionError):
        return {"raw_base64": base64.b64encode(raw).decode()}, "INVALID_JSON"


def parse_time(value):
    if type(value) in (int, float):
        seconds = value / 1000 if abs(value) >= 1e11 else value
        dt = datetime.fromtimestamp(seconds, tz=timezone.utc)
    elif isinstance(value, str) and len(value) <= 64:
        dt = datetime.fromisoformat(value)
        if dt.tzinfo is None:
            raise ValueError("Timezone required")
    else:
        raise ValueError("Unrecognized timestamp")
    return dt.astimezone(timezone.utc)


def utc_string(dt):
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def validate(
    payload,
    now,
    window,
    cached_region=None,
    duplicate=False,
    error=None,
    contract=DEFAULT,
    cohorts=None,
):
    repair_ns = 0

    def bad(code, field_name="record", *others):
        return Decision("DLQ", payload, None, [code, *others], [], field_name, repair_ns)

    if error:
        return bad(error)
    if not isinstance(payload, dict):
        return bad("NOT_OBJECT")
    if not identifier(payload, "event_id"):
        return bad("INVALID_EVENT_ID" if "event_id" in payload else "MISSING_EVENT_ID", "event_id")
    if duplicate:
        return Decision(
            "SUPPRESSED",
            payload,
            None,
            ["DUPLICATE_ID"],
            [{"op": "remove", "path": "", "old": payload}],
            "event_id",
        )
    obj = payload.copy()
    actions, reasons = [], []

    def applies(r):
        return (
            not r.parameters.channel
            or r.parameters.channel.lower() == str(obj.get("channel", "")).lower()
        )

    def change(key, value, reason):
        action = {"path": "/" + key, "value": value, "op": "add"}
        if key in obj:
            action.update(op="replace", old=obj[key])
        obj[key] = value
        actions.append(action)
        reasons.append(reason)

    began = time.perf_counter_ns()
    for strategy in ("rename_field", "coerce_numeric", "cache_impute", "clamp_range"):
        for rule in contract.rules:
            if rule.repair_strategy != strategy or not applies(rule):
                continue
            key, p = rule.field_name, rule.parameters
            value = obj.get(key)
            if strategy == "rename_field" and key not in obj and p.source in obj:
                obj[key] = obj.pop(p.source)
                actions.append({"op": "move", "from": "/" + p.source, "path": "/" + key})
                reasons.append("SCHEMA_ALIAS")
            elif strategy == "coerce_numeric" and isinstance(value, str):
                raw = value.strip()
                if not re.fullmatch(r"[0-9]{1,9}(?:\.[0-9]{1,2})?", raw):
                    return bad("INVALID_AMOUNT", key)
                change(key, float(raw), "NUMERIC_STRING")
            elif strategy == "cache_impute" and value is None and cached_region:
                change(key, cached_region, "CACHED_REGION")
            elif strategy == "clamp_range" and type(value) in (int, float):
                adjusted = value
                if p.minimum is not None:
                    adjusted = max(adjusted, p.minimum)
                if p.maximum is not None:
                    adjusted = min(adjusted, p.maximum)
                if adjusted != value:
                    change(key, adjusted, "CLAMP_RANGE")
    if "timestamp" not in obj:
        return bad("MISSING_TIMESTAMP", "timestamp")
    try:
        timestamp = parse_time(obj["timestamp"])
    except (ValueError, OverflowError, OSError):
        return bad("INVALID_TIMESTAMP", "timestamp")
    canonical = utc_string(timestamp)
    if obj["timestamp"] != canonical:
        change("timestamp", canonical, "TIMESTAMP_FORMAT")
    repair_ns = time.perf_counter_ns() - began

    try:
        event = Event.model_validate(obj)
    except ValidationError as exc:
        failures = []
        for issue in exc.errors(include_input=False, include_url=False):
            key = str(issue["loc"][0])
            if issue["type"] == "extra_forbidden":
                failures.append(("UNKNOWN_FIELD", key[:80]))
            else:
                failures.append(
                    (("MISSING_" if issue["type"] == "missing" else "INVALID_") + key.upper(), key)
                )
        code, key = failures[0]
        return bad(code, key, *[c for c, _ in failures[1:]])

    for rule in contract.rules:
        if not applies(rule):
            continue
        key, p = rule.field_name, rule.parameters
        value = obj[key]
        if rule.rule_type == "range":
            ok = (p.minimum is None or value >= p.minimum) and (
                p.maximum is None or value <= p.maximum
            )
        elif rule.rule_type == "enum":
            ok = value in p.values
        elif rule.rule_type == "regex":
            ok = contract.patterns[rule.id].fullmatch(str(value)) is not None
        else:
            ok = abs((now - timestamp).total_seconds()) <= p.seconds
        if not ok:
            code = {
                "timestamp_skew": "TIMESTAMP_SKEW",
                "amount_bounds": "INVALID_AMOUNT",
                "channel": "INVALID_CHANNEL",
                "currency": "INVALID_CURRENCY",
                "region_cache": "INVALID_REGION",
            }.get(rule.id, "RULE_" + rule.id)
            return bad(code, key)
    selected = (cohorts or {}).get((event.channel, event.region))
    score = (
        selected.score(event.amount)
        if selected and len(selected.values) >= 30
        else window.score(event.amount)
    )
    if score is not None and abs(score) > settings.z_threshold:
        return bad("AMOUNT_ZSCORE", "amount")
    return Decision(
        "HEALED" if actions else "VALID",
        payload,
        obj,
        reasons,
        actions,
        actions[0]["path"][1:] if actions else "record",
        repair_ns,
    )
