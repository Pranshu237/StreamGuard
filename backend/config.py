import os
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field


class Settings(BaseModel):
    model_config = ConfigDict(frozen=True)
    dedup_seconds: int = Field(ge=1, le=86400)
    window_size: int = Field(ge=30, le=10000)
    z_threshold: float = Field(ge=2, le=20)
    max_skew_seconds: int = Field(ge=1, le=86400)


settings = Settings(
    dedup_seconds=os.getenv("DEDUP_SECONDS", "300"),
    window_size=os.getenv("WINDOW_SIZE", "500"),
    z_threshold=os.getenv("Z_THRESHOLD", "4.5"),
    max_skew_seconds=os.getenv("MAX_SKEW_SECONDS", "300"),
)


def database_password():
    override = os.getenv("POSTGRES_PASSWORD")
    if override:
        return override
    path = os.getenv("POSTGRES_PASSWORD_FILE")
    if path:
        secret = Path(path).read_text(encoding="utf-8").rstrip("\r\n")
        if not secret:
            raise ValueError("Empty PostgreSQL password file")
        return secret
    return None


PG = dict(
    host="postgres",
    user="streamguard",
    database="streamguard",
    password=database_password(),
)
REDIS = "redis://redis:6379/0"
BROKER = "kafka:9092"
RAW, CLEAN, DEAD = "raw-events", "clean-events", "dlq-events"
GROUP = "streamguard-v1"
BATCH = 256
BASELINE = "sg:baseline"
CHAOS, ACTIVE = "sg:chaos", "sg:active"

PARTITIONS = 4
CONTRACT_CHANNEL = "contract_updated"
WEBHOOK = os.getenv("ALERT_WEBHOOK_URL", "").strip()
