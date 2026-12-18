from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Mapping


@dataclass(frozen=True)
class Settings:
    account: str
    account_key: str = field(repr=False)
    container: str
    bootstrap_servers: str
    topic_trades: str
    topic_ticker: str
    trigger: str
    bronze_retention_days: int
    silver_retention_days: int

    def path(self, layer: str, *parts: str) -> str:
        suffix = "/".join((layer, *parts))
        return f"abfss://{self.container}@{self.account}.dfs.core.windows.net/{suffix}"


def _required(env: Mapping[str, str], name: str) -> str:
    value = env.get(name, "").strip()
    if not value:
        raise ValueError(f"Required environment variable {name} is missing or empty")
    return value


def adls_writes_enabled(env: Mapping[str, str] | None = None) -> bool:
    values = os.environ if env is None else env
    value = values.get("ADLS_WRITES_ENABLED", "false").strip().lower()
    if value not in {"true", "false"}:
        raise ValueError("ADLS_WRITES_ENABLED must be 'true' or 'false'")
    return value == "true"


def _positive_int(env: Mapping[str, str], name: str, default: int) -> int:
    raw_value = env.get(name, str(default)).strip()
    try:
        value = int(raw_value)
    except ValueError as exc:
        raise ValueError(f"{name} must be a positive integer") from exc
    if value <= 0:
        raise ValueError(f"{name} must be a positive integer")
    return value


def load_settings(env: Mapping[str, str] | None = None) -> Settings:
    values = os.environ if env is None else env
    return Settings(
        account=_required(values, "ADLS_ACCOUNT_NAME"),
        account_key=_required(values, "ADLS_ACCOUNT_KEY"),
        container=_required(values, "ADLS_CONTAINER"),
        bootstrap_servers=values.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092").strip(),
        topic_trades=_required(values, "TOPIC_TRADES"),
        topic_ticker=_required(values, "TOPIC_TICKER"),
        trigger=values.get("STREAMING_TRIGGER", "60 seconds").strip(),
        bronze_retention_days=_positive_int(values, "BRONZE_RETENTION_DAYS", 30),
        silver_retention_days=_positive_int(values, "SILVER_RETENTION_DAYS", 180),
    )