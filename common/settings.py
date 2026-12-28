"""Single source of runtime configuration, read from environment variables.

Every component (producer, Spark jobs, scripts) loads config through `load_settings()`, so the
pair list and topic names are defined in exactly one place. Defaults target a process running on
the host (Kafka external listener `localhost:29092`, Postgres on `localhost:5442`); Compose
services override them via `.env` or `environment:`.
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path

DEFAULT_PRODUCTS = ("BTC-USD", "ETH-USD", "SOL-USD")

# Coinbase product ids look like BASE-QUOTE, upper case (e.g. BTC-USD, ETH-USDC).
_PRODUCT_ID = re.compile(r"^[A-Z0-9]+-[A-Z0-9]+$")


class SettingsError(ValueError):
    """Raised when an environment variable holds an invalid value."""


@dataclass(frozen=True, slots=True)
class Settings:
    products: tuple[str, ...]
    # Kafka
    kafka_bootstrap_servers: str
    topic_trades: str
    topic_dlq: str
    topic_alerts: str
    topic_sales: str
    topic_sales_dlq: str
    topic_price_alerts: str
    topic_feed_gaps: str
    # Source
    coinbase_ws_url: str
    # S3 / SeaweedFS
    s3_endpoint: str
    s3_access_key: str
    s3_secret_key: str
    s3_region: str
    lake_bucket: str
    # TimescaleDB
    postgres_host: str
    postgres_port: int
    postgres_db: str
    postgres_user: str
    postgres_password: str
    grafana_db_password: str
    # UIs / APIs (used by checks and scripts on the host)
    grafana_url: str
    grafana_admin_user: str
    grafana_admin_password: str
    prometheus_url: str
    spark_candles_ui_url: str
    # Producer
    producer_metrics_port: int
    dedupe_cache_size: int
    dedupe_warmup_records: int
    ws_stale_after_s: float
    backoff_base_s: float
    backoff_max_s: float
    # Spark
    spark_trigger_seconds: float
    bronze_trigger_seconds: float
    spark_max_offsets_per_trigger: int
    # Alerts (ADR-004)
    alert_price_move_pct: float
    alert_volume_k: float
    alert_min_history: int
    alert_lookback_minutes: int
    # Sale price check (synthetic sales, ADR-007 and ADR-008)
    sale_loss_limit_bps: Decimal
    sale_min_trades: int
    sales_interval_s: float
    sales_bad_rate: float
    sales_seed: int | None
    sales_metrics_port: int
    checker_metrics_port: int

    @property
    def bronze_path(self) -> str:
        return f"s3a://{self.lake_bucket}/bronze/trades"

    def checkpoint_path(self, query_name: str, version: str = "v1") -> str:
        """Versioned checkpoint per query: bump the version on incompatible query changes."""
        return f"s3a://{self.lake_bucket}/_checkpoints/{query_name}/{version}"

    @property
    def postgres_dsn(self) -> str:
        return (
            f"host={self.postgres_host} port={self.postgres_port} dbname={self.postgres_db} "
            f"user={self.postgres_user} password={self.postgres_password}"
        )


def parse_products(raw: str) -> tuple[str, ...]:
    """Parse a comma-separated pair list such as "BTC-USD, ETH-USD".

    Whitespace is ignored; ids must be upper case BASE-QUOTE; duplicates and empty lists are
    rejected (a typo in the pair list should fail at start-up, not give a silently empty dashboard).
    """
    products = tuple(p.strip() for p in raw.split(",") if p.strip())
    if not products:
        raise SettingsError("PRODUCTS is empty: configure at least one pair, e.g. BTC-USD")
    invalid = [p for p in products if not _PRODUCT_ID.fullmatch(p)]
    if invalid:
        raise SettingsError(f"PRODUCTS has invalid product ids: {invalid} (expected e.g. BTC-USD)")
    duplicates = sorted({p for p in products if products.count(p) > 1})
    if duplicates:
        raise SettingsError(f"PRODUCTS has duplicates: {duplicates}")
    return products


def _int(env: Mapping[str, str], name: str, default: int) -> int:
    raw = env.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise SettingsError(f"{name} must be an integer, got {raw!r}") from exc


def read_dotenv(path: Path) -> dict[str, str]:
    """Parse a simple KEY=VALUE .env file (comments and blank lines ignored, no interpolation)."""
    values: dict[str, str] = {}
    if not path.is_file():
        return values
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
            value = value[1:-1]
        values[key.strip()] = value
    return values


def _float(env: Mapping[str, str], name: str, default: float) -> float:
    raw = env.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise SettingsError(f"{name} must be a number, got {raw!r}") from exc


def _decimal(env: Mapping[str, str], name: str, default: str) -> Decimal:
    """Exact decimal setting: limits that are compared with money never pass through float."""
    raw = env.get(name)
    if raw is None or raw.strip() == "":
        return Decimal(default)
    try:
        value = Decimal(raw.strip())
    except InvalidOperation as exc:
        raise SettingsError(f"{name} must be a decimal number, got {raw!r}") from exc
    if not value.is_finite():
        raise SettingsError(f"{name} must be finite, got {raw!r}")
    return value


def _rate(env: Mapping[str, str], name: str, default: float) -> float:
    value = _float(env, name, default)
    if not 0 <= value <= 1:
        raise SettingsError(f"{name} must be between 0 and 1, got {value}")
    return value


def _optional_int(env: Mapping[str, str], name: str) -> int | None:
    return _int(env, name, 0) if env.get(name, "").strip() else None


def load_settings(env: Mapping[str, str] | None = None, dotenv: Path | None = None) -> Settings:
    """Build Settings from `env`.

    With `env=None`, real environment variables win over the repo's `.env` file (if present),
    which wins over the defaults below. The same `.env` feeds Docker Compose, so host scripts and
    containers agree on ports and credentials.
    """
    if env is None:
        # In containers the repo (with the host's .env) may be bind-mounted at /app; the
        # container's own environment is authoritative there, so the file is ignored.
        in_container = os.environ.get("RMP_IN_CONTAINER") == "1"
        file_values = {} if in_container else read_dotenv(dotenv or Path(".env"))
        env = {**file_values, **os.environ}
    return Settings(
        products=parse_products(env.get("PRODUCTS", ",".join(DEFAULT_PRODUCTS))),
        kafka_bootstrap_servers=env.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"),
        topic_trades=env.get("TOPIC_TRADES", "market.trades.v1"),
        topic_dlq=env.get("TOPIC_DLQ", "market.trades.dlq"),
        topic_alerts=env.get("TOPIC_ALERTS", "market.alerts.v1"),
        topic_sales=env.get("TOPIC_SALES", "treasury.sales.v1"),
        topic_sales_dlq=env.get("TOPIC_SALES_DLQ", "treasury.sales.dlq"),
        topic_price_alerts=env.get("TOPIC_PRICE_ALERTS", "treasury.price_alerts.v1"),
        topic_feed_gaps=env.get("TOPIC_FEED_GAPS", "market.feed_gaps.v1"),
        coinbase_ws_url=env.get("COINBASE_WS_URL", "wss://advanced-trade-ws.coinbase.com"),
        s3_endpoint=env.get("S3_ENDPOINT", "http://localhost:8338"),
        s3_access_key=env.get("S3_ACCESS_KEY", "lakeadmin"),
        s3_secret_key=env.get("S3_SECRET_KEY", "lakeadmin-secret"),
        s3_region=env.get("S3_REGION", "us-east-1"),
        lake_bucket=env.get("LAKE_BUCKET", "lake"),
        postgres_host=env.get("POSTGRES_HOST", "localhost"),
        postgres_port=_int(env, "POSTGRES_PORT", 5442),
        postgres_db=env.get("POSTGRES_DB", "market"),
        postgres_user=env.get("POSTGRES_USER", "market"),
        postgres_password=env.get("POSTGRES_PASSWORD", "market"),
        grafana_db_password=env.get("GRAFANA_DB_PASSWORD", "grafana_ro"),
        grafana_url=env.get("GRAFANA_URL", "http://localhost:3030"),
        grafana_admin_user=env.get("GRAFANA_ADMIN_USER", "admin"),
        grafana_admin_password=env.get("GRAFANA_ADMIN_PASSWORD", "admin"),
        prometheus_url=env.get("PROMETHEUS_URL", "http://localhost:9090"),
        spark_candles_ui_url=env.get("SPARK_CANDLES_UI_URL", "http://localhost:4041"),
        producer_metrics_port=_int(env, "PRODUCER_METRICS_PORT", 8000),
        dedupe_cache_size=_int(env, "DEDUPE_CACHE_SIZE", 50_000),
        dedupe_warmup_records=_int(env, "DEDUPE_WARMUP_RECORDS", 2_000),
        ws_stale_after_s=_float(env, "WS_STALE_AFTER_S", 15.0),
        backoff_base_s=_float(env, "BACKOFF_BASE_S", 1.0),
        backoff_max_s=_float(env, "BACKOFF_MAX_S", 60.0),
        spark_trigger_seconds=_float(env, "SPARK_TRIGGER_SECONDS", 5.0),
        bronze_trigger_seconds=_float(env, "BRONZE_TRIGGER_SECONDS", 15.0),
        spark_max_offsets_per_trigger=_int(env, "SPARK_MAX_OFFSETS_PER_TRIGGER", 200_000),
        alert_price_move_pct=_float(env, "ALERT_PRICE_MOVE_PCT", 0.25),
        alert_volume_k=_float(env, "ALERT_VOLUME_K", 3.0),
        alert_min_history=_int(env, "ALERT_MIN_HISTORY", 10),
        alert_lookback_minutes=_int(env, "ALERT_LOOKBACK_MINUTES", 120),
        sale_loss_limit_bps=_decimal(env, "SALE_LOSS_LIMIT_BPS", "25"),
        sale_min_trades=_int(env, "SALE_MIN_TRADES", 5),
        sales_interval_s=_float(env, "SALES_INTERVAL_S", 10.0),
        sales_bad_rate=_rate(env, "SALES_BAD_RATE", 0.05),
        sales_seed=_optional_int(env, "SALES_SEED"),
        sales_metrics_port=_int(env, "SALES_METRICS_PORT", 8001),
        checker_metrics_port=_int(env, "CHECKER_METRICS_PORT", 8002),
    )
