"""Single source of runtime configuration, read from environment variables.

Every component (producer, Spark jobs, scripts) loads config through `load_settings()`, so the
pair list and topic names are defined in exactly one place. Defaults target a process running on
the host (Kafka external listener `localhost:29092`); Compose services override them via `.env`
or `environment:`.
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass

DEFAULT_PRODUCTS = ("BTC-USD", "ETH-USD", "SOL-USD")

# Coinbase product ids look like BASE-QUOTE, upper case (e.g. BTC-USD, ETH-USDC).
_PRODUCT_ID = re.compile(r"^[A-Z0-9]+-[A-Z0-9]+$")


class SettingsError(ValueError):
    """Raised when an environment variable holds an invalid value."""


@dataclass(frozen=True, slots=True)
class Settings:
    products: tuple[str, ...]
    kafka_bootstrap_servers: str
    topic_trades: str
    topic_dlq: str
    topic_alerts: str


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


def load_settings(env: Mapping[str, str] | None = None) -> Settings:
    """Build Settings from `env` (defaults to `os.environ`)."""
    env = os.environ if env is None else env
    return Settings(
        products=parse_products(env.get("PRODUCTS", ",".join(DEFAULT_PRODUCTS))),
        kafka_bootstrap_servers=env.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"),
        topic_trades=env.get("TOPIC_TRADES", "market.trades.v1"),
        topic_dlq=env.get("TOPIC_DLQ", "market.trades.dlq"),
        topic_alerts=env.get("TOPIC_ALERTS", "market.alerts.v1"),
    )
