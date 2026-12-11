"""Alert rules (FR-07, ADR-004), evaluated in SQL over candles_1m inside the candles transaction.

Order inside one Postgres transaction: upsert candles -> insert alerts ON CONFLICT DO NOTHING
RETURNING -> publish the returned (new) alerts to Kafka keyed by their natural key + flush ->
commit. See ADR-004 for why only finalised minutes are evaluated.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Protocol

import psycopg
from psycopg import sql

log = logging.getLogger("alerts")

PRICE_MOVE = "price_move"
VOLUME_SPIKE = "volume_spike"


@dataclass(frozen=True)
class AlertConfig:
    price_move_pct: float = 0.25
    volume_k: float = 3.0
    min_history: int = 10
    lookback_minutes: int = 120


_ALERT_SQL = """
with cutoff as (
    -- = the watermark Spark applies in the next batch (ADR-004 §1)
    select max(last_event_time) - interval '30 seconds' as wm from {candles}
), final as (
    select c.* from {candles} c, cutoff
    where c.bucket_start + interval '1 minute' <= cutoff.wm
      and c.bucket_start >= cutoff.wm - make_interval(mins => %(lookback)s)
), candidates as (
    select product_id, bucket_start, 'price_move'::text as alert_type,
           round(abs(close / open - 1) * 100, 6) as metric_value,
           %(move_pct)s::numeric as threshold
    from final
    where abs(close / open - 1) * 100 >= %(move_pct)s::numeric
    union all
    select f.product_id, f.bucket_start, 'volume_spike'::text,
           round(f.volume / h.median, 6),
           %(k)s::numeric
    from final f
    cross join lateral (
        select percentile_cont(0.5) within group (order by p.volume)::numeric as median,
               count(*) as n
        from {candles} p
        where p.product_id = f.product_id
          and p.bucket_start >= f.bucket_start - interval '30 minutes'
          and p.bucket_start < f.bucket_start
    ) h
    where h.n >= %(min_history)s and h.median > 0 and f.volume >= %(k)s::numeric * h.median
)
insert into {alerts} (product_id, bucket_start, alert_type, metric_value, threshold)
select product_id, bucket_start, alert_type, metric_value, threshold from candidates
on conflict (product_id, bucket_start, alert_type) do nothing
returning alert_id, product_id, bucket_start, alert_type, metric_value, threshold, created_at
"""

ALERT_FIELDS = (
    "alert_id",
    "product_id",
    "bucket_start",
    "alert_type",
    "metric_value",
    "threshold",
    "created_at",
)


def evaluate_alerts(
    conn: psycopg.Connection,
    cfg: AlertConfig,
    candles: str = "candles_1m",
    alerts: str = "alerts",
) -> list[dict[str, Any]]:
    """Insert new alerts for finalised minutes; return only the rows inserted now."""
    query = sql.SQL(_ALERT_SQL).format(
        candles=sql.Identifier(*candles.split(".")), alerts=sql.Identifier(*alerts.split("."))
    )
    params = {
        "lookback": cfg.lookback_minutes,
        "move_pct": Decimal(str(cfg.price_move_pct)),
        "k": Decimal(str(cfg.volume_k)),
        "min_history": cfg.min_history,
    }
    with conn.cursor() as cur:
        cur.execute(query, params)
        return [dict(zip(ALERT_FIELDS, row, strict=True)) for row in cur.fetchall()]


def alert_key(alert: dict[str, Any]) -> str:
    """Natural key, also the Kafka message key, so consumers can dedupe."""
    return f"{alert['product_id']}|{alert['bucket_start'].isoformat()}|{alert['alert_type']}"


def alert_value(alert: dict[str, Any]) -> bytes:
    def enc(v: Any) -> Any:
        if isinstance(v, dt.datetime):
            return v.astimezone(dt.UTC).isoformat().replace("+00:00", "Z")
        if isinstance(v, Decimal):
            return str(v)
        return v

    return json.dumps({k: enc(v) for k, v in alert.items()}, separators=(",", ":")).encode()


class AlertPublisher(Protocol):
    def publish(self, alerts: list[dict[str, Any]]) -> None:
        """Publish and wait for acks; raise if any alert was not delivered."""


class KafkaAlertPublisher:
    def __init__(self, bootstrap_servers: str, topic: str) -> None:
        from confluent_kafka import Producer

        self.topic = topic
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "acks": "all",
                "enable.idempotence": True,
                "compression.type": "zstd",
                "client.id": "candles-alerts",
                "delivery.timeout.ms": 60_000,
            }
        )

    def publish(self, alerts: list[dict[str, Any]]) -> None:
        if not alerts:
            return
        errors: list[str] = []

        def on_delivery(err: Any, _msg: Any) -> None:
            if err is not None:
                errors.append(str(err))

        for a in alerts:
            self._producer.produce(
                self.topic, key=alert_key(a).encode(), value=alert_value(a), on_delivery=on_delivery
            )
        remaining = self._producer.flush(60)
        if errors or remaining:
            raise RuntimeError(f"alert publish failed: errors={errors[:3]} unflushed={remaining}")
        log.info("event=alerts_published count=%d", len(alerts))
