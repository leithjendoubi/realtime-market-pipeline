"""foreachBatch sinks into TimescaleDB (FR-06) with alert evaluation (FR-07, ADR-004).

Spark gives at-least-once delivery to external sinks: after a crash the last micro-batch runs
again with the same offsets, the same state and the same batch_id. Upserting on the natural key
(product_id, bucket_start) turns that into effectively-once results: the re-run batch writes the
same values into the same rows (only `updated_at` moves).
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Iterable, Sequence
from typing import Any

import psycopg
from psycopg import sql

from streaming.lib.alerts import AlertConfig, AlertPublisher, evaluate_alerts

UPSERT_COLUMNS = (
    "product_id",
    "bucket_start",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "vwap",
    "trade_count",
    "last_event_time",
    "last_ingest_time",
)


def upsert_sql(table: str = "candles_1m") -> sql.Composed:
    cols = sql.SQL(", ").join(sql.Identifier(c) for c in UPSERT_COLUMNS)
    values = sql.SQL(", ").join(sql.Placeholder() for _ in UPSERT_COLUMNS)
    updates = sql.SQL(", ").join(
        sql.SQL("{c} = excluded.{c}").format(c=sql.Identifier(c)) for c in UPSERT_COLUMNS[2:]
    )
    return sql.SQL(
        "insert into {table} ({cols}) values ({values}) "
        "on conflict (product_id, bucket_start) do update set {updates}, updated_at = now()"
    ).format(table=sql.Identifier(*table.split(".")), cols=cols, values=values, updates=updates)


def _utc(value: Any) -> Any:
    """PySpark returns naive datetimes in the session zone (UTC): make that explicit."""
    if isinstance(value, dt.datetime) and value.tzinfo is None:
        return value.replace(tzinfo=dt.UTC)
    return value


def candle_rows(rows: Iterable[Any]) -> list[tuple[Any, ...]]:
    """Spark Rows (or dicts) -> parameter tuples in UPSERT_COLUMNS order. Decimals stay Decimal."""
    return [tuple(_utc(r[c]) for c in UPSERT_COLUMNS) for r in rows]


def upsert_candles_rows(
    conn: psycopg.Connection, rows: Sequence[tuple[Any, ...]], table: str = "candles_1m"
) -> int:
    """Upsert inside the caller's transaction. Returns the number of rows written."""
    if not rows:
        return 0
    with conn.cursor() as cur:
        cur.executemany(upsert_sql(table), rows)
    return len(rows)


def make_candles_sink(
    dsn: str,
    table: str = "candles_1m",
    alert_config: AlertConfig | None = None,
    alert_publisher: AlertPublisher | None = None,
    alerts_table: str = "alerts",
):
    """foreachBatch callback: one Postgres transaction per micro-batch.

    upsert candles -> (alerts: insert ON CONFLICT DO NOTHING RETURNING -> publish + flush) ->
    commit (ADR-004). Any exception rolls the transaction back and fails the batch, which Spark
    re-runs from the checkpoint on restart.
    """

    def upsert_candles(batch_df, batch_id: int) -> None:
        # Candle batches are small (<= products x open minutes), so collecting is fine.
        rows = candle_rows(batch_df.collect())
        with psycopg.connect(dsn, autocommit=False) as conn, conn.transaction():
            upsert_candles_rows(conn, rows, table)
            if alert_config is not None and rows:
                new_alerts = evaluate_alerts(conn, alert_config, table, alerts_table)
                if new_alerts and alert_publisher is not None:
                    alert_publisher.publish(new_alerts)

    return upsert_candles
