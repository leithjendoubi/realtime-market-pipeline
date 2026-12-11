"""StreamingQueryListener -> ops.stream_progress (FR-08).

One row per onQueryProgress event of every query in the session (bronze_ingest, candles_1m).
Lag = the Kafka source metric `maxOffsetsBehindLatest`: Spark keeps offsets in its checkpoint and
never commits them to Kafka, so consumer-group lag (kafka-exporter) means nothing here.
The listener must never raise: a failed metrics insert is logged, the stream keeps running.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
from typing import Any

import psycopg

from common.settings import Settings

log = logging.getLogger("progress")

INSERT_SQL = """insert into ops.stream_progress (query_name, run_id, batch_id, input_rows,
  input_rows_per_s, processed_rows_per_s, batch_duration_ms, watermark, rows_dropped_by_watermark,
  max_offsets_behind_latest, recorded_at)
values (%(query_name)s, %(run_id)s, %(batch_id)s, %(input_rows)s, %(input_rows_per_s)s,
  %(processed_rows_per_s)s, %(batch_duration_ms)s, %(watermark)s, %(rows_dropped_by_watermark)s,
  %(max_offsets_behind_latest)s, %(recorded_at)s)"""


def _ts(value: str | None) -> dt.datetime | None:
    if not value:
        return None
    parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=dt.UTC)


def _num(value: Any) -> float | None:
    """Spark reports NaN for rates of empty batches; store NULL instead."""
    if value is None:
        return None
    f = float(value)
    return None if f != f else f


def progress_row(p: dict[str, Any]) -> dict[str, Any]:
    """StreamingQueryProgress JSON -> ops.stream_progress row."""
    lag = None
    for source in p.get("sources") or []:
        value = (source.get("metrics") or {}).get("maxOffsetsBehindLatest")
        if value is not None:
            lag = (lag or 0) + int(float(value))
    dropped = None
    if p.get("stateOperators"):
        dropped = sum(int(op.get("numRowsDroppedByWatermark", 0)) for op in p["stateOperators"])
    watermark = (p.get("eventTime") or {}).get("watermark")
    return {
        "query_name": p.get("name") or p.get("id"),
        "run_id": p.get("runId"),
        "batch_id": int(p["batchId"]),
        "input_rows": int(p.get("numInputRows", 0)),
        "input_rows_per_s": _num(p.get("inputRowsPerSecond")),
        "processed_rows_per_s": _num(p.get("processedRowsPerSecond")),
        "batch_duration_ms": (p.get("durationMs") or {}).get("triggerExecution"),
        # Spark reports 1970-01-01 before the first event: no watermark yet.
        "watermark": None if watermark in (None, "1970-01-01T00:00:00.000Z") else _ts(watermark),
        "rows_dropped_by_watermark": dropped,
        "max_offsets_behind_latest": lag,
        "recorded_at": _ts(p.get("timestamp")) or dt.datetime.now(dt.UTC),
    }


def write_progress(dsn: str, progress_json: str) -> None:
    row = progress_row(json.loads(progress_json))
    with psycopg.connect(dsn, connect_timeout=5) as conn:
        conn.execute(INSERT_SQL, row)


def register_progress_listener(spark, s: Settings):
    from pyspark.sql.streaming import StreamingQueryListener

    dsn = s.postgres_dsn

    class ProgressToTimescale(StreamingQueryListener):
        def onQueryStarted(self, event) -> None:  # noqa: N802
            log.info("event=query_started name=%s id=%s", event.name, event.id)

        def onQueryProgress(self, event) -> None:  # noqa: N802
            try:
                write_progress(dsn, event.progress.json)
            except Exception as exc:  # never let metrics break the stream
                log.warning("event=progress_write_failed error=%s", exc)

        def onQueryIdle(self, event) -> None:  # noqa: N802
            pass

        def onQueryTerminated(self, event) -> None:  # noqa: N802
            log.warning("event=query_terminated id=%s exception=%s", event.id, event.exception)

    listener = ProgressToTimescale()
    spark.streams.addListener(listener)
    return listener
