import datetime as dt
import json
from decimal import Decimal

import pytest

from streaming.lib.alerts import alert_key, alert_value
from streaming.lib.progress import progress_row

pytestmark = pytest.mark.unit

# Shape of StreamingQueryProgress.json in Spark 4 (metrics values are strings).
PROGRESS = {
    "id": "q-id",
    "runId": "run-1",
    "name": "candles_1m",
    "timestamp": "2026-12-07T15:00:05.000Z",
    "batchId": 12,
    "batchDuration": 812,
    "numInputRows": 250,
    "inputRowsPerSecond": 50.0,
    "processedRowsPerSecond": 307.6,
    "durationMs": {"addBatch": 700, "triggerExecution": 812},
    "eventTime": {"max": "2026-12-07T15:00:04.123Z", "watermark": "2026-12-07T14:59:34.123Z"},
    "stateOperators": [
        {"operatorName": "stateStoreSave", "numRowsTotal": 6, "numRowsDroppedByWatermark": 2}
    ],
    "sources": [
        {
            "description": "KafkaV2[Subscribe[market.trades.v1]]",
            "numInputRows": 250,
            "metrics": {
                "avgOffsetsBehindLatest": "1.5",
                "maxOffsetsBehindLatest": "3",
                "minOffsetsBehindLatest": "0",
            },
        }
    ],
}


def test_progress_row_extracts_lag_dropped_rows_and_watermark() -> None:
    row = progress_row(PROGRESS)
    assert row == {
        "query_name": "candles_1m",
        "run_id": "run-1",
        "batch_id": 12,
        "input_rows": 250,
        "input_rows_per_s": 50.0,
        "processed_rows_per_s": 307.6,
        "batch_duration_ms": 812,
        "watermark": dt.datetime(2026, 12, 7, 14, 59, 34, 123000, tzinfo=dt.UTC),
        "rows_dropped_by_watermark": 2,
        "max_offsets_behind_latest": 3,
        "recorded_at": dt.datetime(2026, 12, 7, 15, 0, 5, tzinfo=dt.UTC),
    }


def test_progress_row_for_stateless_query_without_watermark() -> None:
    p = json.loads(json.dumps(PROGRESS))
    p.update(
        name="bronze_ingest",
        stateOperators=[],
        eventTime={},
        inputRowsPerSecond="NaN",
        processedRowsPerSecond=float("nan"),
    )
    row = progress_row(p)
    assert row["rows_dropped_by_watermark"] is None
    assert row["watermark"] is None
    assert row["input_rows_per_s"] is None
    assert row["processed_rows_per_s"] is None
    assert row["max_offsets_behind_latest"] == 3


def test_epoch_watermark_means_no_watermark_yet() -> None:
    p = {**PROGRESS, "eventTime": {"watermark": "1970-01-01T00:00:00.000Z"}}
    assert progress_row(p)["watermark"] is None


def test_alert_key_is_the_natural_key_and_value_is_json() -> None:
    alert = {
        "alert_id": 7,
        "product_id": "BTC-USD",
        "bucket_start": dt.datetime(2026, 12, 7, 15, 0, tzinfo=dt.UTC),
        "alert_type": "price_move",
        "metric_value": Decimal("0.312500"),
        "threshold": Decimal("0.25"),
        "created_at": dt.datetime(2026, 12, 7, 15, 2, tzinfo=dt.UTC),
    }
    assert alert_key(alert) == "BTC-USD|2026-12-07T15:00:00+00:00|price_move"
    assert json.loads(alert_value(alert)) == {
        "alert_id": 7,
        "product_id": "BTC-USD",
        "bucket_start": "2026-12-07T15:00:00Z",
        "alert_type": "price_move",
        "metric_value": "0.312500",
        "threshold": "0.25",
        "created_at": "2026-12-07T15:02:00Z",
    }
