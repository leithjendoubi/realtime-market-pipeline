import datetime as dt

import pytest

from producer.dedupe import RecentIds
from producer.kafka_producer import TradePublisher
from producer.normalise import build_validator
from producer.pipeline import Pipeline
from scripts.inject import LATE_SIZE, late_event, malformed_messages

from .conftest import PRODUCTS, FakeSink

pytestmark = pytest.mark.unit


def test_every_malformed_kind_is_routed_to_dlq_by_the_real_pipeline() -> None:
    sink = FakeSink()
    pipe = Pipeline(build_validator(PRODUCTS), TradePublisher(sink, "t", "dlq"), RecentIds())
    msgs = malformed_messages(PRODUCTS)
    for _kind, raw in msgs:
        pipe.handle(raw, dt.datetime.now(dt.UTC), source="inject")
    codes = [m.headers["error_code"].decode() for m in sink.on("dlq")]
    assert codes == ["invalid_json", "schema_violation", "unknown_product", "missing_field"]
    assert all(m.headers["source"] == b"inject" for m in sink.on("dlq"))
    assert sink.on("t") == []
    assert len(msgs) == 4


def test_late_event_is_a_valid_trade_event_shifted_back_in_time() -> None:
    now = dt.datetime(2026, 12, 6, 12, 0, 30, tzinfo=dt.UTC)
    ev = late_event("BTC-USD", "45000.12", 300, now)
    assert ev["event_time"] == "2026-12-06T11:55:30.000000Z"
    assert ev["ingest_time"] == "2026-12-06T12:00:30.000000Z"
    assert ev["trade_id"].startswith("drill-")
    assert (ev["price"], ev["size"], ev["schema_version"]) == ("45000.12", LATE_SIZE, 1)
