"""Price checker: compare every sale with the market VWAP of its minute (ADR-007, ADR-008).

    python -m treasury.checker            # Compose service price-checker

One cycle, in an order that makes a crash at any point harmless:

1. poll sales, send the invalid ones to the DLQ, flush;
2. read the final-minute cutoff FIRST, then store every feed gap published so far. The producer
   publishes a gap before any trade that follows it, so a minute that is final at this cutoff can
   have no gap that is still unknown (ADR-009);
3. in one Postgres transaction: insert the sales, judge the pending sales of final minutes, insert
   the verdicts, publish the NEW bad_price verdicts, flush, commit;
4. only then commit the Kafka offsets.

Rows are effectively-once. Alerts and DLQ messages are at-least-once; an alert's key is `sale_id`.
Any error ends the process, nothing is committed, and Compose starts it again from step 1.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import signal
import threading
from collections import Counter as Tally
from decimal import Decimal
from typing import Any

import psycopg
from jsonschema import Draft202012Validator
from prometheus_client import Counter, Gauge, start_http_server

from common.logs import configure_logging
from common.settings import load_settings
from producer.normalise import format_utc
from treasury import store
from treasury.contracts import (
    CONFLICTING_DUPLICATE,
    ContractError,
    Sale,
    parse_sale,
    sale_validator,
)
from treasury.kafka import (
    GapSource,
    KafkaGapSource,
    KafkaSaleSource,
    Record,
    SaleSource,
    Sender,
    make_sink,
)
from treasury.rules import BAD_PRICE, MINUTE, STATUSES, Verdict, judge
from treasury.store import Tables

log = logging.getLogger("treasury.checker")

GROUP_ID = "price-checker"
JUDGE_BATCH = 500

SALES = Counter("checker_sales_total", "Sales read from Kafka", ["result"])
VERDICTS = Counter("checker_verdicts_total", "Verdicts stored", ["status"])
SALES_DLQ = Counter("checker_sales_dlq_total", "Sales sent to the DLQ", ["reason"])
FEED_GAPS = Counter("checker_feed_gaps_total", "New feed gaps stored")
PENDING = Gauge("checker_pending_sales", "Sales without a verdict")
OLDEST_PENDING = Gauge("checker_oldest_pending_seconds", "Age of the oldest sale without a verdict")
LAST_CYCLE = Gauge("checker_last_cycle_timestamp_seconds", "Unix time of the last finished cycle")


def alert_value(sale: Sale, verdict: Verdict) -> bytes:
    """Message on treasury.price_alerts.v1. Money stays a decimal string."""

    def text(value: Decimal | None) -> str | None:
        return None if value is None else f"{value:f}"

    alert: dict[str, Any] = {
        "schema_version": 1,
        "sale_id": sale.sale_id,
        "broker_id": sale.broker_id,
        "product_id": sale.product_id,
        "quantity": text(sale.quantity),
        "price": text(sale.price),
        "executed_at": format_utc(sale.executed_at),
        "status": verdict.status,
        "market_vwap": text(verdict.market_vwap),
        "market_low": text(verdict.market_low),
        "loss_bps": text(verdict.loss_bps),
        "loss_usd": text(verdict.loss_usd),
        "limit_bps": text(verdict.limit_bps),
        "below_market_low": verdict.below_market_low,
        "data_label": sale.data_label,
    }
    return json.dumps(alert, separators=(",", ":")).encode()


class Checker:
    def __init__(
        self,
        conn: psycopg.Connection,  # autocommit; every write goes through conn.transaction()
        sales: SaleSource,
        gaps: GapSource,
        sender: Sender,
        validator: Draft202012Validator,
        *,
        topic_dlq: str,
        topic_alerts: str,
        limit_bps: Decimal,
        min_trades: int,
        tables: Tables | None = None,
    ) -> None:
        self.conn = conn
        self.sales = sales
        self.gaps = gaps
        self.sender = sender
        self.validator = validator
        self.topic_dlq = topic_dlq
        self.topic_alerts = topic_alerts
        self.limit_bps = limit_bps
        self.min_trades = min_trades
        self.tables = tables or Tables()

    def cycle(self) -> Tally[str]:
        """One pass over new and pending sales. Returns the number of verdicts per status."""
        records = self.sales.poll()
        valid = self._validate(records)
        self.sender.flush()

        cutoff = store.read_cutoff(self.conn, self.tables)  # before the gaps, never again after
        gaps = self.gaps.read_to_end()
        if gaps:
            with self.conn.transaction():
                added = store.insert_gaps(self.conn, self.tables, gaps)
            FEED_GAPS.inc(added)
            log.info("event=feed_gaps_stored read=%d new=%d", len(gaps), added)

        with self.conn.transaction():
            results = self._insert_sales(valid)
            verdicts = self._judge(cutoff) if cutoff is not None else []
            for sale, verdict in verdicts:
                if verdict.status == BAD_PRICE:
                    self.sender.send(
                        self.topic_alerts, alert_value(sale, verdict), key=sale.sale_id.encode()
                    )
            self.sender.flush()  # raises on any delivery error, which rolls the verdicts back
        if records:
            self.sales.commit()

        self._report(results, verdicts)
        return Tally(v.status for _, v in verdicts)

    def _dlq(self, record: Record, error: ContractError) -> None:
        self.sender.send(
            self.topic_dlq, record.value or b"", headers=[("error_reason", str(error).encode())]
        )
        SALES_DLQ.labels(error.reason).inc()
        log.warning("event=sale_dlq reason=%s", error)

    def _validate(self, records: list[Record]) -> list[tuple[Record, Sale]]:
        valid = []
        for record in records:
            try:
                valid.append((record, parse_sale(record.value, self.validator)))
            except ContractError as exc:
                self._dlq(record, exc)
        return valid

    def _insert_sales(self, valid: list[tuple[Record, Sale]]) -> Tally[str]:
        results: Tally[str] = Tally()
        for record, sale in valid:
            result = store.insert_sale(self.conn, self.tables, sale)
            results[result] += 1
            if result == store.CONFLICT:
                detail = f"{sale.sale_id} was already stored with different content"
                self._dlq(record, ContractError(CONFLICTING_DUPLICATE, detail))
        return results

    def _judge(self, cutoff: dt.datetime) -> list[tuple[Sale, Verdict]]:
        """Verdicts stored by this call for pending sales whose minute is final at `cutoff`."""
        pending = store.pending_final(self.conn, self.tables, cutoff, JUDGE_BATCH)
        if not pending:
            return []
        first, last = pending[0][0].bucket_start, pending[-1][0].bucket_start
        gaps = store.gaps_between(self.conn, self.tables, first, last + MINUTE)
        new = []
        for sale, candle in pending:
            verdict = judge(sale, candle, gaps, self.limit_bps, self.min_trades)
            if store.insert_verdict(self.conn, self.tables, sale.sale_id, verdict):
                new.append((sale, verdict))
        return new

    def _report(self, results: Tally[str], verdicts: list[tuple[Sale, Verdict]]) -> None:
        for result, n in results.items():
            SALES.labels(result).inc(n)
        for sale, v in verdicts:
            VERDICTS.labels(v.status).inc()
            log.info(
                "event=verdict sale_id=%s product=%s status=%s reason=%s loss_bps=%s loss_usd=%s",
                sale.sale_id,
                sale.product_id,
                v.status,
                v.reason,
                v.loss_bps,
                v.loss_usd,
            )
        count, oldest = store.pending_stats(self.conn, self.tables)
        now = dt.datetime.now(dt.UTC)
        PENDING.set(count)
        OLDEST_PENDING.set(max(0.0, (now - oldest).total_seconds()) if oldest else 0)
        LAST_CYCLE.set(now.timestamp())


def main() -> None:
    configure_logging()
    s = load_settings()
    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    start_http_server(s.checker_metrics_port)
    for status in STATUSES:  # show 0 instead of "no data"
        VERDICTS.labels(status)
    log.info(
        "event=start topic=%s limit_bps=%s min_trades=%d data_label=synthetic",
        s.topic_sales,
        s.sale_loss_limit_bps,
        s.sale_min_trades,
    )
    sales = KafkaSaleSource(s.kafka_bootstrap_servers, s.topic_sales, GROUP_ID)
    gaps = KafkaGapSource(s.kafka_bootstrap_servers, s.topic_feed_gaps)
    try:
        with psycopg.connect(s.postgres_dsn, autocommit=True, connect_timeout=10) as conn:
            checker = Checker(
                conn,
                sales,
                gaps,
                Sender(make_sink(s.kafka_bootstrap_servers, GROUP_ID)),
                sale_validator(s.products),
                topic_dlq=s.topic_sales_dlq,
                topic_alerts=s.topic_price_alerts,
                limit_bps=s.sale_loss_limit_bps,
                min_trades=s.sale_min_trades,
            )
            while not stop.is_set():
                checker.cycle()
    finally:
        sales.close()
        gaps.close()
        log.info("event=stopped")


if __name__ == "__main__":
    main()
