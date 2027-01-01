"""Export the market data of the web page "Did you get a fair price?" (ADR-011).

    uv run python -m scripts.export_page_data

Reads two recordings that are already in the repo and writes web/minutes.json:

- tests/fixtures/coinbase_market_trades.jsonl: real Coinbase trades. Only minutes that the recording
  covers from start to end are exported.
- docs/drills/T8.txt: the evidence of drill T8, with the feed gap and the minutes it made
  unverifiable.

The candle values follow build_candles() (streaming/lib/candles.py), which cannot run on the host.
tests/spark/test_page_data.py compares both, column by column. The same input always gives the
same file, so a unit test can check that the committed file is up to date.
"""

from __future__ import annotations

import datetime as dt
import decimal
import json
import re
from collections.abc import Iterable
from decimal import Decimal
from pathlib import Path
from typing import Any

from common.settings import DEFAULT_PRODUCTS, load_settings
from producer.normalise import build_validator, format_utc, process_raw

ROOT = Path(__file__).resolve().parents[1]
RECORDING = ROOT / "tests" / "fixtures" / "coinbase_market_trades.jsonl"
OUTAGE = ROOT / "docs" / "drills" / "T8.txt"
OUT = ROOT / "web" / "minutes.json"

MINUTE = dt.timedelta(minutes=1)
SCALE = Decimal("0.0000000001")  # DECIMAL(38,10), like candles_1m
# Height of one price level in the chart, in dollars: about one pixel on a large screen.
LEVEL_STEP = {"BTC-USD": Decimal("2"), "ETH-USD": Decimal("0.1"), "SOL-USD": Decimal("0.01")}

_GAP = re.compile(r"\{started_at=(\S+), ended_at=(\S+), gap_s=(\S+), cause=(\w+)\}")
_JUDGED = re.compile(r"\{bucket_start=(\S+), status=unverifiable, reason=feed_gap, sales=\d+\}")


def text(value: Decimal) -> str:
    """Plain decimal string without trailing zeros."""
    out = f"{value:f}"
    return out.rstrip("0").rstrip(".") if "." in out else out


def minute_text(start: dt.datetime) -> str:
    return start.strftime("%Y-%m-%dT%H:%M:%SZ")


def read_recording(lines: Iterable[str]) -> tuple[dt.datetime, dt.datetime, list[dict[str, Any]]]:
    """(first message, last message, distinct trades) of a raw WebSocket recording."""
    validator = build_validator(DEFAULT_PRODUCTS)
    sent: list[str] = []
    trades: dict[tuple[str, str], dict[str, Any]] = {}
    for line in lines:
        at = json.loads(line)["timestamp"]
        sent.append(at)
        result = process_raw(line, dt.datetime.fromisoformat(at), validator)
        if result.rejects:
            raise ValueError(f"the recording has an invalid trade: {result.rejects[0].header}")
        for event in result.events:
            trades.setdefault((event["product_id"], event["trade_id"]), event)
    times = [dt.datetime.fromisoformat(s) for s in sent]
    return min(times), max(times), list(trades.values())


def complete_minutes(first: dt.datetime, last: dt.datetime) -> list[dt.datetime]:
    """The minutes that lie completely inside [first, last]."""
    start = first.replace(second=0, microsecond=0)
    if start < first:
        start += MINUTE
    minutes = []
    while start + MINUTE <= last:
        minutes.append(start)
        start += MINUTE
    return minutes


def candle(trades: list[dict[str, Any]], step: Decimal) -> dict[str, Any]:
    """Average, range and number of trades of one minute, plus the traded amount per price level."""
    pairs = [(Decimal(t["price"]), Decimal(t["size"])) for t in trades]
    prices = [price for price, _ in pairs]
    with decimal.localcontext(decimal.Context(prec=60, rounding=decimal.ROUND_HALF_UP)):
        vwap = (sum(p * s for p, s in pairs) / sum(s for _, s in pairs)).quantize(SCALE)
        base = min(prices) // step
        levels = [Decimal(0)] * (int(max(prices) // step - base) + 1)
        for price, size in pairs:
            levels[int(price // step - base)] += size
        # Only the length of a line in the chart: 100 is the level with the largest amount.
        share = [int((v / max(levels) * 100).quantize(Decimal(1))) for v in levels]
    return {
        "vwap": text(vwap),
        "low": text(min(prices)),
        "high": text(max(prices)),
        "trade_count": len(pairs),
        "levels": {"from": text(base * step), "step": text(step), "share": share},
    }


def recorded_minutes(lines: Iterable[str]) -> list[dict[str, Any]]:
    first, last, trades = read_recording(lines)
    out = []
    for start in complete_minutes(first, last):
        prefix = start.strftime("%Y-%m-%dT%H:%M:")
        candles = {}
        for product in DEFAULT_PRODUCTS:
            mine = [
                t
                for t in trades
                if t["product_id"] == product and t["event_time"].startswith(prefix)
            ]
            if mine:
                candles[product] = candle(mine, LEVEL_STEP[product])
        out.append({"start": minute_text(start), "candles": candles})
    return out


def read_outage(evidence: str) -> tuple[dict[str, str], list[dt.datetime]]:
    """(feed gap, affected minutes) from the evidence of drill T8."""
    gaps = set(_GAP.findall(evidence))
    minutes = sorted({dt.datetime.fromisoformat(m) for m in _JUDGED.findall(evidence)})
    if len(gaps) != 1 or not minutes:
        raise ValueError(f"expected one feed gap and its minutes, found {len(gaps)} gaps")
    started, ended, _, cause = gaps.pop()
    gap = {
        "started_at": format_utc(dt.datetime.fromisoformat(started)),
        "ended_at": format_utc(dt.datetime.fromisoformat(ended)),
        "cause": cause,
    }
    return gap, minutes


def build(recording: Iterable[str], evidence: str) -> dict[str, Any]:
    defaults = load_settings({})  # the documented limits, not those of a local .env
    gap, affected = read_outage(evidence)
    return {
        "generated_by": "python -m scripts.export_page_data",
        "sources": [p.relative_to(ROOT).as_posix() for p in (RECORDING, OUTAGE)],
        "limit_bps": text(defaults.sale_loss_limit_bps),
        "min_trades": defaults.sale_min_trades,
        # Drill T8 shows a verdict for its last minute, so every minute up to here was final.
        "final_until": minute_text(affected[-1] + MINUTE),
        "gaps": [gap],
        "minutes": recorded_minutes(recording)
        + [{"start": minute_text(m), "candles": {}} for m in affected],
    }


def render(data: dict[str, Any]) -> str:
    """JSON with one line per minute, so a change is readable in a diff."""
    head = {k: v for k, v in data.items() if k != "minutes"}
    body = ",\n".join("  " + json.dumps(m, separators=(",", ":")) for m in data["minutes"])
    return json.dumps(head, indent=1)[:-2] + ',\n "minutes": [\n' + body + "\n ]\n}\n"


def current() -> str:
    """What the exported file should contain now."""
    with RECORDING.open(encoding="utf-8") as lines:
        return render(build(lines, OUTAGE.read_text(encoding="utf-8")))


def main() -> None:
    content = current()
    OUT.write_text(content, encoding="utf-8", newline="\n")
    data = json.loads(content)
    print(f"{OUT.relative_to(ROOT).as_posix()}: {len(content):,} bytes")
    for m in data["minutes"]:
        cells = [f"{p} {c['vwap']} ({c['trade_count']})" for p, c in m["candles"].items()]
        print(f"  {m['start']}  {'  '.join(cells) or 'feed gap'}")


if __name__ == "__main__":
    main()
