"""Record raw Coinbase Advanced Trade WebSocket messages to a JSONL fixture.

Every message is written exactly as received (one per line), so the fixture is the schema contract
for the producer (spec §3 "Day-1 rule"). Nothing here parses trade fields.

    uv run python -m scripts.record_ws --minutes 10
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import time
from pathlib import Path

import websockets

from common.settings import load_settings

DEFAULT_OUT = Path("tests/fixtures/coinbase_market_trades.jsonl")
CHANNELS = ("market_trades", "heartbeats")

log = logging.getLogger("record_ws")


def subscribe_messages(products: tuple[str, ...]) -> list[str]:
    return [
        json.dumps({"type": "subscribe", "product_ids": list(products), "channel": ch})
        for ch in CHANNELS
    ]


async def record(url: str, products: tuple[str, ...], seconds: float, out: Path) -> int:
    out.parent.mkdir(parents=True, exist_ok=True)
    deadline = time.monotonic() + seconds
    count = 0
    # newline="\n": the fixture is LF on every OS (see .gitattributes).
    with out.open("w", encoding="utf-8", newline="\n") as fh:
        async with websockets.connect(url, max_size=2**24, ping_interval=20) as ws:
            for msg in subscribe_messages(products):
                await ws.send(msg)
            while (remaining := deadline - time.monotonic()) > 0:
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
                except TimeoutError:
                    break
                text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
                fh.write(text.rstrip("\n") + "\n")
                count += 1
                if count % 500 == 0:
                    log.info("recorded=%d remaining_s=%.0f", count, remaining)
    return count


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--minutes", type=float, default=10.0)
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s level=%(levelname)s %(message)s")
    s = load_settings()
    log.info(
        "url=%s products=%s minutes=%s out=%s",
        s.coinbase_ws_url,
        s.products,
        args.minutes,
        args.out,
    )
    n = asyncio.run(record(s.coinbase_ws_url, s.products, args.minutes * 60, args.out))
    log.info("done messages=%d bytes=%d", n, args.out.stat().st_size)


if __name__ == "__main__":
    main()
