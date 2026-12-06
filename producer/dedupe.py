"""Bounded per-product cache of recently produced trade ids (FR-02, spec §4: dedupe in producer).

On every (re)subscribe Coinbase sends a snapshot of the latest 100 trades per product
(docs/fixture-notes.md); after a reconnect most of them were already produced. Trade ids only grow
per product, so a bounded recent-ids window per product is enough. The live Spark query has no
dedupe (one stateful operator only); the replay job dedupes exactly.
"""

from __future__ import annotations

from collections import OrderedDict


class RecentIds:
    """Remembers the last `maxsize` trade ids per product, oldest evicted first."""

    def __init__(self, maxsize: int = 50_000) -> None:
        if maxsize < 1:
            raise ValueError("maxsize must be >= 1")
        self.maxsize = maxsize
        self._ids: dict[str, OrderedDict[str, None]] = {}

    def seen(self, product_id: str, trade_id: str) -> bool:
        """Return True if (product_id, trade_id) was seen before; otherwise remember it."""
        ids = self._ids.setdefault(product_id, OrderedDict())
        if trade_id in ids:
            ids.move_to_end(trade_id)
            return True
        ids[trade_id] = None
        if len(ids) > self.maxsize:
            ids.popitem(last=False)
        return False

    def add(self, product_id: str, trade_id: str) -> None:
        """Remember an id without asking (used to warm the cache from Kafka on start-up)."""
        self.seen(product_id, trade_id)

    def size(self, product_id: str) -> int:
        return len(self._ids.get(product_id, ()))
