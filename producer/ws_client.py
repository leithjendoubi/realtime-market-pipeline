"""Coinbase WebSocket client: subscribe, liveness via heartbeats, reconnect with backoff (FR-01).

- Subscribes to `market_trades` and `heartbeats` for the configured products on every connection.
- Heartbeats arrive every second (docs/fixture-notes.md); if *no* message arrives for
  `stale_after_s`, the connection is treated as dead and replaced (catches silent stalls).
- Reconnects use exponential backoff with jitter; the backoff resets only after a message has been
  received on the new connection, so a connect-then-drop loop keeps backing off.
- The gap (last message before the drop -> first message after it) is logged and exported, so
  outages are visible on the dashboard, never hidden.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import logging
import random
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from typing import Any

import websockets
from prometheus_client import Counter, Gauge

log = logging.getLogger("producer.ws")

CHANNELS = ("market_trades", "heartbeats")

RECONNECTS = Counter("producer_reconnects_total", "WebSocket reconnect attempts after a drop")
CONNECTED = Gauge("producer_ws_connected", "1 while the WebSocket is connected and subscribed")
LAST_GAP = Gauge(
    "producer_last_gap_seconds", "Duration of the most recent feed gap (last msg -> next msg)"
)
GAPS = Counter("producer_gap_seconds_total", "Sum of all feed gap durations in seconds")

OnMessage = Callable[[str | bytes, dt.datetime], None]
Connect = Callable[..., Any]  # websockets.connect-compatible async context manager factory


@dataclass
class Backoff:
    """Exponential backoff with "equal jitter": delay in [d/2, d], d = min(cap, base * 2^n)."""

    base_s: float = 1.0
    cap_s: float = 60.0
    rng: random.Random = field(default_factory=random.Random)
    attempt: int = 0

    def next_delay(self) -> float:
        ceiling = min(self.cap_s, self.base_s * (2 ** min(self.attempt, 30)))
        self.attempt += 1
        return self.rng.uniform(ceiling / 2, ceiling)

    def reset(self) -> None:
        self.attempt = 0


def subscribe_messages(products: Sequence[str]) -> list[str]:
    return [
        json.dumps({"type": "subscribe", "product_ids": list(products), "channel": ch})
        for ch in CHANNELS
    ]


class StaleConnectionError(Exception):
    """No message (not even a heartbeat) within the liveness window."""


class WsClient:
    def __init__(
        self,
        url: str,
        products: Sequence[str],
        on_message: OnMessage,
        stale_after_s: float = 15.0,
        backoff: Backoff | None = None,
        connect: Connect = websockets.connect,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self.url = url
        self.products = list(products)
        self.on_message = on_message
        self.stale_after_s = stale_after_s
        self.backoff = backoff or Backoff()
        self._connect = connect
        self._clock = clock
        self._sleep = sleep
        self.connections = 0
        self.last_message_at: float | None = None
        self.disconnected_at: float | None = None
        self.gaps: list[float] = []

    async def _session(self) -> None:
        async with self._connect(self.url, max_size=2**24, ping_interval=20) as ws:
            for msg in subscribe_messages(self.products):
                await ws.send(msg)
            self.connections += 1
            CONNECTED.set(1)
            log.info(
                "event=subscribed url=%s products=%s channels=%s connection=%d",
                self.url,
                ",".join(self.products),
                ",".join(CHANNELS),
                self.connections,
            )
            while True:
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=self.stale_after_s)
                except TimeoutError as exc:
                    raise StaleConnectionError(f"no message for {self.stale_after_s:.0f}s") from exc
                self._on_raw(raw)

    def _on_raw(self, raw: str | bytes) -> None:
        now = self._clock()
        if self.disconnected_at is not None:
            gap = now - (
                self.last_message_at if self.last_message_at is not None else self.disconnected_at
            )
            self.gaps.append(gap)
            LAST_GAP.set(gap)
            GAPS.inc(gap)
            log.warning("event=reconnected gap_s=%.1f connection=%d", gap, self.connections)
            self.disconnected_at = None
            self.backoff.reset()
        elif self.last_message_at is None:
            self.backoff.reset()
        self.last_message_at = now
        try:
            self.on_message(raw, dt.datetime.now(dt.UTC))
        except Exception:  # the handler is supposed to be total; never drop the connection for it
            log.exception("event=handler_error")

    async def run(self, max_connections: int | None = None) -> None:
        """Run until cancelled (or until `max_connections` sessions ended, for tests)."""
        attempts = 0
        while max_connections is None or attempts < max_connections:
            attempts += 1
            try:
                await self._session()
            except asyncio.CancelledError:
                CONNECTED.set(0)
                raise
            except Exception as exc:  # ConnectionClosed, OSError, InvalidStatus, stale, ...
                CONNECTED.set(0)
                if self.disconnected_at is None:
                    self.disconnected_at = self._clock()
                RECONNECTS.inc()
                delay = self.backoff.next_delay()
                since = (
                    self._clock() - self.last_message_at
                    if self.last_message_at is not None
                    else 0.0
                )
                log.warning(
                    "event=disconnected error=%s detail=%r since_last_msg_s=%.1f "
                    "retry_in_s=%.1f attempt=%d",
                    type(exc).__name__,
                    str(exc)[:200],
                    since,
                    delay,
                    self.backoff.attempt,
                )
                await self._sleep(delay)
