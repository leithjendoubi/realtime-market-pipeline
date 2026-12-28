"""Coinbase WebSocket client: subscribe, liveness via heartbeats, reconnect with backoff (FR-01).

- Subscribes to `market_trades` and `heartbeats` for the configured products on every connection.
- Heartbeats arrive every second (docs/fixture-notes.md); if *no* message arrives for
  `stale_after_s`, the connection is treated as dead and replaced (catches silent stalls).
- Reconnects use exponential backoff with jitter; the backoff resets only after a message has been
  received on the new connection, so a connect-then-drop loop keeps backing off.
- The gap (last message before the drop -> first message after it) is logged and exported, so
  outages are visible on the dashboard, never hidden.
- Every gap is also handed to `on_gap` BEFORE the first message after it is handled (ADR-009). If
  `on_gap` raises, that message is not handled: the connection is dropped, the gap stays open and
  the next attempt reports a longer one. So no trade can follow a gap that nobody recorded.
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
OnGap = Callable[[dt.datetime, dt.datetime, str], None]  # started_at, ended_at, cause

RECONNECT = "reconnect"
RESTART = "restart"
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
        on_gap: OnGap | None = None,
        restart_from: dt.datetime | None = None,
        utcnow: Callable[[], dt.datetime] = lambda: dt.datetime.now(dt.UTC),
    ) -> None:
        self.url = url
        self.products = list(products)
        self.on_message = on_message
        self.stale_after_s = stale_after_s
        self.backoff = backoff or Backoff()
        self._connect = connect
        self._clock = clock
        self._sleep = sleep
        self.on_gap = on_gap
        self.restart_from = restart_from  # last sign of life of the previous process, if known
        self._utcnow = utcnow
        self.last_message_utc: dt.datetime | None = None
        self.disconnected_utc: dt.datetime | None = None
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

    def _open_gap(self, now_utc: dt.datetime) -> tuple[dt.datetime, str] | None:
        """Start (wall clock) and cause of the gap that the current message ends, if any.

        A silence longer than `stale_after_s` counts even without a disconnect: after a frozen
        process or a sleeping laptop wakes up, buffered messages can arrive before the dead socket
        is noticed. They must not hide the outage.
        """
        if self.last_message_utc is None:  # first message of this process
            if self.restart_from is not None:
                return self.restart_from, RESTART
            return (self.disconnected_utc, RECONNECT) if self.disconnected_utc else None
        silent_s = (now_utc - self.last_message_utc).total_seconds()
        if self.disconnected_at is not None or silent_s > self.stale_after_s:
            return self.last_message_utc, RECONNECT
        return None

    def _on_raw(self, raw: str | bytes) -> None:
        now, now_utc = self._clock(), self._utcnow()
        gap_start = self._open_gap(now_utc)
        if gap_start is not None and self.on_gap is not None:
            self.on_gap(gap_start[0], now_utc, gap_start[1])  # may raise: see the module docstring
        if self.disconnected_at is not None:
            gap = now - (
                self.last_message_at if self.last_message_at is not None else self.disconnected_at
            )
            self.gaps.append(gap)
            LAST_GAP.set(gap)
            GAPS.inc(gap)
            log.warning("event=reconnected gap_s=%.1f connection=%d", gap, self.connections)
            self.disconnected_at = None
            self.disconnected_utc = None
            self.backoff.reset()
        elif self.last_message_at is None:
            self.backoff.reset()
        self.last_message_at, self.last_message_utc = now, now_utc
        try:
            self.on_message(raw, now_utc)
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
                    self.disconnected_utc = self._utcnow()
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
