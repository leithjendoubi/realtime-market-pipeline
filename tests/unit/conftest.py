from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "coinbase_market_trades.jsonl"
PRODUCTS = ("BTC-USD", "ETH-USD", "SOL-USD")


@dataclass
class Sent:
    topic: str
    key: bytes | None
    value: bytes
    headers: dict[str, bytes]

    @property
    def json(self) -> Any:
        return json.loads(self.value)


@dataclass
class FakeSink:
    """In-memory stand-in for confluent_kafka.Producer; acks everything on poll/flush."""

    sent: list[Sent] = field(default_factory=list)
    _pending: list[tuple[Callable[[Any, Any], None] | None, Sent]] = field(default_factory=list)
    fail_with: object | None = None

    def produce(self, topic, value, key=None, headers=None, on_delivery=None) -> None:
        msg = Sent(topic, key, value, dict(headers or []))
        self.sent.append(msg)
        self._pending.append((on_delivery, msg))

    def poll(self, timeout: float = 0) -> int:
        pending, self._pending = self._pending, []
        for cb, msg in pending:
            if cb:
                cb(self.fail_with, msg)
        return len(pending)

    def flush(self, timeout: float = -1) -> int:
        self.poll()
        return 0

    def on(self, topic: str) -> list[Sent]:
        return [m for m in self.sent if m.topic == topic]


@pytest.fixture(scope="session")
def fixture_lines() -> list[str]:
    return FIXTURE.read_text(encoding="utf-8").splitlines()


@pytest.fixture
def fake_sink() -> FakeSink:
    return FakeSink()
