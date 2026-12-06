import asyncio
import json
import random

import pytest

from producer.ws_client import Backoff, WsClient, subscribe_messages

pytestmark = pytest.mark.unit


# ---------------------------------------------------------------- backoff
def test_backoff_stays_within_bounds() -> None:
    b = Backoff(base_s=1.0, cap_s=60.0, rng=random.Random(42))
    delays = [b.next_delay() for _ in range(50)]
    for n, d in enumerate(delays):
        ceiling = min(60.0, 2.0**n)
        assert ceiling / 2 <= d <= ceiling
    assert max(delays) <= 60.0
    assert min(delays[10:]) >= 30.0  # capped: always at least half the cap


def test_backoff_reset_starts_over() -> None:
    b = Backoff(base_s=1.0, cap_s=60.0, rng=random.Random(1))
    for _ in range(8):
        b.next_delay()
    b.reset()
    assert b.next_delay() <= 1.0


def test_subscribe_messages_match_spec() -> None:
    msgs = [json.loads(m) for m in subscribe_messages(["BTC-USD", "ETH-USD"])]
    assert msgs == [
        {"type": "subscribe", "product_ids": ["BTC-USD", "ETH-USD"], "channel": "market_trades"},
        {"type": "subscribe", "product_ids": ["BTC-USD", "ETH-USD"], "channel": "heartbeats"},
    ]


# ---------------------------------------------------------------- reconnect behaviour
class FakeWs:
    def __init__(self, script: list[object]) -> None:
        self.script = list(script)
        self.sent: list[str] = []

    async def send(self, msg: str) -> None:
        self.sent.append(msg)

    async def recv(self) -> object:
        if not self.script:
            raise ConnectionError("closed by server")
        item = self.script.pop(0)
        if isinstance(item, BaseException):
            raise item
        if item == "STALL":
            await asyncio.sleep(10)
        return item


class FakeConnect:
    """websockets.connect stand-in: each call returns the next scripted connection."""

    def __init__(self, sessions: list[object]) -> None:
        self.sessions = list(sessions)
        self.made: list[FakeWs] = []

    def __call__(self, url: str, **kwargs: object) -> "FakeConnect._Ctx":
        return FakeConnect._Ctx(self, self.sessions.pop(0))

    class _Ctx:
        def __init__(self, parent: "FakeConnect", session: object) -> None:
            self.parent, self.session = parent, session

        async def __aenter__(self) -> FakeWs:
            if isinstance(self.session, BaseException):
                raise self.session
            ws = FakeWs(self.session)  # type: ignore[arg-type]
            self.parent.made.append(ws)
            return ws

        async def __aexit__(self, *exc: object) -> None:
            return None


def _run(client: WsClient, n: int) -> None:
    asyncio.run(client.run(max_connections=n))


def test_reconnects_resubscribes_and_measures_gap() -> None:
    clock = [0.0]
    received: list[object] = []
    sleeps: list[float] = []

    async def fake_sleep(s: float) -> None:
        sleeps.append(s)
        clock[0] += s

    def on_message(raw, _ts) -> None:
        received.append(raw)
        clock[0] += 1.0

    connect = FakeConnect([["a", "b"], OSError("dns"), ["c"]])
    client = WsClient(
        "wss://x",
        ["BTC-USD"],
        on_message,
        connect=connect,
        backoff=Backoff(1.0, 60.0, random.Random(0)),
        clock=lambda: clock[0],
        sleep=fake_sleep,
    )
    _run(client, 3)
    assert received == ["a", "b", "c"]
    # every successful connection subscribed again to both channels
    assert [len(ws.sent) for ws in connect.made] == [2, 2]
    assert client.connections == 2
    # gap = last message before the drop -> first message after it, including both backoffs
    assert len(client.gaps) == 1
    assert client.gaps[0] == pytest.approx(1.0 + sum(sleeps[:2]))
    assert len(sleeps) == 3


def test_silent_stall_triggers_reconnect() -> None:
    async def no_sleep(_s: float) -> None:
        return None

    connect = FakeConnect([["x", "STALL"], ["y"]])
    got: list[object] = []
    client = WsClient(
        "wss://x",
        ["BTC-USD"],
        lambda raw, _t: got.append(raw),
        stale_after_s=0.05,
        connect=connect,
        sleep=no_sleep,
    )
    _run(client, 2)
    assert got == ["x", "y"]
    assert client.connections == 2


def test_handler_exception_does_not_drop_connection() -> None:
    async def no_sleep(_s: float) -> None:
        return None

    calls: list[object] = []

    def bad_handler(raw, _t) -> None:
        calls.append(raw)
        raise ValueError("boom")

    connect = FakeConnect([["a", "b", "c"]])
    client = WsClient("wss://x", ["BTC-USD"], bad_handler, connect=connect, sleep=no_sleep)
    _run(client, 1)
    assert calls == ["a", "b", "c"]
    assert client.connections == 1
