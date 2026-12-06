# Fixture notes: the M2 parsing contract

Source: `tests/fixtures/coinbase_market_trades.jsonl`, recorded with `make record MIN=10` on
2026-12-06 from 12:09:08 to 12:19:07 UTC (`wss://advanced-trade-ws.coinbase.com`, products
BTC-USD, ETH-USD, SOL-USD, channels `market_trades` + `heartbeats`). 5,413 raw messages, 3.07 MB,
one message per line exactly as received. Every number below comes from analysing that file.

**Rule:** the producer parses only the fields listed here. Anything else is ignored, not guessed.

## Envelope (every message)

```json
{"channel": "...", "timestamp": "2026-12-06T12:09:08.088874265Z", "sequence_num": 0, "events": [ ... ]}
```

| Field | Observed |
|---|---|
| `channel` | `market_trades` (4,812), `heartbeats` (599), `subscriptions` (2) |
| `timestamp` | server send time, RFC 3339 UTC with `Z`, **up to 9 fractional digits** (nanoseconds; trailing zeros trimmed) |
| `sequence_num` | per-connection counter starting at 0, +1 per message across all channels (no gaps in the recording) |
| `events` | always a list with exactly 1 event in this recording; code must still loop over it |

## `subscriptions` (ack, one per subscribe message)

```json
{"channel":"subscriptions", ..., "events":[{"subscriptions":{"heartbeats":["heartbeats"],"market_trades":["BTC-USD","ETH-USD","SOL-USD"]}}]}
```
Informational only; the producer logs it.

## `market_trades`

Event: `{"type": "snapshot" | "update", "trades": [ ... ]}`.

- **There is a `snapshot` on subscribe**: one per product, each with exactly **100 recent trades**
  (3 snapshots in the recording). Its trade ids immediately precede the first `update` ids.
  On a reconnect the snapshot re-sends trades already produced: **the main source of duplicates**,
  handled by the producer's per-product recent-ids cache. After a gap it can also contain trades
  that were missed while disconnected, so snapshot trades are not discarded blindly.
- `update` events: 1–100 trades each (1 trade: 2,131 events; 2: 911; 3: 497; …).
- **Every event holds trades of a single product** (4,812/4,812).
- **Within an event, trades are ordered newest first** (trade id descending in all 2,681
  multi-trade events). Arrival order is therefore not time order; nothing may depend on it.

### Trade object (16,813 trades, one key set only)

```json
{"product_id": "ETH-USD", "trade_id": "861492720", "price": "1404.96", "size": "0.003786",
 "time": "2026-12-06T12:09:08.406464Z", "side": "SELL"}
```

| Field | Type in JSON | Observed format | TradeEvent v1 |
|---|---|---|---|
| `product_id` | string | `BTC-USD`, `ETH-USD`, `SOL-USD` | `product_id` (Kafka key) |
| `trade_id` | **string** of digits | 10 digits (BTC), 9 digits (ETH, SOL) | `trade_id` (kept as string) |
| `price` | **string** decimal | e.g. `45088.5`, `1405`, `60.06`; no exponent, trailing zeros trimmed | `price` (string) |
| `size` | **string** decimal | e.g. `0.17742942`, `0.00000003`; no zero sizes seen | `size` (string) |
| `time` | string | RFC 3339 UTC `Z`, **1–6 fractional digits** (6: 15,280; 5: 1,386; 4: 139; 3: 7; 2: 1) | `event_time` |
| `side` | string | `BUY` (6,213), `SELL` (10,600) only | `side` |

Price ranges in the recording: BTC-USD 45,044.42–45,300.00; ETH-USD 1,403.49–1,413.42;
SOL-USD 60.06–60.55.

### Trade ids

- Per product, ids are integers that **increase with time** and are **contiguous**: the update ids
  span exactly as many values as there are update trades (BTC 12,375; ETH 2,553; SOL 1,585), so no
  trade was skipped in the recording, and none appeared twice (0 duplicate ids).
- Sorting by id never makes `time` go backwards (0 cases per product).
- **Equal timestamps are common** (BTC: 6,392 consecutive trades share a `time` with the previous
  one). open/close therefore need a deterministic tie-break: `(event_time, trade_id)`, comparing
  trade ids numerically (by length, then lexicographically) so it stays correct if the digit count
  grows.
- Because ids only increase, a per-product cache of recent ids is enough for dedupe; ids older than
  the cache window are not expected after a reconnect (the snapshot holds the latest 100).

## `heartbeats`

```json
{"channel":"heartbeats","timestamp":"2026-12-06T12:09:08.263418758Z","sequence_num":7,
 "events":[{"current_time":"2026-12-06 12:09:08.262843964 +0000 UTC m=+86668.269469030","heartbeat_counter":86668}]}
```

- One per second (observed interval 0.99–1.01 s).
- `heartbeat_counter` increases by 1; `current_time` is a Go-formatted string, not RFC 3339: the
  producer does **not** parse it, it only uses the arrival of heartbeats as a liveness signal (no
  message for N seconds ⇒ reconnect).

## Consequences for M2

1. Normalise: one TradeEvent per trade in every `market_trades` event (snapshot and update).
2. `event_time` = trade `time`, normalised to RFC 3339 UTC with 6 fractional digits; `ingest_time`
   = producer clock (UTC) when the message arrived.
3. Validate: required fields, digit-only `trade_id`, decimal-string price/size > 0, `side` ∈
   {BUY, SELL}, product in `PRODUCTS`. Anything else → DLQ with `error_reason`.
4. Dedupe per product on `trade_id` before producing; the snapshot after a reconnect is mostly
   duplicates.
5. Ignore `subscriptions`; use `heartbeats` only for liveness. Unknown channels/event types → log
   and count; they are not trades, so they do not go to the DLQ.
