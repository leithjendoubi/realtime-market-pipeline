# ADR-009: Feed gaps are published before the trades that follow them

**Status:** accepted · 2026-12-28

## Context
When the market feed is interrupted, the candles around the interruption are incomplete but look normal.
A sale in such a minute must be `unverifiable`, so the checker has to know about the gap **before** it
judges the minute. Until now a gap was only a log line and a metric in the producer.

## Decision
A new topic `market.feed_gaps.v1` (FeedGap v1) and two rules that work together:

**Producer: gap first, then trades.** On the first message after an interruption, the producer publishes
the gap and waits for Kafka to acknowledge it, *before* it handles that message. If there is no
acknowledgement within 30 s, the message is not handled: the connection is dropped, the gap stays open,
and the next attempt reports a longer one.

**Checker: cutoff first, then gaps.** Each cycle reads the final-minute cutoff, then
`market.feed_gaps.v1` up to its current end offset, then judges with that same cutoff.

*Why this is enough.* If a minute is final at the cutoff, a trade at least 30 s after its end was already
in `candles_1m` when the cutoff was read. If a gap in that minute had ended before that trade, the gap was
acknowledged by Kafka before the trade was even produced, so the read that follows finds it. Reading the
two in the other order would leave a window in which the gap is missed.

**What counts as a gap**

| Cause | From | To |
|---|---|---|
| `reconnect` | last message before the connection was lost, or before a silence longer than `WS_STALE_AFTER_S` | first message after it |
| `restart` | newest `ingest_time` on `market.trades.v1`, ignoring injected `drill-` trades | first message of the new process |

The silence rule is needed for a frozen process or a sleeping laptop. After waking up, messages that were
buffered before the freeze can arrive before the dead connection is noticed; without the rule they would
move the start of the gap to the end of the outage.

The two timestamps use the wall clock (UTC), because they are compared with minutes. The existing metric
`producer_last_gap_seconds` and the log field `gap_s` keep using the monotonic clock.

## Consequences
- A gap applies to all products: they share one connection.
- Overlapping gaps are possible, for example after a retry. They are harmless, because only "does any gap
  touch this minute" is asked.
- `ops.feed_gaps` is written by the checker. It reads the topic from the start after every restart and
  inserts `ON CONFLICT DO NOTHING`.

**Known limitations**
- If the warm-up cannot read `market.trades.v1`, or retention has removed every trade, the start of the
  restart gap is unknown. The producer logs `event=gap_unknown` and no gap is recorded.
- On the very first start the topic is empty and there is no gap, although the first minute is incomplete.
- Gap times come from the local clock, trade times from the exchange. A trade executed just before a
  minute ends and lost in a gap that starts just after it is not covered.
- A trade that Kafka finally fails to accept is counted in `producer_delivery_errors_total`, but is not
  recorded as a gap. Trades dropped by the 30 s watermark are not gaps either.
