// The verdict rule of treasury/rules.py (ADR-008) for the browser. tests/web compares both.
// Exact decimals: a number is a BigInt with a fixed count of decimals. No floats in this file.

export const SCALE = 10; // decimals of a price, an amount and an average, like DECIMAL(38,10)
export const BPS_SCALE = 4;
export const USD_SCALE = 8;

const ten = (n) => 10n ** BigInt(n);
export const abs = (v) => (v < 0n ? -v : v);

/** "44800.5" -> 448005000000000n */
export function dec(text) {
  const m = /^(-?)(\d+)(?:\.(\d{1,10}))?$/.exec(text);
  if (!m) throw new Error(`not a decimal: ${text}`);
  const value = BigInt(m[2] + (m[3] ?? '').padEnd(SCALE, '0'));
  return m[1] ? -value : value;
}

/** a / b for b > 0, rounded half away from zero: ROUND_HALF_UP of Python's decimal. */
export function divide(a, b) {
  const q = (2n * abs(a) + b) / (2n * b);
  return a < 0n ? -q : q;
}

/** Round a value with `from` decimals to `to` decimals. */
export function round(value, from, to) {
  return to >= from ? value * ten(to - from) : divide(value, ten(from - to));
}

/** Decimal text of a value with `scale` decimals. */
export function text(value, scale) {
  const digits = abs(value).toString().padStart(scale + 1, '0');
  const cut = digits.length - scale;
  return (value < 0n ? '-' : '') + digits.slice(0, cut) + (scale ? '.' + digits.slice(cut) : '');
}

/** UTC timestamp -> microseconds since 1970. */
export function micros(time) {
  const [, seconds, fraction = ''] = /^(.{19})(?:\.(\d{1,6}))?Z$/.exec(time);
  return BigInt(Date.parse(seconds + 'Z')) * 1000n + BigInt(fraction.padEnd(6, '0'));
}

const MINUTE = 60_000_000n;

/** The first gap that shares time with the minute. Touching only its edge does not count. */
export function gapOf(minute, gaps) {
  const start = micros(minute);
  return gaps.find((g) => micros(g.started_at) < start + MINUTE && micros(g.ended_at) > start);
}

/** False while trades of the minute can still arrive (ADR-004). Ask this before judge(). */
export const isFinal = (minute, finalUntil) => micros(minute) + MINUTE <= micros(finalUntil);

/** First match wins: feed_gap, no_candle, thin_market, bad_price, fair. */
export function judge(sale, candle, gaps, limitBps, minTrades) {
  const refuse = (reason) => ({ status: 'unverifiable', reason, lossBps: null, lossUsd: null });
  if (gapOf(sale.minute, gaps)) return refuse('feed_gap');
  if (!candle) return refuse('no_candle');
  if (candle.trade_count < minTrades) return refuse('thin_market');
  const vwap = dec(candle.vwap);
  const perCoin = vwap - sale.price;
  const lossBps = divide(perCoin * 10_000n * ten(BPS_SCALE), vwap);
  const lossUsd = round(perCoin * sale.quantity, 2 * SCALE, USD_SCALE);
  // The rounded value is compared, so the number on the page explains its own status.
  const bad = lossBps * ten(SCALE - BPS_SCALE) > dec(limitBps);
  return {
    status: bad ? 'bad_price' : 'fair',
    reason: null,
    lossBps,
    lossUsd,
    belowMarketLow: sale.price < dec(candle.low),
  };
}
