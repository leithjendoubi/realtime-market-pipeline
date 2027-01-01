// What the page says. Every number comes from the verdict or from the stored minute.
import { BPS_SCALE, SCALE, USD_SCALE, abs, dec, gapOf, micros, round, text } from './rules.js';

export const COINS = { 'BTC-USD': 'Bitcoin', 'ETH-USD': 'Ether', 'SOL-USD': 'Solana' };
const MINUS = '\u2212';
const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];

export const dayText = (time) => `${+time.slice(8, 10)} ${MONTHS[+time.slice(5, 7) - 1]} ${time.slice(0, 4)}`;
export const clock = (time) => time.slice(11, 16);

const group = (plain) => plain.replace(/^\d+/, (whole) => whole.replace(/\B(?=(\d{3})+$)/g, ','));
/** A positive value with `scale` decimals, shown with `digits` decimals: 1,234.50 */
export const show = (value, scale, digits) => group(text(round(value, scale, digits), digits));
/** As many decimals as the value has, but at least `least`. */
export function plain(value, least) {
  let digits = least;
  while (round(round(value, SCALE, digits), digits, SCALE) !== value) digits++;
  return show(value, SCALE, digits);
}

/** What someone typed -> { value } or { problem: 'empty' | 'unreadable' | 'big' }. */
export function read(typed) {
  let t = typed.replace(/[$\s]/g, '');
  if (!t) return { problem: 'empty' };
  if (/^[1-9]\d{0,2}(,\d{3})+(\.\d*)?$/.test(t)) t = t.replaceAll(',', '');
  else if (/^[1-9]\d{0,2}(\.\d{3})+,\d*$/.test(t)) t = t.replaceAll('.', '').replace(',', '.');
  else if (/^\d*,\d*$/.test(t)) t = t.replace(',', '.');
  if (!/^(\d+\.?\d{0,10}|\.\d{1,10})$/.test(t)) return { problem: 'unreadable' };
  const value = dec(t.replace(/^\./, '0.').replace(/\.$/, ''));
  if (value === 0n) return { problem: 'empty' };
  return value < dec('10000000') ? { value } : { problem: 'big' };
}

function missing(field, problem, coin) {
  const price = field === 'price';
  const why = {
    empty: price ? `Type what you got for one ${coin}, then check again.` : `Type how much ${coin} you sold, then check again.`,
    unreadable: `We can\u2019t read that as a number. Type it like ${price ? '44,800.00' : '0.5'}, then check again.`,
    big: `This page can only draw numbers below 10,000,000. Type a smaller one, then check again.`,
  }[problem];
  return { lead: 'We still need', big: `the ${field}`, why, sum: '' };
}

function refusal(view) {
  const twoPoints = 'A line needs two points, and we only have yours. ';
  const cant = (why) => ({ lead: 'We', big: 'can\u2019t say', why, sum: '' });
  const count = view.candle?.trade_count;
  switch (view.verdict.reason) {
    case 'feed_gap': {
      const gap = gapOf(view.minute, view.data.gaps);
      const minute = 60_000_000n;
      const again = new Date(Number(((micros(gap.ended_at) + minute - 1n) / minute) * 60_000n)).toISOString();
      return cant(`${twoPoints}Our market feed was down from ${gap.started_at.slice(11, 19)} to ${gap.ended_at.slice(11, 19)}, so any average for ${clock(view.minute)} would be a guess. From ${clock(again)} we can judge again.`);
    }
    case 'no_candle':
      return cant(`${twoPoints}We have no trades from that minute, so there is no market average.`);
    default:
      return cant(`Only ${count} ${count === 1 ? 'trade' : 'trades'} happened in that minute. That is too few for a fair average.`);
  }
}

/** Percent with two decimals, or more when two would contradict the verdict or hide a difference. */
function percent(lossBps, limitBps) {
  const scale = BPS_SCALE + 2;
  const size = abs(lossBps);
  const limit = round(dec(limitBps), SCALE, BPS_SCALE);
  for (let digits = 2; ; digits++) {
    const shown = round(round(size, scale, digits), digits, scale);
    if (digits === scale || (shown > 0n && (lossBps < 0n || shown > limit === size > limit))) return show(size, scale, digits);
  }
}

/** { lead, big, why, sum } for everything the page can be asked. */
export function answer(view) {
  const { problem, verdict, candle, price, quantity, data } = view;
  if (problem) return missing(problem.field, problem.kind, COINS[view.coin]);
  if (verdict.status === 'pending') return { lead: 'It is', big: 'too early', why: 'That minute is not final yet. Check again in two minutes.', sum: '' };
  if (verdict.status === 'unverifiable') return refusal(view);

  const { lossBps, lossUsd } = verdict;
  const vwap = dec(candle.vwap);
  const size = abs(lossUsd);
  let cents = 2; // more only for an amount under one cent
  while (size > 0n && cents < USD_SCALE && round(size, USD_SCALE, cents) === 0n) cents++;
  const usd = show(size, USD_SCALE, cents);

  // The average gets as many decimals as it needs, so the sum checks by hand.
  let digits = 2;
  const byHand = () => round(abs(round(round(vwap, SCALE, digits), digits, SCALE) - price) * quantity, 2 * SCALE, cents);
  while (digits < SCALE && byHand() !== round(size, USD_SCALE, cents)) digits++;
  const terms = [show(vwap, SCALE, digits), plain(price, 2)];
  if (lossUsd < 0n) terms.reverse();
  const sum = `(${terms.join(` ${MINUS} `)}) \u00d7 ${plain(quantity, 0)} = ${usd}`;

  const average = `the market average of $${show(vwap, SCALE, 2)}`;
  const limit = plain(dec(data.limit_bps) / 100n, 2);
  const where = lossBps === 0n ? `the same as ${average}` : `${percent(lossBps, data.limit_bps)}% ${lossBps > 0n ? 'below' : 'above'} ${average}`;
  if (verdict.status === 'bad_price') {
    const proof = verdict.belowMarketLow ? `None of the ${candle.trade_count.toLocaleString('en-US')} trades in that minute was as low.` : `We call anything over ${limit}% a bad price.`;
    return { lead: 'You lost', big: `$${usd}`, why: `Your price was ${where}. ${proof}`, sum, lost: true };
  }
  const whole = lossBps === 0n ? '' : ` On the whole sale that is $${usd} ${lossUsd >= 0n ? `less. We allow up to ${limit}%.` : 'more than average.'}`;
  return { lead: 'Your price was', big: 'fair', why: `It was ${where}.${whole}`, sum };
}

export function howTo(hasAverage, hasLine) {
  if (!hasAverage) return 'A black line starts at the market average, goes through your price and ends at what you gained or lost. Without the average there is no line, so we give no answer.';
  return 'The black line starts at the market average, goes through your price and ends at what you gained or lost. The red part is the loss.' + (hasLine ? ' Drag your price to try another one.' : '');
}
