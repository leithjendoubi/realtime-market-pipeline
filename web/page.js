// Did you get a fair price? One sale, one recorded minute, one line across three scales.
import { SCALE, dec, divide, isFinal, judge, text } from './rules.js';
import { COINS, answer, clock, dayText, howTo, plain, read, show } from './words.js';
import { draw, frame, rangeFor, reach } from './chart.js';

const $ = (id) => document.getElementById(id);
const el = Object.fromEntries(['side', 'sale', 'amount', 'coin', 'price', 'day', 'time', 'spoken', 'answer', 'lead', 'big', 'why', 'sum', 'note', 'stage', 'chart', 'ring', 'how', 'foot'].map((id) => [id, $(id)]));
const float = (value) => Number(value) / 10 ** SCALE;
const ANSWER = 78; // px, the largest size of the answer
const FIRST = { coin: 'BTC-USD', minute: '2026-12-06T12:18:00Z' }; // the invented example sale

let data; // minutes.json
// `price` and `quantity` are exact decimals, or null while `problem` names the field to fix.
const state = { ...FIRST, quantity: null, price: null, problem: null, anchor: null, swing: 1, held: null };
let scaleNow; // what the last drawing used: { f, base, range, unit }
let frameId = 0;

const minuteNow = () => data.minutes.find((m) => m.start === state.minute);

function verdictNow() {
  if (state.problem) return null;
  if (!isFinal(state.minute, data.final_until)) return { status: 'pending' };
  return judge({ minute: state.minute, price: state.price, quantity: state.quantity }, minuteNow().candles[state.coin], data.gaps, data.limit_bps, data.min_trades);
}

/** The candle, if the rule lets us use it. It does not depend on the price. */
function usableCandle() {
  const candle = minuteNow().candles[state.coin];
  if (!candle || !isFinal(state.minute, data.final_until)) return null;
  const probe = judge({ minute: state.minute, price: 1n, quantity: 1n }, candle, data.gaps, data.limit_bps, data.min_trades);
  return probe.status === 'unverifiable' ? null : candle;
}

function commit() {
  const typed = { amount: read(el.amount.value), price: read(el.price.value) };
  state.quantity = typed.amount.value ?? null;
  state.price = typed.price.value ?? null;
  const field = ['amount', 'price'].find((name) => typed[name].problem);
  state.problem = field ? { field, kind: typed[field].problem } : null;
  for (const name of ['amount', 'price']) el[name].toggleAttribute('aria-invalid', !!typed[name].problem);
  if (state.quantity) el.amount.value = plain(state.quantity, 0);
  if (state.price) el.price.value = '$' + plain(state.price, 2);
  state.minute = el.time.value;
  state.coin = el.coin.value;
}

function setPrice(value) {
  state.price = value < dec('0.01') ? dec('0.01') : value;
  if (state.problem?.field === 'price') state.problem = null;
  el.price.value = '$' + plain(state.price, 2);
}

// ---------------------------------------------------------------- drawing

/** The answer stands at the end of the line on a wide chart, and above the chart on a narrow one. */
function place(wide) {
  if (el.stage.classList.contains('wide') === wide && el.answer.dataset.placed) return;
  el.answer.dataset.placed = 'yes';
  document.body.classList.toggle('wide', wide);
  el.stage.classList.toggle('wide', wide);
  if (wide) {
    el.stage.append(el.answer, el.how);
    el.side.append(el.note);
  } else {
    el.side.append(el.answer);
    el.foot.append(el.how, el.note);
    el.answer.style.top = '';
  }
}

function fitFields() {
  for (const [input, least] of [[el.amount, 3], [el.price, 6.4]]) input.style.width = `${Math.max(least, input.value.length * 0.52 + 1.2)}em`;
}

function render() {
  const f = frame(el.stage.clientWidth, el.stage.clientHeight);
  if (!f.W || !f.H) return;
  place(f.wide);
  const candle = usableCandle();
  const price = state.price === null ? null : float(state.price);
  const average = candle ? float(dec(candle.vwap)) : null;
  if (average !== null) state.anchor = null;
  else if (price !== null && !state.held) {
    // Without an average the scale stands around the price, and stays while the ring moves on it.
    const [low, high] = state.anchor ? reach(f, state.anchor, 0.02) : [1, 0];
    if (price < low || price > high) state.anchor = price;
  }
  const base = average ?? state.anchor ?? 100;
  const range = state.held?.range ?? (price === null ? 0.02 : rangeFor(f, base, price));

  const say = answer({ ...state, verdict: verdictNow(), candle: minuteNow().candles[state.coin], data });
  const near = (value) => '$' + show(value, SCALE, !f.wide && float(value) >= 1000 ? 0 : 2);
  const drawn = draw(f, {
    base, range, average, price, candle,
    quantity: state.quantity === null ? null : float(state.quantity),
    swing: state.swing,
    limit: float(dec(data.limit_bps)) / 10_000,
    averageText: candle ? near(dec(candle.vwap)) : '',
    priceText: price === null ? '' : near(state.price),
  });
  scaleNow = { f, base, range, unit: drawn.unit };

  el.chart.setAttribute('width', f.W);
  el.chart.setAttribute('height', f.H);
  el.chart.innerHTML = drawn.svg;
  const hasLine = average !== null && !state.problem;
  el.chart.setAttribute('aria-label', hasLine
    ? `Chart with three scales. A line starts at the market average of $${show(dec(candle.vwap), SCALE, 2)} and goes through your price of $${plain(state.price, 2)}. ${say.lead} ${say.big}.`
    : 'Chart with three scales and no line, because one of its points is missing.');

  el.ring.hidden = price === null;
  if (price !== null) {
    const [low, high] = reach(f, base, range);
    el.ring.style.left = `${f.x2}px`;
    el.ring.style.top = `${drawn.ringY}px`;
    el.ring.setAttribute('aria-valuemin', Math.min(low, price).toFixed(2));
    el.ring.setAttribute('aria-valuemax', Math.max(high, price).toFixed(2));
    el.ring.setAttribute('aria-valuenow', text(state.price, SCALE));
    el.ring.setAttribute('aria-valuetext', '$' + plain(state.price, 2));
  }

  el.lead.textContent = say.lead;
  el.big.textContent = say.big;
  el.big.classList.toggle('lost', !!say.lost);
  el.why.textContent = say.why;
  el.sum.textContent = say.sum;
  el.sum.hidden = !say.sum;
  el.how.querySelector('p').textContent = howTo(average !== null, hasLine);
  el.stage.style.setProperty('--x', `${f.x3 + 40}px`);
  el.big.style.fontSize = `${ANSWER}px`;
  const room = f.wide ? el.answer.clientWidth : el.side.clientWidth - 2 * parseFloat(getComputedStyle(el.side).paddingRight);
  if (el.big.offsetWidth > room) el.big.style.fontSize = `${Math.floor((ANSWER * room) / el.big.offsetWidth)}px`;
  if (f.wide) {
    const highest = el.how.offsetTop + el.how.offsetHeight + 24;
    const lowest = f.H - el.answer.offsetHeight - 24;
    el.answer.style.top = `${Math.round(Math.max(highest, Math.min(lowest, drawn.endY - 70)))}px`;
  }
  fitFields();
  return say;
}

// ---------------------------------------------------------------- the one movement

function settle() {
  cancelAnimationFrame(frameId);
  state.swing = 1;
}

function swing() {
  settle();
  if (matchMedia('(prefers-reduced-motion: reduce)').matches) return render();
  const start = performance.now();
  const step = (now) => {
    const t = Math.max(0, Math.min(1, (now - start) / 1000));
    state.swing = t < 1 ? 1 - Math.exp(-6 * t) * Math.cos(9 * t) : 1;
    render();
    if (t < 1) frameId = requestAnimationFrame(step);
  };
  state.swing = 0;
  frameId = requestAnimationFrame(step);
  return render();
}

function announce(say) {
  el.spoken.textContent = '';
  // A new text node after a pause is read out even when the answer is the same as before.
  setTimeout(() => { el.spoken.textContent = `${say.lead} ${say.big}. ${say.why}`; }, 50);
}

// ---------------------------------------------------------------- the sentence

function fillTimes(day, wanted) {
  const minutes = data.minutes.filter((m) => dayText(m.start) === day);
  el.time.replaceChildren(...minutes.map((m) => new Option(clock(m.start), m.start)));
  const same = minutes.find((m) => m.start === wanted || clock(m.start) === clock(wanted));
  el.time.value = (same ?? minutes[0]).start;
}

function changed() {
  settle();
  state.anchor = null;
  commit();
  render();
}

el.sale.addEventListener('submit', (event) => {
  event.preventDefault();
  changed();
  const say = state.problem ? render() : swing();
  announce(say);
  if (state.problem) el[state.problem.field].focus();
});
for (const input of [el.amount, el.price]) {
  input.addEventListener('input', fitFields);
  input.addEventListener('change', changed);
}
el.time.addEventListener('change', changed);
el.day.addEventListener('change', () => {
  fillTimes(el.day.value, state.minute);
  changed();
});
el.coin.addEventListener('change', () => {
  // Another coin has another price level: keep the distance to the average, not the number.
  const both = [minuteNow(), ...data.minutes.toReversed()].find((m) => m.candles[state.coin] && m.candles[el.coin.value]);
  const typed = read(el.price.value).value;
  if (both && typed) {
    const cents = divide(typed * dec(both.candles[el.coin.value].vwap), dec(both.candles[state.coin].vwap) * 10n ** BigInt(SCALE - 2));
    setPrice(cents * 10n ** BigInt(SCALE - 2));
  }
  changed();
});

// ---------------------------------------------------------------- the ring

/** A round distance that suits the price: $10 for Bitcoin, $0.10 for Ether, $0.01 for Solana. */
const grain = (base) => Math.max(0.01, 10 ** Math.floor(Math.log10(base * 0.0005)));
const exact = (value, step) => dec((Math.round(value / step) * step).toFixed(2));

el.ring.addEventListener('pointerdown', (event) => {
  if (event.button) return;
  settle();
  render();
  el.ring.setPointerCapture(event.pointerId);
  state.held = { y: event.clientY, price: float(state.price), ...scaleNow };
});
el.ring.addEventListener('pointermove', (event) => {
  const held = state.held;
  if (!held || event.clientY === held.last) return;
  held.last = event.clientY;
  const [low, high] = reach(held.f, held.base, held.range);
  const wanted = held.price - (event.clientY - held.y) / held.unit;
  setPrice(exact(Math.max(low, Math.min(high, wanted)), grain(held.base)));
  render();
});
el.ring.addEventListener('lostpointercapture', () => {
  const moved = state.held?.last !== undefined;
  state.held = null;
  const say = render();
  if (moved) announce(say);
});
let pause = 0;
el.ring.addEventListener('keydown', (event) => {
  const steps = { ArrowUp: 1, ArrowRight: 1, ArrowDown: -1, ArrowLeft: -1, PageUp: 10, PageDown: -10 }[event.key];
  const end = { Home: 0, End: 1 }[event.key];
  if (steps === undefined && end === undefined) return;
  event.preventDefault();
  settle();
  state.held = null;
  const { f, base, range } = scaleNow;
  const step = grain(base);
  setPrice(steps ? state.price + BigInt(steps) * dec(step.toFixed(2)) : exact(reach(f, base, range)[end], step));
  const say = render();
  clearTimeout(pause);
  pause = setTimeout(() => announce(say), 700);
});

// ---------------------------------------------------------------- start

async function start() {
  const response = await fetch('minutes.json');
  if (!response.ok) throw new Error(`minutes.json: ${response.status}`);
  data = await response.json();
  el.coin.replaceChildren(...Object.entries(COINS).map(([id, name]) => new Option(name, id)));
  el.day.replaceChildren(...[...new Set(data.minutes.map((m) => dayText(m.start)))].map((day) => new Option(day)));
  const first = data.minutes.find((m) => m.start === FIRST.minute) ?? data.minutes[0];
  el.day.value = dayText(first.start);
  fillTimes(el.day.value, first.start);
  await document.fonts.ready;
  commit();
  render();
  new ResizeObserver(() => data && render()).observe(el.stage);
  document.fonts.addEventListener('loadingdone', () => render());
}

start().catch((error) => {
  console.error(error);
  el.stage.hidden = true;
  el.lead.textContent = 'We';
  el.big.textContent = 'can\u2019t load';
  el.why.textContent = 'The stored market data did not arrive. Reload the page to try again.';
});
