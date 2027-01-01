// The alignment chart. Floats are fine here: this file only turns numbers into pixels.
//
// Three vertical scales stand at equal distances, and the middle one is half as fine as the outer
// two. So a straight line from the average through the price ends at (price - average).

const MINUS = '\u2212';
const LIMIT_RANGES = [0.02, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 25, 50, 100, 1000, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10];
const FULL = 0.85; // widen the scale when the line would pass this share of the room

/** Where everything stands for a stage of W x H pixels. */
export function frame(W, H) {
  const wide = W >= 800;
  const snug = wide && W < 960;
  const top = wide ? 96 : 60;
  const plate = snug ? 74 : wide ? 84 : W < 350 ? 54 : 62;
  const x1 = snug ? 172 : wide ? 190 : plate + 28;
  const gap = wide ? Math.min(290, (W - x1 - (snug ? 330 : 400)) / 2) : (W - x1 - 36) / 2;
  const level = Math.round(top + (H - top) * 0.4); // losses need the room below
  return { W, H, wide, snug, top, plate, x1, x2: x1 + gap, x3: x1 + 2 * gap, gap, level, down: H - level - 40, up: level - top, roomy: gap - plate >= 62 };
}

/** 2 percent of the average, and more only when the line would leave the chart. */
export function rangeFor(f, base, price) {
  const share = (price - base) / base;
  const room = share < 0 ? f.down : f.up;
  return LIMIT_RANGES.find((r) => (Math.abs(share) / r) * f.down <= room * FULL) ?? LIMIT_RANGES.at(-1);
}

/** Lowest and highest price that the ring can reach on this scale. */
export function reach(f, base, range) {
  return [Math.max(0.01, base * (1 - range * 0.95)), base * (1 + ((range * f.up) / f.down) * 0.95)];
}

/** The next round step (1, 2, 5, 10 and so on) whose ticks are at least `gap` pixels apart. */
function stepFor(k, gap) {
  const raw = gap / k;
  const power = 10 ** Math.floor(Math.log10(raw));
  return [1, 2, 5, 10].map((n) => n * power).find((s) => s >= raw * 0.999);
}

/** A scale number: 45,800 or 12.5k, with the decimals that its step needs. */
function label(value, step) {
  const size = Math.abs(value);
  const [unit, name] = size >= 1e9 ? [1e9, 'bn'] : size >= 1e6 ? [1e6, 'm'] : size >= 1e5 ? [1e3, 'k'] : [1, ''];
  const need = Math.max(0, Math.ceil(-Math.log10(step / unit) - 1e-9));
  const digits = unit === 1 && need ? Math.max(2, need) : need;
  return (size / unit).toLocaleString('en-US', { minimumFractionDigits: digits, maximumFractionDigits: digits }) + name;
}
const moneyLabel = (v, step) => (v === 0 ? '0' : (v > 0 ? '+$' : MINUS + '$') + label(v, step));

/** Ticks and numbers of one scale. `clear(y, x1, x2)` says if a number at that height is free. */
function scale(f, right, zero, k, text, clear, least) {
  const every = stepFor(k, 62);
  const lead = Math.round(every / 10 ** Math.floor(Math.log10(every) + 1e-9));
  const parts = (lead === 2 ? [10, 4, 2] : [10, 5, 2]).find((n) => (every / n) * k >= 6) ?? 1;
  const step = every / parts;
  const roomy = f.wide && !f.snug;
  const long = f.plate * (roomy ? 0.2 : 0.16);
  const textX = right - long - (roomy ? 6 : 4);
  let minor = '';
  let major = '';
  const numbers = [];
  for (let i = Math.ceil((zero - (f.H - f.level) / k) / step); i <= Math.floor((zero + f.up / k) / step); i++) {
    if (i * step < least) continue;
    const y = Math.round((f.level - (i * step - zero) * k) * 2) / 2;
    if (i % parts) {
      minor += `M${right} ${y}h${-(parts === 10 && i % 5 === 0 ? long * 0.8 : f.plate * 0.1)}`;
      continue;
    }
    major += `M${right} ${y}h${-long}`;
    // The zero of the right scale lies on the level line, so its number stands above it.
    const middle = zero === 0 && i === 0 ? y - 13 : y;
    if (y > f.top + 14 && y < f.H - 8 && clear(middle, textX - f.plate * 0.66, textX)) numbers.push({ x: textX, y: middle + 5, text: text(i * step, every) });
  }
  return { minor, major, numbers };
}

const escape = (s) => String(s).replace(/[&<>"]/g, (c) => `&#${c.charCodeAt(0)};`);
const path = (d, cls, width) => (d ? `<path d="${d}" class="${cls}" stroke-width="${width}"/>` : '');
const words = (x, y, text, size, cls = '', anchor = 'start') => `<text x="${x}" y="${y}" class="${cls}"${size ? ` font-size="${size}"` : ''} text-anchor="${anchor}">${escape(text)}</text>`;

/**
 * Draw one state. `m` holds: base (the average, or the anchor when there is none), range,
 * average (null = we have none), price (null = not given), quantity (null = not given),
 * swing (0 = level line, 1 = the answer), limit (0.0025), candle, averageText, priceText.
 * Returns the svg content and the places of the ring and of the end of the line.
 */
export function draw(f, m) {
  const k = f.down / (m.base * m.range);
  const known = m.average !== null;
  const drop = m.price === null ? 0 : (m.base - m.price) * m.swing; // dollars below the level line
  const ringY = f.level + (drop * k) / 2;
  const line = known && m.price !== null && m.quantity !== null;
  const endY = line ? f.level + drop * k : f.level;
  const lineAt = (x) => f.level + ((x - f.x1) / (f.x3 - f.x1)) * (endY - f.level);
  const crossed = (y, from, to, half) => line && y + half > Math.min(lineAt(from), lineAt(to)) && y - half < Math.max(lineAt(from), lineAt(to));
  const onLevel = (y) => line && Math.abs(y - f.level) < 11;

  const always = () => true;
  const free = (y, from, to) => !onLevel(y) && !crossed(y, from, to, 11);
  const scales = [
    known && { right: f.x1, ...scale(f, f.x1, m.base, k, label, always, 0) },
    { right: f.x2, ...scale(f, f.x2, m.base, k / 2, label, free, 0) },
    known && m.quantity !== null && { right: f.x3, ...scale(f, f.x3, 0, k / m.quantity, moneyLabel, (y, a, b) => !crossed(y, a, b, 11), -Infinity) },
  ];
  const small = f.wide ? 15 : f.W < 350 ? 11 : 12.5;
  const note = f.snug ? 15 : f.wide ? 17 : 13;

  // Ticks, numbers and the limit are drawn twice: in ink, and in white inside the red area.
  const limitY = Math.round(f.level + m.base * m.limit * k);
  const hasLimit = !!scales[2] && limitY < f.H;
  const zoneX = f.x3 - f.plate - (f.wide ? 10 : 6);
  const zoneWidth = f.wide ? 68 : 26;
  const marks = (cls) => {
    let out = '';
    for (const s of scales) if (s) out += path(s.minor, cls, 1) + path(s.major, cls, 2) + s.numbers.map((n) => words(n.x, n.y, n.text, small, `number ${cls === 'ink' ? '' : cls}`, 'end')).join('');
    if (hasLimit) {
      out += path(`M${f.x3 - f.plate - (f.roomy ? Math.min(92, f.gap - f.plate - 6) : 0)} ${limitY}H${f.x3}`, cls, 2);
      const zones = [[limitY - 8, 'fair'], [limitY + (f.wide ? 20 : 15), f.wide ? 'bad price' : 'bad']];
      if (f.roomy) for (const [y, text] of zones) if (!crossed(y - 5, zoneX - zoneWidth, zoneX, 10) && y - 14 > f.level) out += words(zoneX, y, text, f.wide ? 17 : 12.5, `number ${cls === 'ink' ? '' : cls}`, 'end');
    }
    return out;
  };

  let svg = '<defs><pattern id="blank" width="10" height="10" patternUnits="userSpaceOnUse" patternTransform="rotate(45)"><rect width="10" height="10" fill="#FFFFFF"/><path d="M0 0V10" stroke="#BCD8CA" stroke-width="5"/></pattern>';
  const wedge = `${f.x1},${f.level} ${f.x3},${f.level} ${f.x3},${endY}`;
  svg += `<clipPath id="wedge"><polygon points="${wedge}"/></clipPath></defs>`;

  // The real trades of the minute: longer where more was traded.
  if (known && m.candle) {
    const { from, step, share } = m.candle.levels;
    const most = f.snug ? 74 : f.wide ? 92 : 22;
    const d = share.map((v, i) => (v ? `M${f.x1 - f.plate} ${(f.level - (+from + (i + 0.5) * +step - m.base) * k).toFixed(1)}h${-Math.max(2, (v / 100) * most).toFixed(1)}` : '')).join('');
    svg += path(d, 'ink trades', Math.max(1, +step * k * 0.68).toFixed(2));
    if (f.wide) {
      const y = f.level + (m.base - +m.candle.low) * k + 28;
      const count = m.candle.trade_count.toLocaleString('en-US');
      const lines = [`${count} trades`, ...(f.snug ? ['in that', 'minute'] : ['in that minute'])];
      svg += lines.map((text, i) => words(f.x1 - f.plate - 10, y + 19 * i, text, 15, '', 'end')).join('');
    }
  }

  [f.x1, f.x2, f.x3].forEach((right, i) => {
    svg += `<rect x="${right - f.plate}" y="${f.top}" width="${f.plate}" height="${f.H - f.top}" ${scales[i] ? 'class="plate"' : 'fill="url(#blank)"'}/>`;
    svg += words(right - f.plate, f.top - 14, ['Market price', 'Your price', 'Gain or loss'][i], f.W < 350 ? 15 : 0, 'head');
  });
  if (hasLimit) svg += `<rect x="${f.x3 - f.plate}" y="${limitY}" width="${f.plate}" height="${f.H - limitY}" class="zone"/>`;
  svg += marks('ink');
  if (line) {
    svg += `<polygon points="${wedge}" class="${drop > 0 ? 'loss' : 'gain'}"/><g clip-path="url(#wedge)" aria-hidden="true">${marks(drop > 0 ? 'in-loss' : 'ink')}</g>`;
    svg += path(`M${f.x1} ${f.level}H${f.x3}`, 'ink', 1.5);
    svg += `<path id="line" d="M${f.x1} ${f.level}L${f.x3} ${endY}" class="ink" stroke-width="4" stroke-linecap="round"/>`;
    const turn = Math.atan2(endY - f.level, f.x3 - f.x1);
    const at = (a, b) => `${(f.x3 + 15 + a * Math.cos(turn) - b * Math.sin(turn)).toFixed(1)} ${(endY + 15 * Math.tan(turn) + a * Math.sin(turn) + b * Math.cos(turn)).toFixed(1)}`;
    svg += `<path d="M${at(0, 0)}L${at(-16, -8)}L${at(-16, 8)}Z" class="solid"/>`;
  }
  svg += `<circle cx="${f.x1}" cy="${f.level}" r="8" class="${known ? 'solid' : 'missing'}"/>`;

  // The two notes stand on the free side of the line.
  if (f.roomy) {
    const fits = (text) => text.length * note * 0.57 <= f.gap - f.plate - 10;
    const leading = note * 1.25;
    const rises = line && ringY < f.level - 12;
    const noteX = f.x1 + (f.wide ? 14 : 8);
    const y = rises ? f.level + 10 + note : f.level - (f.wide ? 14 : 10) - leading;
    svg += words(noteX, y, known ? 'average' : 'no market', note, 'note') + words(noteX, y + leading, known ? m.averageText : 'average', note, 'note');
    if (m.price !== null && fits(m.priceText)) {
      const right = f.x2 - f.plate - (f.wide ? 10 : 6);
      const edge = line ? lineAt(right) : f.level;
      // Level with the ring, but never on the line: under a falling line, over a rising one.
      const base = rises ? Math.min(ringY + note * 0.35, edge - 10) : Math.max(ringY + note * 0.35, edge + note + 6, f.level + note + 8);
      svg += words(right, base.toFixed(1), m.priceText, note, 'note', 'end');
    }
  }
  return { svg, ringY, endY, unit: k / 2 };
}
