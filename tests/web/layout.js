(() => {
  const out = [];
  const box = (e) => e.getBoundingClientRect();
  const say = (e) => `"${e.textContent.trim().slice(0, 30)}"`;
  if (document.documentElement.scrollWidth > innerWidth) out.push('the page scrolls sideways');
  const stage = box(document.getElementById('stage'));
  const texts = [...document.querySelectorAll('#chart > text')];
  const line = document.getElementById('line');
  if (line) {
    const [x1, y1, x2, y2] = line.getAttribute('d').match(/-?[\d.]+/g).map(Number);
    const at = (x) => stage.top + y1 + ((x - stage.left - x1) / (x2 - x1)) * (y2 - y1);
    for (const t of texts.filter((t) => !t.classList.contains('head'))) {
      const b = box(t), left = Math.max(b.left, stage.left + x1), right = Math.min(b.right, stage.left + x2);
      if (left >= right) continue;
      // A box is taller than its digits: 4 px at both ends are empty.
      const top = b.top + 4, bottom = b.bottom - 4, a = at(left), c = at(right);
      if (Math.max(a, c) > top && Math.min(a, c) < bottom) out.push(`the line runs through ${say(t)}`);
    }
  }
  for (const t of texts) {
    const b = box(t);
    if (b.left < stage.left - 0.5 || b.right > stage.right + 0.5) out.push(`${say(t)} is cut off`);
    for (const o of texts) if (o !== t && say(o) !== say(t)) {
      const c = box(o);
      if (b.left < c.right - 1 && c.left < b.right - 1 && b.top + 4 < c.bottom - 4 && c.top + 4 < b.bottom - 4) out.push(`${say(t)} meets ${say(o)}`);
    }
  }
  const plates = [...document.querySelectorAll('#chart > rect:not(.zone)')].map(box);
  for (const t of document.querySelectorAll('#chart > text.note')) for (const p of plates) {
    const b = box(t);
    if (b.left < p.right - 1 && p.left < b.right - 1) out.push(`${say(t)} stands on a scale`);
  }
  const answer = box(document.getElementById('answer')), how = box(document.getElementById('how'));
  if (answer.top < how.bottom && how.top < answer.bottom) out.push('the answer meets the explanation');
  for (const id of ['lead', 'big', 'why', 'sum', 'note']) {
    const e = document.getElementById(id), b = box(e);
    if (e.hidden || !e.textContent.trim()) continue;
    if (b.right > innerWidth - 10 || b.left < 10) out.push(`${id} is cut off at the side`);
    if (document.body.classList.contains('wide') && b.bottom > stage.bottom) out.push(`${id} is cut off below`);
  }
  return [...new Set(out)];
})()
