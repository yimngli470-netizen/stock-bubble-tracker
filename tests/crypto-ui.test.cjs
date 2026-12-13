const {test} = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const html = fs.readFileSync(require('node:path').join(__dirname, '../app/static/market.html'), 'utf8');
const script = html.match(/<script>([\s\S]+?)<\/script>/)[1];
const tick = () => new Promise(resolve => setImmediate(resolve));

const cross = {
  date: '2026-12-12', close: 105, ma_n: 120, ma_value: 100,
  regime: 'LONG', overlay_weight_pct: 65, position_at_close: 'CASH', position_weight_pct: 53,
  execution_close: '2026-12-13', first_return_close: '2026-12-14',
};

async function page(row, history = []) {
  const elements = {};
  const charts = {};
  class Chart {
    static register() {}
    constructor(canvas, config) { charts[canvas.id] = config.data; }
    destroy() {}
  }
  const context = {
    document: {
      querySelectorAll: () => [],
      getElementById: id => elements[id] ??= {
        id, addEventListener() {}, parentElement: {}, replaceChildren() { this.innerHTML = ''; },
      },
    },
    location: {hash: '#crypto'}, window: {Chart, addEventListener() {}}, Chart,
    setInterval() {}, console: {error() {}},
    fetch: async url => ({ok: true, json: async () => {
      if (url === '/crypto') return {'BTC-USD': row, 'ETH-USD': null};
      if (history instanceof Error) throw history;
      return history;
    }}),
  };
  vm.runInNewContext(script, context);
  await tick();
  return {elements, charts, context};
}

test('last position, next-close target and first return have separate dates', async () => {
  const {elements, charts} = await page(cross, [
    {...cross, date: '2026-12-10', ma_n: null},
    {...cross, date: '2026-12-11', regime: 'CASH'}, cross,
    {...cross, date: '2026-12-13', regime: 'CASH'},
  ]);
  const cards = elements.cards.innerHTML;
  assert.match(cards, /Model position after close.*2026-12-12.*\s+<dd>CASH · 0%/);
  assert.match(cards, /Signal target at next close.*2026-12-13.*\s+<dd>LONG · 65.0%/);
  assert.match(cards, /First return using this target ends 2026-12-14/);
  assert.match(cards, /Last signal change on 2026-12-12/);
  assert.match(cards, /Two August backtests/);
  assert.doesNotMatch(cards, /Delayed data|53%|act at the next|undefined/);
  assert.deepEqual([...charts['chart-crypto-BTC-USD'].datasets[1].data], [null, 100, 100]);
});

test('delayed or partial data stays visible with explicit limitations', async () => {
  const {elements} = await page({...cross, stale: true, expected_date: '2026-12-13',
    position_at_close: null, overlay_weight_pct: null, vol_20_pct: null}, new Error('History down'));
  assert.match(elements.cards.innerHTML, /Delayed data. Expected the 2026-12-13 UTC close/);
  assert.match(elements.cards.innerHTML, /<dd>Unavailable<\/dd>/);
  assert.match(elements.cards.innerHTML, /LONG · Weight unavailable/);
  assert.doesNotMatch(elements.cards.innerHTML, /Last signal change|NaN|undefined/);
});

test('a failed refresh clears the old signal', async () => {
  const {context, elements} = await page(cross);
  assert.match(elements.cards.innerHTML, /Signal · LONG/);
  context.fetch = async () => ({ok: false});
  await context.render();
  assert.equal(elements.cards.innerHTML, '');
  assert.match(elements.status.textContent, /temporarily unavailable/);
});
