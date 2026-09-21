const assert = require('node:assert/strict');
const { test } = require('node:test');
const M = require('../app/static/portfolio-model.js');
const portfolio = { holdings:[
  { asset_class:'core_equity', weight_pct:37 }, { asset_class:'equity', weight_pct:44.2 },
  { asset_class:'crypto', weight_pct:6 }, { asset_class:'long_bonds', weight_pct:5.5 },
], employer:{ vested_usd:1000000 } };
const near = (a, b) => assert.ok(Math.abs(a - b) < 1e-8, `${a} != ${b}`);
test('remainder is not silently treated as confirmed cash', () => {
  const weights = M.allocation(portfolio);
  near(weights.remainder, 7.3); assert.equal(weights.cash, 0);
  near(Object.values(weights).reduce((a, b) => a + b, 0), 100);
});
test('core trim is in portfolio percentage points', () => {
  const result = M.shockResult(portfolio, M.presetShocks('ai'), 7);
  near(result.contributions[0].weightAfter, 30);
  near(result.difference, 2.45);
});
test('less exposure gives up upside in a rally', () => {
  near(M.shockResult(portfolio, M.presetShocks('recovery'), 7).difference, -1.75);
});
test('full cash leaves no investment stock exposure and does not include RSUs', () => {
  const result = M.shockResult(portfolio, M.presetShocks('ai'), 0, true);
  near(result.proposed, 0);
  near(result.contributions.find(row => row.key === 'cash').weightAfter, 100);
});
test('core trim is bounded and values are not mutated', () => {
  const before = JSON.stringify(portfolio);
  near(M.shockResult(portfolio, M.presetShocks('ai'), 80).contributions[0].weightAfter, 0);
  near(M.shockResult(portfolio, M.presetShocks('ai'), -10).difference, 0);
  assert.equal(JSON.stringify(portfolio), before);
});
test('nulls and empty strings are not financial values', () => {
  for (const value of [null, undefined, '', '0', false, NaN, Infinity]) assert.equal(M.isNumber(value), false);
  assert.equal(M.isNumber(0), true);
});
