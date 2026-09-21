(function (root) {
  "use strict";
  const classes = {
    core_equity: { label: "QQQ + SPY core", color: "#087e6c" },
    equity: { label: "Other equities", color: "#5089b5" },
    crypto: { label: "BTC + ETH / crypto", color: "#bb7f27" },
    long_bonds: { label: "Long-duration bonds", color: "#9682aa" },
    cash: { label: "Confirmed cash", color: "#758479" },
    gold: { label: "Gold", color: "#c7aa38" },
    other: { label: "Other assets", color: "#b1667a" },
    remainder: { label: "Unreconciled balance", color: "#c9d0cc" },
  };
  const isNumber = value => typeof value === "number" && Number.isFinite(value);
  function allocation(portfolio) {
    const weights = Object.fromEntries(Object.keys(classes).map(key => [key, 0]));
    for (const holding of portfolio.holdings) weights[holding.asset_class] += holding.weight_pct;
    weights.remainder = Math.max(0, 100 - portfolio.holdings.reduce((sum, holding) => sum + holding.weight_pct, 0));
    return weights;
  }
  function shockResult(portfolio, shocks, coreTrim = 0, allCash = false) {
    const before = allocation(portfolio);
    const after = { ...before };
    const trim = Math.max(0, Math.min(before.core_equity, coreTrim));
    after.core_equity -= trim;
    after.cash += trim;
    if (allCash) for (const key of Object.keys(after)) after[key] = key === "cash" ? 100 : 0;
    const contributions = Object.keys(classes).map(key => ({ key,
      before: before[key] * shocks[key] / 100, after: after[key] * shocks[key] / 100,
      weightBefore: before[key], weightAfter: after[key],
    }));
    const current = contributions.reduce((sum, row) => sum + row.before, 0);
    const proposed = contributions.reduce((sum, row) => sum + row.after, 0);
    return { current, proposed, difference: proposed - current, contributions };
  }
  const presets = {
    ai: { label: "AI repricing", shocks: [-35, -45, -50, -10, 0, -10, -35, 0] },
    recession: { label: "Recession", shocks: [-30, -40, -55, 15, 0, 5, -30, 0] },
    inflation: { label: "Inflation / rate shock", shocks: [-20, -25, -35, -20, 0, 10, -25, 0] },
    recovery: { label: "Strong recovery", shocks: [25, 30, 45, -5, 0, 5, 20, 0] },
  };
  function presetShocks(key) { return Object.fromEntries(Object.keys(classes).map((asset, i) => [asset, presets[key].shocks[i]])); }
  const api = { classes, isNumber, allocation, shockResult, presets, presetShocks };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  else root.PortfolioMath = api;
})(typeof window !== "undefined" ? window : globalThis);
