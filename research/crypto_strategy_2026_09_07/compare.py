"""Reproduce the protocol using cached public price data. Python 3.9+, numpy, pandas."""
import json
import hashlib
from pathlib import Path
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent
DATA = ROOT / 'data'
END = '2026-09-06'
START = '2021-01-01'
COST = .002


def load(asset):
    raw = DATA / f'yahoo_{asset}_daily.json'
    result = json.loads(raw.read_text())['chart']['result'][0]
    assert result['meta']['dataGranularity'] == '1d'
    df = pd.DataFrame(result['indicators']['quote'][0], index=pd.to_datetime(result['timestamp'], unit='s', utc=True).tz_localize(None).normalize())
    df = df.loc[:END]
    assert df.index.is_unique and df.index.is_monotonic_increasing
    assert len(pd.date_range(df.index.min(), df.index.max()).difference(df.index)) == 0
    assert df[['open', 'high', 'low', 'close', 'volume']].notna().all().all()
    assert (df[['open', 'high', 'low', 'close']] > 0).all().all()
    assert ((df.high >= df[['open', 'close', 'low']].max(axis=1)) & (df.low <= df[['open', 'close', 'high']].min(axis=1))).all()
    site = pd.DataFrame(json.loads((DATA / f'site_{asset}.json').read_text()))
    site.index = pd.to_datetime(site.date)
    overlap = df.close.to_frame('yahoo').join(site.close.rename('site')).dropna()
    audit = dict(start=str(df.index.min().date()), end=str(df.index.max().date()), rows=len(df), sha256=hashlib.sha256(raw.read_bytes()).hexdigest(), overlap=len(overlap), max_site_close_difference=float((overlap.yahoo-overlap.site).abs().max()))
    df.to_csv(DATA / f'{asset}_daily.csv', index_label='date')
    return df, audit


def state_rule(enter, leave):
    out = np.zeros(len(enter))
    state = 0.
    for i, (buy, sell) in enumerate(zip(enter.fillna(False), leave.fillna(False))):
        if sell:
            state = 0.
        elif buy:
            state = 1.
        out[i] = state
    return pd.Series(out, index=enter.index)


def signals(df, asset):
    c, h, l, v = df.close, df.high, df.low, df.volume
    m = {n: c.rolling(n, min_periods=n).mean() for n in [50, 90, 120, 130, 150, 180, 200]}
    n = 120 if asset == 'BTC' else 130
    base = (c > m[n]).astype(float)
    out = {'Buy_hold': pd.Series(1., index=c.index), 'Half_crypto_cash': pd.Series(.5, index=c.index)}
    out.update({f'SMA_{k}': (c > m[k]).astype(float) for k in [90, 120, 130, 150, 180, 200]})
    out['Site_MA'] = base
    for band in [.01, .02]:
        out[f'MA_band_{int(band*100)}pct'] = state_rule(c > m[n]*(1+band), c < m[n]*(1-band))
    out['MA_weekly'] = base.where(c.index.dayofweek == 6).ffill().fillna(0.)
    ensemble = sum((c > m[k]).astype(float) for k in [90, 120, 150, 180, 200]) / 5
    vol_weight = (.5 / c.pct_change(fill_method=None).rolling(20).std(ddof=1) / np.sqrt(365)).clip(0, 1).fillna(0.)
    out['Trend_ensemble'] = ensemble
    out['MA_vol50'] = base * vol_weight
    out['Vol50_only'] = vol_weight
    out['Dual_MA_50_200'] = (m[50] > m[200]).astype(float)
    out['Momentum_180'] = (c > c.shift(180)).astype(float)
    out['Breakout_55_20'] = state_rule(c > h.shift(1).rolling(55).max(), c < l.shift(1).rolling(20).min())
    d = c.diff()
    gain = d.clip(lower=0).ewm(alpha=1/14, adjust=False, min_periods=14).mean()
    loss = (-d.clip(upper=0)).ewm(alpha=1/14, adjust=False, min_periods=14).mean()
    rsi = 100 - 100/(1+gain/loss)
    out['RSI_reversion'] = state_rule(rsi < 30, rsi > 50)
    mid, std = c.rolling(20).mean(), c.rolling(20).std(ddof=1)
    out['Bollinger_reversion'] = state_rule(c < mid - 2*std, c > mid)
    macd = c.ewm(span=12, adjust=False).mean() - c.ewm(span=26, adjust=False).mean()
    out['MACD_12_26_9'] = (macd > macd.ewm(span=9, adjust=False).mean()).astype(float)
    out['MA_RSI'] = base * (rsi > 50)
    tr = pd.concat([h-l, (h-c.shift()).abs(), (l-c.shift()).abs()], axis=1).max(axis=1)
    up, down = h.diff(), -l.diff()
    plus = up.where((up > down) & (up > 0), 0.).ewm(alpha=1/14, adjust=False, min_periods=14).mean()
    minus = down.where((down > up) & (down > 0), 0.).ewm(alpha=1/14, adjust=False, min_periods=14).mean()
    atr = tr.ewm(alpha=1/14, adjust=False, min_periods=14).mean()
    pdi, mdi = 100*plus/atr, 100*minus/atr
    adx = (100*(pdi-mdi).abs()/(pdi+mdi)).ewm(alpha=1/14, adjust=False, min_periods=14).mean()
    out['MA_ADX'] = base * (adx > 20)
    out['MA_volume'] = state_rule((base > 0) & (v > v.shift(1).rolling(20).mean()), base == 0)
    out['MA_RSI_ADX'] = base * (rsi > 50) * (adx > 20)
    out['Ensemble_vol50'] = ensemble * vol_weight
    return pd.DataFrame(out).fillna(0.).astype(float)


def simulate(close, signal, start=START, cost=COST, delay=1):
    """t's return uses yesterday's post-trade weight; execute signal[t-delay] today."""
    target = signal.shift(delay).reindex(close.index).fillna(0.)
    returns = close.pct_change(fill_method=None).fillna(0.)
    mask = close.index >= pd.Timestamp(start)
    ix = close.index[mask]
    rr, tt = returns.loc[ix].to_numpy(), target.loc[ix].to_numpy()
    old = 0.
    net, turns, holds = np.zeros(len(ix)), np.zeros(len(ix)), np.zeros(len(ix))
    for i in range(len(ix)):
        gross = 1 + old*rr[i]
        drift = old*(1+rr[i])/gross
        w = tt[i]
        # fraction of pre-trade equity lost to proportional costs, solved exactly
        charge = cost*(w-drift)/(1+cost*w) if w >= drift else cost*(drift-w)/(1-cost*w)
        net[i] = gross*(1-charge)-1
        turns[i] = abs(w*(1-charge)-drift)
        holds[i] = old
        old = w
    return pd.DataFrame({'return': net, 'turnover': turns, 'exposure': holds}, index=ix)


def metrics(result):
    r = result['return'].to_numpy()
    eq = np.cumprod(1+r)
    peaks = np.maximum.accumulate(np.r_[1., eq])[1:]
    years = len(r)/365
    sd = np.std(r, ddof=1)
    return dict(CAGR=float(eq[-1]**(1/years)-1), Sharpe=float(np.mean(r)/sd*np.sqrt(365)) if sd else 0., MaxDD=float((eq/peaks-1).min()), Exposure=float(result.exposure.mean()), Turnover_per_year=float(result.turnover.sum()/years), End_multiple=float(eq[-1]))


def select_walkforward(df, sig, universe):
    # Separate cold-start trial portfolios; all training windows start in cash.
    choices = []
    mixed = pd.Series(0., index=sig.index)
    for year in range(2021, 2027):
        train_start, train_end = f'{year-3}-01-01', f'{year-1}-12-31'
        # All candidates need the same fully warmed-up training window.
        # ETH Yahoo history starts in Nov 2017, so its first fold is shorter.
        train_start = str(max(pd.Timestamp(train_start), df.index[199] + pd.Timedelta(days=1)).date())
        scores = {name: metrics(simulate(df.close.loc[:train_end], sig[name].loc[:train_end], start=train_start))['Sharpe'] for name in universe}
        chosen = max(scores, key=scores.get)
        # Assign by execution year; next-close signal formed the preceding day.
        execution_dates = sig.index + pd.Timedelta(days=1)
        mask = execution_dates.year == year
        mixed.loc[mask] = sig.loc[mask, chosen]
        choices.append(dict(year=year, train_start=train_start, train_end=train_end, strategy=chosen, training_Sharpe=scores[chosen]))
    return mixed, choices


def boot_stats(matrix, base, reps=2000, block=30, seed=7331):
    a = matrix.to_numpy()
    n, k = a.shape
    b = matrix.columns.get_loc(base)
    rng = np.random.default_rng(seed)
    sr = np.empty((reps, k))
    observed = (a-a[:, [b]]).mean(axis=0)
    centered = a-a[:, [b]]-observed
    centered_means = np.empty((reps, k))
    for i in range(reps):
        starts = rng.integers(0, n, size=int(np.ceil(n/block)))
        ix = ((starts[:, None] + np.arange(block)) % n).ravel()[:n]
        sample = a[ix]
        means, sds = sample.mean(axis=0), sample.std(axis=0, ddof=1)
        sr[i] = np.divide(means, sds, out=np.zeros(k), where=sds>0)*np.sqrt(365)
        centered_means[i] = centered[ix].mean(axis=0)
    deltas = sr-sr[:, [b]]
    intervals = {name: [float(x) for x in np.quantile(deltas[:, j], [.025, .975])] for j, name in enumerate(matrix.columns)}
    # Studentized maximum over every non-identical candidate in this asset.
    se = centered_means.std(axis=0, ddof=1)
    valid = se > 1e-14
    observed_max = max(0., float((observed[valid]/se[valid]).max()))
    null_max = (centered_means[:, valid]/se[valid]).max(axis=1)
    p = float((1 + (null_max >= observed_max).sum())/(reps+1))
    observed_sr = a.mean(axis=0)/a.std(axis=0, ddof=1)*np.sqrt(365)
    observed_delta = observed_sr-observed_sr[b]
    delta_sd = deltas.std(axis=0, ddof=1)
    good = delta_sd > 1e-14
    standardized_error = (deltas[:, good]-observed_delta[good])/delta_sd[good]
    # Per-asset simultaneous 97.5% intervals; Bonferroni across two assets
    # gives an approximate 95% familywise interval for this disclosed search.
    cutoff = float(np.quantile(np.abs(standardized_error).max(axis=1), .975))
    simultaneous = {name: [float(observed_delta[j]-cutoff*delta_sd[j]), float(observed_delta[j]+cutoff*delta_sd[j])] for j, name in enumerate(matrix.columns)}
    return dict(block_days=block, sharpe_difference_95pct_unadjusted=intervals, sharpe_difference_simultaneous_95pct_across_assets=simultaneous, familywise_positive_mean_advantage_p=p)


def verify():
    ix = pd.date_range('2020-01-01', periods=5)
    c = pd.Series([100., 100., 200., 200., 200.], index=ix)
    s = pd.Series([0., 1., 1., 1., 1.], index=ix)
    got = simulate(c, s, start=str(ix[0].date()), cost=0.)
    assert np.allclose(got['return'], 0.), 'Next-close execution earned a pre-entry jump'
    bh = simulate(c, pd.Series(1., index=ix), start=str(ix[0].date()))
    assert np.isclose(np.prod(1+bh['return']), 2/(1+COST))
    fractional = simulate(c, pd.Series(.5, index=ix), start=str(ix[0].date()))
    assert fractional.turnover.sum() > .5
    assert np.prod(1+fractional['return']) < 1.5
    cash = simulate(c, s*0, start=str(ix[0].date()))
    assert np.allclose(cash['return'], 0.)


def main():
    verify()
    audit, folds, bootstrap, summary, annual, stresses, sensitivity = {}, {}, {}, [], [], [], []
    all_returns = {}
    for asset in ['BTC', 'ETH']:
        df, audit[asset] = load(asset)
        sig = signals(df, asset)
        assert ((sig >= 0) & (sig <= 1)).all().all()
        # Prefix invariance checks every signal after perturbing all future OHLCV.
        altered = df.copy()
        altered.loc['2024-01-01':, ['open', 'high', 'low', 'close']] *= 1.7
        altered.loc['2024-01-01':, 'volume'] *= 2
        future = signals(altered, asset)
        pd.testing.assert_frame_equal(sig.loc[:'2023-12-31'], future.loc[:'2023-12-31'])
        for name in sig:
            pd.testing.assert_frame_equal(simulate(df.close, sig[name]).loc[:'2023-12-31'], simulate(altered.close, future[name]).loc[:'2023-12-31'])
        fixed_names = list(sig.columns)
        ma_names = [f'SMA_{k}' for k in [90, 120, 130, 150, 180, 200]]
        active = [k for k in sig.columns if k not in ['Buy_hold', 'Half_crypto_cash', 'SMA_120' if asset == 'BTC' else 'SMA_130']]
        folds[asset] = {}
        for label, universe in [('WF_MA', ma_names), ('WF_all', active)]:
            sig[label], folds[asset][label] = select_walkforward(df, sig, universe)
        ret = pd.DataFrame(index=df.loc[START:].index)
        for name in sig:
            result = simulate(df.close, sig[name])
            summary.append(dict(asset=asset, strategy=name, **metrics(result)))
            ret[name] = result['return']
            for year, part in result.groupby(result.index.year):
                annual.append(dict(asset=asset, strategy=name, year=year, total_return=float(np.prod(1+part['return'])-1), **metrics(part)))
            for cost, delay in [(.001, 1), (.005, 1), (.002, 2)]:
                stresses.append(dict(asset=asset, strategy=name, cost=cost, delay=delay, **metrics(simulate(df.close, sig[name], cost=cost, delay=delay))))
            # Additional windows cold start, except selectors undefined before 2021.
            for start, end in [('2019-01-01', '2020-12-31'), ('2025-01-01', END)]:
                if name.startswith('WF') and start < START:
                    continue
                sensitivity.append(dict(asset=asset, strategy=name, start=start, end=end, **metrics(simulate(df.close.loc[:end], sig[name].loc[:end], start=start))))
        ret.to_csv(ROOT / f'{asset}_daily_returns.csv', index_label='date')
        sig.to_csv(ROOT / f'{asset}_signals.csv', index_label='date')
        bootstrap[asset] = [boot_stats(ret[fixed_names], 'Site_MA', block=days) for days in [30, 90]]
        all_returns[asset] = ret
    # Across-asset Holm adjusted p-values, separately for each block-length diagnostic.
    for j in range(2):
        order = sorted(audit, key=lambda a: bootstrap[a][j]['familywise_positive_mean_advantage_p'])
        last = 0.
        for rank, asset in enumerate(order):
            adjusted = min(1., max(last, (2-rank)*bootstrap[asset][j]['familywise_positive_mean_advantage_p']))
            bootstrap[asset][j]['holm_across_assets_p'] = adjusted
            last = adjusted
    for name, values in [('summary', summary), ('annual', annual), ('stress', stresses), ('subperiods', sensitivity)]:
        pd.DataFrame(values).to_csv(ROOT / f'{name}.csv', index=False)
    for name, values in [('data_audit', audit), ('walkforward_choices', folds), ('bootstrap', bootstrap)]:
        (ROOT / f'{name}.json').write_text(json.dumps(values, indent=2))
    (ROOT / 'verification.json').write_text(json.dumps(dict(synthetic_timing=True, buy_hold_accounting=True, fractional_rebalancing=True, cash_accounting=True, signal_prefix_invariance=True, return_prefix_invariance=True), indent=2))
    out = pd.DataFrame(summary)
    for asset in audit:
        print('\n', asset, audit[asset])
        print(out[out.asset == asset].sort_values('Sharpe', ascending=False).to_string(index=False, float_format=lambda x: f'{x:.4f}'))
    print('\nVERIFICATION PASSED')


if __name__ == '__main__':
    main()
