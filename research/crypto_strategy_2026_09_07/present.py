"""Generate the standalone report and research figure from computed results."""
from pathlib import Path
import json
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.ticker import ScalarFormatter

P = Path(__file__).resolve().parent
summary = pd.read_csv(P / 'summary.csv')
annual = pd.read_csv(P / 'annual.csv')
folds = json.loads((P / 'walkforward_choices.json').read_text())
boot = json.loads((P / 'bootstrap.json').read_text())
labels = {
    'Buy_hold': 'Buy and hold', 'Half_crypto_cash': '50% crypto / 50% cash',
    'Site_MA': 'Existing MA120 / MA130', 'MA_band_1pct': 'MA with 1% buffer',
    'MA_band_2pct': 'MA with 2% buffer', 'MA_weekly': 'MA, Sunday decisions',
    'Trend_ensemble': 'Five-horizon trend ensemble', 'MA_vol50': 'MA + volatility sizing',
    'Vol50_only': 'Volatility sizing alone', 'Dual_MA_50_200': '50/200 MA crossover',
    'Momentum_180': '180-day momentum', 'Breakout_55_20': '55/20-day breakout',
    'RSI_reversion': 'RSI mean reversion', 'Bollinger_reversion': 'Bollinger mean reversion',
    'MACD_12_26_9': 'MACD 12/26/9', 'MA_RSI': 'MA + RSI', 'MA_ADX': 'MA + ADX',
    'MA_volume': 'MA + volume entry filter', 'MA_RSI_ADX': 'MA + RSI + ADX',
    'Ensemble_vol50': 'Trend ensemble + vol sizing', 'WF_MA': 'Annual selector: MA only',
    'WF_all': 'Annual selector: all active rules',
}
labels.update({f'SMA_{n}': f'{n}-day MA' for n in [90, 120, 130, 150, 180, 200]})
colors = {'Buy_hold': '#89949e', 'Site_MA': '#1465bd', 'MA_band_2pct': '#c08500', 'Breakout_55_20': '#008878', 'MA_vol50': '#9a52ad', 'WF_all': '#c6524c'}
plt.rcParams.update({'font.family': 'DejaVu Sans', 'font.size': 10, 'axes.spines.top': False, 'axes.spines.right': False, 'axes.titleweight': 'bold'})
fig, ax = plt.subplots(2, 2, figsize=(14, 9.8))
for col, asset in enumerate(['BTC', 'ETH']):
    r = pd.read_csv(P / f'{asset}_daily_returns.csv', index_col=0, parse_dates=True)
    for name, color in colors.items():
        ax[0, col].plot(r.index, (1+r[name]).cumprod(), label=labels[name], color=color, lw=1.6, alpha=.95)
    ax[0, col].set_title(f'{asset} · Growth of $1', loc='left')
    ax[0, col].set_yscale('log')
    ax[0, col].set_ylim(.45, 11)
    ax[0, col].set_yticks([.5, 1, 2, 4, 8])
    ax[0, col].yaxis.set_major_formatter(ScalarFormatter())
    ax[0, col].set_ylabel('Portfolio value (log scale)')
    ax[0, col].grid(alpha=.18)
    a = summary[summary.asset == asset].set_index('strategy')
    names = ['Buy_hold', 'Site_MA', 'MA_band_2pct', 'Breakout_55_20', 'MA_vol50', 'MA_volume', 'MA_RSI_ADX', 'WF_all']
    positions = np.arange(len(names))
    ax[1, col].barh(positions, a.loc[names, 'Sharpe'], color=[colors.get(n, '#6e7890') for n in names], height=.65)
    ax[1, col].set_yticks(positions, [labels[n] for n in names])
    ax[1, col].invert_yaxis()
    ax[1, col].set_xlim(0, 1.16)
    ax[1, col].set_xlabel('Daily Sharpe ratio, annualized; cash rate = 0')
    ax[1, col].set_title(f'{asset} · Risk-adjusted comparison', loc='left')
    ax[1, col].grid(axis='x', alpha=.18)
    for y, value in zip(positions, a.loc[names, 'Sharpe']):
        ax[1, col].text(value+.02, y, f'{value:.2f}', va='center', fontsize=10)
handles, leglabels = ax[0, 0].get_legend_handles_labels()
fig.legend(handles, leglabels, ncol=3, loc='upper center', bbox_to_anchor=(.5, .94), frameon=False, fontsize=10)
fig.suptitle('BTC / ETH strategy comparison', x=.035, y=.995, ha='left', fontsize=22, fontweight='bold')
fig.text(.035, .958, 'Jan 1, 2021–Sep 6, 2026  |  0.20% per side  |  next-close execution  |  before tax', color='#526170', fontsize=11)
fig.text(.035, .015, 'Retrospective research, not an untouched holdout. No alternative has an adjusted Sharpe interval entirely above the existing rule.\nSource: cached Yahoo Finance OHLCV; 503 overlapping closes per asset match the live tracker exactly.', fontsize=10, color='#526170')
fig.tight_layout(rect=(.025, .065, .995, .865), h_pad=3, w_pad=3)
fig.savefig(P / 'comparison.png', dpi=180, facecolor='white')
plt.close(fig)


def table(df):
    lines = ['| Asset / strategy | Annualized return | Sharpe | Maximum drawdown | Turnover / year |', '|---|---:|---:|---:|---:|']
    for row in df.itertuples():
        lines.append(f'| {row.asset} · {labels[row.strategy]} | {row.CAGR:.1%} | {row.Sharpe:.2f} | {row.MaxDD:.1%} | {row.Turnover_per_year:.1f}× |')
    return '\n'.join(lines)


selected = ['Buy_hold', 'Site_MA', 'MA_band_2pct', 'Breakout_55_20', 'MA_volume', 'MA_vol50', 'MA_RSI_ADX', 'WF_MA', 'WF_all']
body = '''# Is the BTC/ETH moving-average rule “the best”?

> **Archive note, December 13, 2026.** References to the live page below describe its September 7 snapshot. A later review of the [original lab](../crypto_ta_lab/README.md#execution-timing) found a one-day difference in two August simulations. See the [decision record](README.md) for the current implementation and reproduction steps.

Research dated September 7, 2026. **No universal best strategy is established. The existing rule remains a useful benchmark; adding indicators did not reliably improve it.** ETH breakout and volume-filter rules deserve further investigation, while a small MA buffer mainly offers lower trading activity. None is established as a superior live strategy.

This study actually ran 26 fixed labels per asset (25 unique strategies, including two passive benchmarks), plus two annual selection procedures. Parameters were written down before reviewing performance. The post-run data-quality and uncertainty amendments are recorded in [PROTOCOL.md](PROTOCOL.md); no additional strategy variants were searched after seeing results.

![Comparison](comparison.png)

**What the live page does and does not establish.** The page reports BTC MA120 and ETH MA130 as “walk-forward validated,” with historical Sharpes of 1.37 and 0.98. It describes an allocation rule: hold above the daily SMA, otherwise cash, executing at the following daily close. The local checkout lacks the newer crypto code and original lab, so this study cannot audit the site's original folds, search history, tax engine, or reproduce its headline statistics on the identical original window. The new figures below use a different, explicit common window; their differences do not prove a bug in the old backtest. A walk-forward-selected strategy and a fixed strategy chosen after inspecting all walk-forward results are also different objects.

**How the new comparison works.** The common evaluation window is January 1, 2021–September 6, 2026: 2,075 daily observations per asset. BTC source history starts September 17, 2014; ETH starts November 9, 2017. The current partial day is excluded. There are no missing calendar days, duplicate dates, null OHLCV rows, nonpositive prices or invalid OHLC ranges in the retained data. All 503 overlapping closes per asset match the live API exactly. The current MA values also match independent rolling averages for rows with a recorded 120/130 horizon.

Signals use information available at close t, execute at close t+1, and the new position first earns market returns on t+2. Portfolios start in cash, pay entry costs, account for drifting weights, and pay proportional costs on every rebalance. Fractional strategies are rebalanced daily to their lagged targets. Assumed fee plus spread/slippage is 0.20% each way; stress cases use 0.10%, 0.50%, and an additional day of execution delay. These are assumptions, not a quote for your exchange: [Coinbase's documentation](https://help.coinbase.com/en-gb/coinbase/trading-and-funding/advanced-trade/advanced-trade-fees) confirms that actual costs depend on order type and account volume.

No leverage, shorts, staking, cash interest, or taxes are included. Ending holdings are marked to market without forced liquidation or terminal tax. Sharpe uses daily arithmetic returns, sqrt(365), and a zero reference cash rate. Maximum drawdown measures the worst daily-close peak-to-trough loss and includes initial equity; it cannot bound intraday or future losses. CAGR is compounded annualized return. Turnover is one-way traded dollars divided by contemporaneous portfolio equity, annualized; a full entry and exit is roughly 2×.

**Selected results, net of assumed trading costs and before tax.**

'''
body += table(pd.concat([summary[(summary.asset == a) & summary.strategy.isin(selected)].set_index('strategy').loc[selected].reset_index() for a in ['BTC', 'ETH']]))
body += '''

**What the extra indicators contributed.** For BTC, adding RSI and ADX together reduced CAGR from 30.3% to 16.6% and Sharpe from 0.85 to 0.63. For ETH the corresponding change was 38.0% to 10.2%, and 0.85 to 0.44. MACD and the RSI/Bollinger mean-reversion rules were also weaker in this sample. These findings reject these particular rules, not every possible implementation of their indicators. RSI, MACD and moving averages are transformations of overlapping price history; stacking them is not equivalent to adding independent evidence.

ETH's volume filter is the clearest multi-input candidate here: it required price above MA130 and volume above its previous 20-day average before entering, then exited on the ordinary MA rule. Its CAGR was 44.2%, Sharpe 0.93 and drawdown 57.3%. However, its desired position differed from the ordinary MA on only **13 of 2,075 signal dates**. Its apparent improvement rests on very few changed decisions, did not transfer to BTC, and uses Yahoo's aggregate volume rather than the volume of a specified execution venue. That makes it a hypothesis to validate, not a reason to assume a durable advantage.

The ETH breakout strategy enters when the close exceeds the previous 55 days' highest high and exits when it falls below the previous 20 days' lowest low. Its 42.1% CAGR and 0.98 Sharpe beat the baseline in this sample with less exposure and lower turnover, but still suffered a 54.1% drawdown. It lagged MA130 in 2021, 2023 and partial 2026, while beating it in 2022, 2024 and 2025. With an extra day of execution delay its CAGR fell to 32.9%, while the delayed MA130 produced 44.7%. That ranking reversal is evidence against declaring breakout the winner.

Volatility sizing sets exposure to min(100%, 50% / annualized 20-day realized volatility) while the trend is positive, and zero otherwise. It improved the ETH drawdown from 62.6% to 49.5%, at the cost of reducing CAGR to 29.6%; its Sharpe improvement was small and uncertain. It reduced BTC return and Sharpe. A 50% target is not a guaranteed realized risk limit, and daily resizing adds turnover. Compare this with simply reducing crypto allocation: the 50%-crypto/50%-cash benchmark had drawdowns of 49.0% for BTC and 52.2% for ETH, with CAGRs of 13.4% and 19.5% respectively. Some apparent safety comes from holding less crypto, rather than better timing.

The 2% MA buffer enters above 1.02 times the MA, exits below 0.98 times the MA, and holds its previous state between the thresholds. It roughly halved annual turnover on both assets, from 9.3× to 4.7×, while leaving primary-window CAGR nearly unchanged. At the 0.50% one-way cost stress it beat the original rule's CAGR on both assets. It is an operationally plausible candidate, but its return advantage is not established: it also changes timing, and delayed-execution ETH results were weaker. Weekly Sunday decisions reduced trades but performed substantially worse here. The five-horizon ensemble also failed to improve this sample's risk-adjusted result.

**The number 120 or 130 is not a discovered law.** Nearby fixed-horizon results follow. BTC's best displayed horizon was 130, but its unadjusted 95% Sharpe-difference interval versus 120 ran from about −0.10 to +0.15; the multiple-comparison interval was wider. That is insufficient evidence to switch BTC's number. ETH has several competitive slow horizons. The neighborhoods are not perfectly flat, and the best horizon changed by period. This is evidence of parameter uncertainty rather than a precise optimum.

'''
body += table(summary[summary.strategy.isin([f'SMA_{n}' for n in [90, 120, 130, 150, 180, 200]])])
body += '''

**Searching a bigger menu did not help the annual selector.** Each January, the selector uses only the preceding three calendar years to choose the highest net Sharpe, then keeps that strategy identity for the following year. BTC has six such folds, ETH also six; ETH's first training window is shortened to May 28, 2018 onward to give every candidate a full 200-day warmup. The 2026 test fold is partial. Strategy-switch costs are included. The MA-only selector searches six horizons; the broader selector searches 23 unique active rules and excludes the two passive benchmarks.

The broader selector achieved Sharpe 0.60 for BTC and 0.59 for ETH, below the existing fixed rules' approximately 0.85 for each. Its CAGRs were about 16.8% and 16.9%. Even the MA-only selector lagged the fixed baseline over this window. This is an example of a historically best training choice failing to remain best. It is not proof that the fixed baseline was truly available without hindsight: the original choice of 120/130 and this candidate set may already reflect knowledge of these test years.

'''
body += '| Test year | BTC: MA-only choice | BTC: broad choice | ETH: MA-only choice | ETH: broad choice |\n|---|---|---|---|---|\n'
for i, year in enumerate(range(2021, 2027)):
    names = [labels[folds[a][selector][i]['strategy']] for a in ['BTC', 'ETH'] for selector in ['WF_MA', 'WF_all']]
    body += '| ' + str(year) + ' | ' + ' | '.join(names) + ' |\n'
body += '''
**Overfitting and uncertainty.** A paired circular moving-block bootstrap uses 2,000 resamples of 30-day blocks and repeats the diagnostic with 90-day blocks. Keeping each asset's strategy returns paired preserves their contemporaneous comparisons; contiguous blocks retain some short-term dependence. Results remain sensitive to block length, nonstationarity and the small number of market cycles. These resamples describe uncertainty within observed history, not plausible coverage of every future regime.

No tested fixed alternative has an approximate simultaneous Sharpe-difference interval wholly above the existing rule after accounting for the disclosed strategy menu and two assets, at either block length. For example, ETH's volume filter has an encouraging unadjusted interval of +0.018 to +0.167, but its adjusted interval is about −0.051 to +0.207. ETH breakout's adjusted interval is approximately −0.69 to +0.95. A separate family-wise mean-return diagnostic is also inconclusive (across-asset adjusted p≈0.34 for ETH and 0.99 for BTC with 30-day blocks). These results do not prove equivalence or lack of an edge; the test has limited power. They do prevent treating the displayed best score as established superiority.

The simultaneous intervals and p-values adjust only for this disclosed search, not all earlier searches, alternative start dates, trial indicators, or unpublished failures. Walk-forward is a timing discipline; it does not erase research-level overfitting. Because the history was already accessible and informed the old website, these are retrospective pseudo-out-of-sample tests, not a new sealed holdout. The [backtest-overfitting research](https://www.davidhbailey.com/dhbpapers/backtest-prob.pdf) explains why searching many variants can produce convincing winners. A [crypto trading-rule study](https://papers.ssrn.com/sol3/papers.cfm?abstract_id=3387950) also found that its historical Bitcoin predictability did not persist in its out-of-sample period; that study is context, not direct validation of our implementation.

Recent performance gives another reason for restraint. In separate cold-start simulations from January 2025 through September 6, 2026, BTC MA120 had an annualized loss of 8.2%, compared with a 9.3% loss for buy-and-hold. ETH MA130 earned 15.7% annualized over the same window. The full-period rankings do not imply steady performance. Pre-2021 results also differed: ETH buy-and-hold beat MA130 on CAGR and Sharpe in 2019–2020. Full subperiod and annual tables are saved rather than hidden.

**Other inputs worth evaluating with proper data.** Funding rates and futures basis could describe leverage and crowding; open interest could qualify a breakout; realized-cap/MVRV or exchange flows could describe on-chain valuation and positioning; macro liquidity could describe the broader risk environment. These inputs are closer to additional information than another price oscillator, but their availability, release times, definition changes and revisions matter. This study did not backtest them because it did not obtain auditable point-in-time histories. [Glassnode documents](https://research.glassnode.com/introducing-point-in-time-data/) that some on-chain histories change as clustering knowledge updates; using today's revised series can leak future information. A fair next study would add one pre-specified input at a time, lag it to its actual availability, compare it against the same trend baseline, and preserve the full trial ledger. More elaborate ML or multi-indicator systems should face the same requirements and higher evidence demands as complexity grows.

Simplicity alone is not a weakness. [Time-series-momentum research](https://www.aqr.com/Insights/Research/Journal-Article/Time-Series-Momentum) provides a rationale for trend signals across many traditional markets; it does not establish these crypto horizons. [Volatility-management research](https://www.nber.org/papers/w22208) motivates risk sizing across other portfolios; it does not promise the same effect in BTC or ETH. The distinction is between an economically plausible family and a precisely optimized historical parameter.

**What this changes about a real-money decision.** Treat the existing MA rule as a research benchmark, not an instruction to commit the whole intended crypto allocation. The primary rule still experienced roughly 39% BTC and 63% ETH drawdowns, and future losses can be worse. Exposure sizing should follow a predeclared loss budget and the user's broader portfolio, not a leaderboard. This study does not know your account, tax lots, liquidity needs or tolerable loss, so it does not select a personalized position size.

A useful forward comparison would freeze the original rules and a small set of challengers—an MA buffer, ETH breakout, and ETH volume filter—and paper-log every signal, executable venue quote, fee and rejected trade before examining later performance. Adding volatility sizing is a separate risk-budget decision. A few months of paper trading can validate operations, but with only a handful of trades it cannot validate a durable investment edge. Do not keep changing the rules in response to that same paper period and still call it blind.

Tax-aware validation belongs before selecting a live winner in a taxable account. The live page's statement that every exit is a short-term gain is too broad: a sale can realize a gain or loss, and holding period determines short- versus long-term treatment. [The IRS guidance](https://www.irs.gov/individuals/international-taxpayers/frequently-asked-questions-on-digital-asset-transactions) distinguishes one year or less from more than one year. The site's claim about tax-adjusted BTC underperformance has not been independently reproduced here. Lot-level realization, existing basis, applicable rates, loss offsets and terminal liquidation assumptions can materially change the comparison.

**Reproduction and verification.** See the [reproduction instructions](README.md#reproduction) for the published results and the private inputs needed for a full replay. Tests passed for next-close timing, exact buy-and-hold accounting, fractional rebalancing costs, cash accounting, and signal/return invariance to future-price perturbation. The live website was not changed.

**Complete fixed-candidate and selector results.** The existing-rule row duplicates SMA120 for BTC and SMA130 for ETH; that duplicate was removed from strategy selection. Reversion and breakout rules retain state between their specified thresholds. See the protocol and executable signal definitions for exact conventions.

'''
body += table(summary)
(P / 'REPORT.md').write_text(body.rstrip() + '\n')
print('Wrote', P / 'REPORT.md', 'and comparison.png')
