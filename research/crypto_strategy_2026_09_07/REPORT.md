# Is the BTC/ETH moving-average rule “the best”?

> **Archive note, December 13, 2026.** References to the live page below describe its September 7 snapshot. A later review of the [original lab](../crypto_ta_lab/README.md#execution-timing) found a one-day difference in two August simulations. See the [decision record](README.md) for the current implementation and reproduction steps.

Research dated September 7, 2026. **No universal best strategy is established. The existing rule remains a useful benchmark; adding indicators did not reliably improve it.** ETH breakout and volume-filter rules deserve further investigation, while a small MA buffer mainly offers lower trading activity. None is established as a superior live strategy.

This study actually ran 26 fixed labels per asset (25 unique strategies, including two passive benchmarks), plus two annual selection procedures. Parameters were written down before reviewing performance. The post-run data-quality and uncertainty amendments are recorded in [PROTOCOL.md](PROTOCOL.md); no additional strategy variants were searched after seeing results.

![Comparison](comparison.png)

**What the live page does and does not establish.** The page reports BTC MA120 and ETH MA130 as “walk-forward validated,” with historical Sharpes of 1.37 and 0.98. It describes an allocation rule: hold above the daily SMA, otherwise cash, executing at the following daily close. The local checkout lacks the newer crypto code and original lab, so this study cannot audit the site's original folds, search history, tax engine, or reproduce its headline statistics on the identical original window. The new figures below use a different, explicit common window; their differences do not prove a bug in the old backtest. A walk-forward-selected strategy and a fixed strategy chosen after inspecting all walk-forward results are also different objects.

**How the new comparison works.** The common evaluation window is January 1, 2021–September 6, 2026: 2,075 daily observations per asset. BTC source history starts September 17, 2014; ETH starts November 9, 2017. The current partial day is excluded. There are no missing calendar days, duplicate dates, null OHLCV rows, nonpositive prices or invalid OHLC ranges in the retained data. All 503 overlapping closes per asset match the live API exactly. The current MA values also match independent rolling averages for rows with a recorded 120/130 horizon.

Signals use information available at close t, execute at close t+1, and the new position first earns market returns on t+2. Portfolios start in cash, pay entry costs, account for drifting weights, and pay proportional costs on every rebalance. Fractional strategies are rebalanced daily to their lagged targets. Assumed fee plus spread/slippage is 0.20% each way; stress cases use 0.10%, 0.50%, and an additional day of execution delay. These are assumptions, not a quote for your exchange: [Coinbase's documentation](https://help.coinbase.com/en-gb/coinbase/trading-and-funding/advanced-trade/advanced-trade-fees) confirms that actual costs depend on order type and account volume.

No leverage, shorts, staking, cash interest, or taxes are included. Ending holdings are marked to market without forced liquidation or terminal tax. Sharpe uses daily arithmetic returns, sqrt(365), and a zero reference cash rate. Maximum drawdown measures the worst daily-close peak-to-trough loss and includes initial equity; it cannot bound intraday or future losses. CAGR is compounded annualized return. Turnover is one-way traded dollars divided by contemporaneous portfolio equity, annualized; a full entry and exit is roughly 2×.

**Selected results, net of assumed trading costs and before tax.**

| Asset / strategy | Annualized return | Sharpe | Maximum drawdown | Turnover / year |
|---|---:|---:|---:|---:|
| BTC · Buy and hold | 19.3% | 0.59 | -76.6% | 0.2× |
| BTC · Existing MA120 / MA130 | 30.3% | 0.85 | -39.3% | 9.3× |
| BTC · MA with 2% buffer | 29.9% | 0.85 | -39.0% | 4.7× |
| BTC · 55/20-day breakout | 23.3% | 0.77 | -37.0% | 5.8× |
| BTC · MA + volume entry filter | 28.8% | 0.83 | -39.3% | 8.6× |
| BTC · MA + volatility sizing | 21.4% | 0.74 | -38.0% | 11.3× |
| BTC · MA + RSI + ADX | 16.6% | 0.63 | -40.9% | 17.4× |
| BTC · Annual selector: MA only | 28.5% | 0.82 | -39.3% | 7.9× |
| BTC · Annual selector: all active rules | 16.8% | 0.60 | -51.4% | 10.6× |
| ETH · Buy and hold | 24.2% | 0.67 | -79.4% | 0.2× |
| ETH · Existing MA120 / MA130 | 38.0% | 0.85 | -62.6% | 9.3× |
| ETH · MA with 2% buffer | 37.8% | 0.85 | -60.5% | 4.7× |
| ETH · 55/20-day breakout | 42.1% | 0.98 | -54.1% | 5.1× |
| ETH · MA + volume entry filter | 44.2% | 0.93 | -57.3% | 7.6× |
| ETH · MA + volatility sizing | 29.6% | 0.87 | -49.5% | 11.9× |
| ETH · MA + RSI + ADX | 10.2% | 0.44 | -66.8% | 19.9× |
| ETH · Annual selector: MA only | 31.9% | 0.77 | -57.7% | 7.6× |
| ETH · Annual selector: all active rules | 16.9% | 0.59 | -54.0% | 9.6× |

**What the extra indicators contributed.** For BTC, adding RSI and ADX together reduced CAGR from 30.3% to 16.6% and Sharpe from 0.85 to 0.63. For ETH the corresponding change was 38.0% to 10.2%, and 0.85 to 0.44. MACD and the RSI/Bollinger mean-reversion rules were also weaker in this sample. These findings reject these particular rules, not every possible implementation of their indicators. RSI, MACD and moving averages are transformations of overlapping price history; stacking them is not equivalent to adding independent evidence.

ETH's volume filter is the clearest multi-input candidate here: it required price above MA130 and volume above its previous 20-day average before entering, then exited on the ordinary MA rule. Its CAGR was 44.2%, Sharpe 0.93 and drawdown 57.3%. However, its desired position differed from the ordinary MA on only **13 of 2,075 signal dates**. Its apparent improvement rests on very few changed decisions, did not transfer to BTC, and uses Yahoo's aggregate volume rather than the volume of a specified execution venue. That makes it a hypothesis to validate, not a reason to assume a durable advantage.

The ETH breakout strategy enters when the close exceeds the previous 55 days' highest high and exits when it falls below the previous 20 days' lowest low. Its 42.1% CAGR and 0.98 Sharpe beat the baseline in this sample with less exposure and lower turnover, but still suffered a 54.1% drawdown. It lagged MA130 in 2021, 2023 and partial 2026, while beating it in 2022, 2024 and 2025. With an extra day of execution delay its CAGR fell to 32.9%, while the delayed MA130 produced 44.7%. That ranking reversal is evidence against declaring breakout the winner.

Volatility sizing sets exposure to min(100%, 50% / annualized 20-day realized volatility) while the trend is positive, and zero otherwise. It improved the ETH drawdown from 62.6% to 49.5%, at the cost of reducing CAGR to 29.6%; its Sharpe improvement was small and uncertain. It reduced BTC return and Sharpe. A 50% target is not a guaranteed realized risk limit, and daily resizing adds turnover. Compare this with simply reducing crypto allocation: the 50%-crypto/50%-cash benchmark had drawdowns of 49.0% for BTC and 52.2% for ETH, with CAGRs of 13.4% and 19.5% respectively. Some apparent safety comes from holding less crypto, rather than better timing.

The 2% MA buffer enters above 1.02 times the MA, exits below 0.98 times the MA, and holds its previous state between the thresholds. It roughly halved annual turnover on both assets, from 9.3× to 4.7×, while leaving primary-window CAGR nearly unchanged. At the 0.50% one-way cost stress it beat the original rule's CAGR on both assets. It is an operationally plausible candidate, but its return advantage is not established: it also changes timing, and delayed-execution ETH results were weaker. Weekly Sunday decisions reduced trades but performed substantially worse here. The five-horizon ensemble also failed to improve this sample's risk-adjusted result.

**The number 120 or 130 is not a discovered law.** Nearby fixed-horizon results follow. BTC's best displayed horizon was 130, but its unadjusted 95% Sharpe-difference interval versus 120 ran from about −0.10 to +0.15; the multiple-comparison interval was wider. That is insufficient evidence to switch BTC's number. ETH has several competitive slow horizons. The neighborhoods are not perfectly flat, and the best horizon changed by period. This is evidence of parameter uncertainty rather than a precise optimum.

| Asset / strategy | Annualized return | Sharpe | Maximum drawdown | Turnover / year |
|---|---:|---:|---:|---:|
| BTC · 90-day MA | 11.2% | 0.46 | -64.7% | 14.6× |
| BTC · 120-day MA | 30.3% | 0.85 | -39.3% | 9.3× |
| BTC · 130-day MA | 31.5% | 0.88 | -41.9% | 9.0× |
| BTC · 150-day MA | 25.1% | 0.76 | -45.4% | 10.0× |
| BTC · 180-day MA | 16.4% | 0.57 | -61.2% | 9.3× |
| BTC · 200-day MA | 16.7% | 0.58 | -55.7% | 9.3× |
| ETH · 90-day MA | 22.1% | 0.64 | -74.8% | 18.1× |
| ETH · 120-day MA | 27.9% | 0.71 | -68.4% | 11.8× |
| ETH · 130-day MA | 38.0% | 0.85 | -62.6% | 9.3× |
| ETH · 150-day MA | 38.9% | 0.86 | -51.3% | 8.3× |
| ETH · 180-day MA | 25.2% | 0.68 | -63.2% | 7.2× |
| ETH · 200-day MA | 37.4% | 0.84 | -59.4% | 6.2× |

**Searching a bigger menu did not help the annual selector.** Each January, the selector uses only the preceding three calendar years to choose the highest net Sharpe, then keeps that strategy identity for the following year. BTC has six such folds, ETH also six; ETH's first training window is shortened to May 28, 2018 onward to give every candidate a full 200-day warmup. The 2026 test fold is partial. Strategy-switch costs are included. The MA-only selector searches six horizons; the broader selector searches 23 unique active rules and excludes the two passive benchmarks.

The broader selector achieved Sharpe 0.60 for BTC and 0.59 for ETH, below the existing fixed rules' approximately 0.85 for each. Its CAGRs were about 16.8% and 16.9%. Even the MA-only selector lagged the fixed baseline over this window. This is an example of a historically best training choice failing to remain best. It is not proof that the fixed baseline was truly available without hindsight: the original choice of 120/130 and this candidate set may already reflect knowledge of these test years.

| Test year | BTC: MA-only choice | BTC: broad choice | ETH: MA-only choice | ETH: broad choice |
|---|---|---|---|---|
| 2021 | 120-day MA | MA + volatility sizing | 120-day MA | MA + volatility sizing |
| 2022 | 120-day MA | Existing MA120 / MA130 | 150-day MA | MA + volatility sizing |
| 2023 | 120-day MA | Existing MA120 / MA130 | 200-day MA | 55/20-day breakout |
| 2024 | 120-day MA | MA + ADX | 200-day MA | 180-day momentum |
| 2025 | 180-day MA | 180-day MA | 200-day MA | 55/20-day breakout |
| 2026 | 130-day MA | Volatility sizing alone | 130-day MA | 55/20-day breakout |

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

| Asset / strategy | Annualized return | Sharpe | Maximum drawdown | Turnover / year |
|---|---:|---:|---:|---:|
| BTC · Buy and hold | 19.3% | 0.59 | -76.6% | 0.2× |
| BTC · 50% crypto / 50% cash | 13.4% | 0.58 | -49.0% | 2.0× |
| BTC · 90-day MA | 11.2% | 0.46 | -64.7% | 14.6× |
| BTC · 120-day MA | 30.3% | 0.85 | -39.3% | 9.3× |
| BTC · 130-day MA | 31.5% | 0.88 | -41.9% | 9.0× |
| BTC · 150-day MA | 25.1% | 0.76 | -45.4% | 10.0× |
| BTC · 180-day MA | 16.4% | 0.57 | -61.2% | 9.3× |
| BTC · 200-day MA | 16.7% | 0.58 | -55.7% | 9.3× |
| BTC · Existing MA120 / MA130 | 30.3% | 0.85 | -39.3% | 9.3× |
| BTC · MA with 1% buffer | 28.9% | 0.83 | -39.5% | 6.5× |
| BTC · MA with 2% buffer | 29.9% | 0.85 | -39.0% | 4.7× |
| BTC · MA, Sunday decisions | 8.9% | 0.41 | -52.5% | 5.4× |
| BTC · Five-horizon trend ensemble | 20.4% | 0.67 | -50.8% | 10.6× |
| BTC · MA + volatility sizing | 21.4% | 0.74 | -38.0% | 11.3× |
| BTC · Volatility sizing alone | 16.1% | 0.55 | -73.1% | 5.3× |
| BTC · 50/200 MA crossover | 11.6% | 0.47 | -55.7% | 2.1× |
| BTC · 180-day momentum | 18.4% | 0.60 | -66.0% | 8.3× |
| BTC · 55/20-day breakout | 23.3% | 0.77 | -37.0% | 5.8× |
| BTC · RSI mean reversion | 8.8% | 0.45 | -30.0% | 5.6× |
| BTC · Bollinger mean reversion | 3.9% | 0.28 | -45.3% | 12.3× |
| BTC · MACD 12/26/9 | 6.7% | 0.36 | -67.7% | 28.1× |
| BTC · MA + RSI | 23.1% | 0.77 | -37.7% | 21.3× |
| BTC · MA + ADX | 27.9% | 0.85 | -41.4% | 11.8× |
| BTC · MA + volume entry filter | 28.8% | 0.83 | -39.3% | 8.6× |
| BTC · MA + RSI + ADX | 16.6% | 0.63 | -40.9% | 17.4× |
| BTC · Trend ensemble + vol sizing | 15.2% | 0.60 | -46.6% | 11.5× |
| BTC · Annual selector: MA only | 28.5% | 0.82 | -39.3% | 7.9× |
| BTC · Annual selector: all active rules | 16.8% | 0.60 | -51.4% | 10.6× |
| ETH · Buy and hold | 24.2% | 0.67 | -79.4% | 0.2× |
| ETH · 50% crypto / 50% cash | 19.5% | 0.65 | -52.2% | 2.6× |
| ETH · 90-day MA | 22.1% | 0.64 | -74.8% | 18.1× |
| ETH · 120-day MA | 27.9% | 0.71 | -68.4% | 11.8× |
| ETH · 130-day MA | 38.0% | 0.85 | -62.6% | 9.3× |
| ETH · 150-day MA | 38.9% | 0.86 | -51.3% | 8.3× |
| ETH · 180-day MA | 25.2% | 0.68 | -63.2% | 7.2× |
| ETH · 200-day MA | 37.4% | 0.84 | -59.4% | 6.2× |
| ETH · Existing MA120 / MA130 | 38.0% | 0.85 | -62.6% | 9.3× |
| ETH · MA with 1% buffer | 39.2% | 0.86 | -61.7% | 6.2× |
| ETH · MA with 2% buffer | 37.8% | 0.85 | -60.5% | 4.7× |
| ETH · MA, Sunday decisions | 18.4% | 0.58 | -74.0% | 5.1× |
| ETH · Five-horizon trend ensemble | 31.6% | 0.77 | -60.3% | 10.5× |
| ETH · MA + volatility sizing | 29.6% | 0.87 | -49.5% | 11.9× |
| ETH · Volatility sizing alone | 20.2% | 0.61 | -66.6% | 8.2× |
| ETH · 50/200 MA crossover | 18.7% | 0.59 | -64.8% | 2.3× |
| ETH · 180-day momentum | 19.6% | 0.60 | -71.3% | 13.2× |
| ETH · 55/20-day breakout | 42.1% | 0.98 | -54.1% | 5.1× |
| ETH · RSI mean reversion | -12.6% | -0.23 | -62.3% | 3.5× |
| ETH · Bollinger mean reversion | -5.8% | 0.07 | -62.1% | 11.9× |
| ETH · MACD 12/26/9 | 11.5% | 0.47 | -72.7% | 27.4× |
| ETH · MA + RSI | 21.7% | 0.64 | -61.1% | 24.4× |
| ETH · MA + ADX | 21.5% | 0.63 | -59.2% | 11.8× |
| ETH · MA + volume entry filter | 44.2% | 0.93 | -57.3% | 7.6× |
| ETH · MA + RSI + ADX | 10.2% | 0.44 | -66.8% | 19.9× |
| ETH · Trend ensemble + vol sizing | 24.4% | 0.78 | -44.6% | 11.7× |
| ETH · Annual selector: MA only | 31.9% | 0.77 | -57.7% | 7.6× |
| ETH · Annual selector: all active rules | 16.9% | 0.59 | -54.0% | 9.6× |
