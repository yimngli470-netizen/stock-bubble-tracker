# Do more indicators improve the BTC and ETH rules?

**September 7, 2026 · No change to tracker signals.** The existing 120-day BTC and 130-day ETH averages were the benchmarks. No fixed alternative showed a reliable improvement in risk-adjusted returns after accounting for the number of comparisons. The study also leaves uncertainty about the exact choice of 120 and 130 days.

[Full report](REPORT.md) · [Chart](comparison.png) · [Protocol](PROTOCOL.md) · [All results](summary.csv) · [Original rule and timing caveat](../crypto_ta_lab/README.md)

## Evidence

Each asset had 25 distinct fixed strategies and two annual selection methods. The common test covers 2,075 days from January 1, 2021 through September 6, 2026. A signal at close *t* trades at close *t+1*. The new holding earns its first return on *t+2*. Costs were 0.20% each way, before tax. Earlier research had already seen much of this history.

| Finding | Evidence | Decision for the tracker |
|---|---|---|
| Baseline averages | Sharpe was about 0.85 for both. Maximum daily-close drawdowns were 39.3% for BTC and 62.6% for ETH. | **Already adopted** before this study. Keep as comparison points. |
| Add RSI and ADX together | Sharpe fell to 0.63 for BTC and 0.44 for ETH. | **Rejected** for this version. |
| Each January, select the strongest rule from the prior three years | The broad selector scored 0.60 for BTC and 0.59 for ETH. See [annual choices](walkforward_choices.json). | **Rejected** for this version. |
| Switch only outside a ±2% band around the average | Annual turnover fell from about 9.3× to 4.7× for each asset. Annualized returns changed by less than half a percentage point. | **Further testing.** Record crossings and costs alongside the current rule. |
| ETH breakout and volume filter | One extra day of delay reversed the breakout ranking. The volume filter changed the target on just 13 days. | **Further testing.** Compare on fresh dates without retuning. |

The [uncertainty estimates](bootstrap.json) cover the disclosed comparisons. [Cost and delay tests](stress.csv), [calendar years](annual.csv) and [subperiods](subperiods.csv) show how the results vary.

## Production impact

The [collector](../../app/collector.py) and [alerts](../../app/notify.py) do not read these files. The September 20 [dashboard revision](https://github.com/yimngli470-netizen/stock-bubble-tracker/commit/3c9fa72dacc202bb8d83f524e2ea9c2a08bbb755) removed the earlier validation claim. No evidence links that wording change to this study. The [original lab](../crypto_ta_lab/README.md) supplied the production horizons.

## Reproduction

Run the following from this study's directory. The first command verifies the archived results using only Python's standard library. The second reruns the numerical comparison in a temporary directory and compares 14 outputs byte for byte.

```sh
python3 verify.py
python3 verify.py --replay
```

Replay needs the four private inputs listed below in `data/`. Alternatively, pass `--archive /path/to/crypto_strategy_2026_09_07-original.zip` with `--replay`. The ZIP reader uses only the four named inputs. It runs the version of [compare.py](compare.py) in this repository.

| Local file names | Role |
|---|---|
| `yahoo_BTC_daily.json`, `yahoo_ETH_daily.json` | Frozen Yahoo Finance daily prices and volume. [Input audit](data_audit.json) records dates and checksums. |
| `site_BTC.json`, `site_ETH.json` | Archived tracker observations used to compare 503 overlapping closes per asset. |

The verified environment used Python 3.9.6, NumPy 2.0.2 and pandas 2.3.3. [present.py](present.py) additionally uses Matplotlib 3.9.4 to regenerate the chart and report from the local daily outputs. Its narrative describes this frozen run. Keep new experiments in a separate study.

## Decision history

- September 7, 2026 — Retain the benchmark. Record the candidates for future testing.
- December 13, 2026 — Reproduced the 14 numeric and audit outputs exactly using the archived inputs. Confirmed the production thresholds predate this comparison.

[All research decisions](../README.md)
