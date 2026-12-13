# Why does the tracker use 120 days for BTC and 130 for ETH?

**Adopted in the tracker.** The July study tested a 120-day moving average on both assets. The August review revisited the ETH choice and the tracker changed it to 130 days. The live settings are clear. The evidence for the precise horizons has [an execution timing limitation](#execution-timing).

## Evidence and decisions

| Date in 2026 | What the lab found | What changed in the tracker |
|---|---|---|
| July 7 | The lab compared fixed MA120, annual selection and holding throughout. With 0.1% assumed cost per side, fixed MA120 had historical Sharpe ratios of 1.29 for BTC and 0.72 for ETH. Holding throughout scored 0.93 and 0.60. The BTC evaluation starts in 2019 and ETH in 2021. Both end in partial 2026. | [0849ac6](https://github.com/yimngli470-netizen/stock-bubble-tracker/commit/0849ac62fbf8a1e42fda793ca05f6f06022a9a4b) introduced MA120 for both assets and a separate volatility sizing display. [ca373e3](https://github.com/yimngli470-netizen/stock-bubble-tracker/commit/ca373e3858b2db50b1737732c6312ef83183a55f) restricted evaluation to completed UTC closes. |
| August 22 | The original fixed comparison carried BTC's 120-day setting over to ETH. The review favored 130–140 days for ETH. MA130 beat MA120 in six overlapping start windows but only five of nine calendar years. The same historical observations informed the revision. | [fec7ab1](https://github.com/yimngli470-netizen/stock-bubble-tracker/commit/fec7ab1458d86d06acbbb4d0c200d77d3f287203) kept BTC at 120 and moved ETH to 130. [3598836](https://github.com/yimngli470-netizen/stock-bubble-tracker/commit/3598836db89cc51514f08ba0186b7f8f3a000842) added crossing alerts. |
| August 22 | The lab favored a ±1% buffer to reduce turnover. | **Further testing.** The tracker still uses a single threshold. The [September study](../crypto_strategy_2026_09_07/README.md) tested both 1% and 2% bands. |

## Execution timing

Suppose a signal appears at Monday's close. The dashboard assumes a trade at Tuesday's close. The new position first earns the change from Tuesday's close to Wednesday's close.

- **July** — `scripts/walk_forward.py` lines 27–39 apply the day's return to the previous holding before updating it.
- **August** — `scripts/turnover.py` lines 37–40 and 98–102, and `scripts/walk_forward_macd.py` lines 51–54, multiply Tuesday's return by Monday's signal. A new position receives the Monday-to-Tuesday change before the assumed trade. The August BTC 1.37 and ETH 0.98 Sharpe figures therefore cannot establish performance for next-close execution.
- **September** — [`simulate` and its synthetic timing check](../crypto_strategy_2026_09_07/compare.py) use the previous holding for each day's move. The window and cost assumptions also differ, so the difference between studies cannot be attributed solely to timing.

**Further testing.** To audit the August figures, freeze the original inputs, date windows and costs. Rerun each variant with the old holding through the execution close and compare both runs on identical dates. The August code and results have been inspected, not rerun.

## Production code

In [`app/collector.py`](../../app/collector.py), `CRYPTO_MA_N` holds the two horizons. `run_crypto` labels a completed close above the average `LONG` and all other valid closes `CASH`. `notify_crypto_signals` checks for changes in that label. The [crypto page](../../app/static/market.html) and [email template](../../app/notify.py) describe next-close execution. The optional volatility weight does not determine the crossing.

## Original records

The separate `crypto-ta-lab` repository was inspected read-only on December 13, 2026. Its local `master` was clean at `d1996e0cf2978418cf2267a24867499a7347816c` with 12 commits and no configured remote. Its cached prices are outside Git. This folder records the findings and their sources. It does not contain a backup of that repository.

| Lab revision | Where to inspect the evidence in that repository |
|---|---|
| `4eb256b` | `docs/findings.md` lines 124–155 and `docs/findings_2026-07-07_walkforward_raw.txt` lines 2–32 |
| `960f197`, `6e46eea` | `docs/findings.md` lines 199–255 at the reviewed HEAD, `docs/findings_2026-08-22_robustness_raw.txt` and `docs/findings_2026-08-22_wf_macd_raw.txt` |
| `8bec0ea` | `docs/findings_2026-08-22_turnover_raw.txt` lines 3–6 and 49–55, plus `scripts/turnover.py` |

[All research decisions](../README.md)
