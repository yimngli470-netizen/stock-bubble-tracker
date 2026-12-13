# Research decisions

The tracker compares completed UTC daily closes with a **120-day average for BTC** and a **130-day average for ETH**. The original study supplied those settings. A later comparison found insufficient evidence to replace them.

**Evidence caveat.** Two August simulations credited a price change before the stated execution time. See [how the timing differs](crypto_ta_lab/README.md#execution-timing) before quoting historical results.

| Question | Evidence | What the tracker uses |
|---|---|---|
| [Which moving average should each asset use?](crypto_ta_lab/README.md) | July and August 2026 · Original trend research and ETH revision | **Adopted.** [Collector and crossing alerts](../app/collector.py) use the per-asset averages. |
| [Do more indicators improve on those rules?](crypto_strategy_2026_09_07/README.md) | September 7, 2026 · [Report](crypto_strategy_2026_09_07/REPORT.md) and [results](crypto_strategy_2026_09_07/summary.csv) | **No rule change.** The buffer, ETH breakout and volume filter remain candidates for testing. |

The application reads prices and database rows. It never loads these reports, simulations or saved inputs. The crypto signals are separate from the [equity alert rules](../app/market_monitor.py).

## Add a study

1. Create a dated folder under `research/`. Copy [the template](TEMPLATE.md) to its `README.md` and add a row here.
2. Record the question, baseline, evaluation window and decision criteria before comparing results. Keep the original protocol and identify any later changes.
3. Save the code, aggregate evidence, limitations and reproduction instructions. Archive original inputs separately. Local `data/` folders, daily positions, returns, run logs and ZIPs are ignored. Review every staged file before publication.
4. Mark each finding **Adopted**, **Rejected** or **Further testing**. Link the implementing commit and function for adopted changes. If a decision changes, add a dated update and keep the original result readable.

## Check what reached GitHub

From the project root, run these commands on the machine where you worked.

```sh
git status --short --branch --untracked-files=all
git remote -v
git fetch origin main
git log --oneline origin/main..HEAD -- research/
git log -1 --oneline origin/main -- research/
```

The first command shows edits and new files awaiting a commit. After a successful fetch, the first log lists research commits missing from the primary fork's `main`. The second shows the last research commit on that branch. Ignored snapshots need their own backup.
