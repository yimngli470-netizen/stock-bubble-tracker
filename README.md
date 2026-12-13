# Market Risk Monitor

A Docker-based, market-only warning system. The home screen separates short-term overheating from long-term valuation, with observation dates, collection health and email submission history. No portfolio tracking or automatic trades. Previous portfolio data remains in the local database, but its API is no longer exposed.

## Run

```bash
docker compose up -d --build
docker compose logs -f worker
```

Open [localhost:8080](http://localhost:8080). Original sentiment, valuation and crypto charts remain at `/market`.

## Research

The [research index](research/README.md) traces the BTC and ETH signals to their original study, summarizes the [September comparison](research/crypto_strategy_2026_09_07/README.md), and links each decision to the code it affects. Research runs separately from the dashboard, collectors and alerts.

On [the crypto page](http://localhost:8080/market#crypto), the last completed UTC close sets a target for the following close. The position shown at the last close comes from the preceding day's signal. It is unknown if that signal is missing or uses a different moving average. CASH has zero exposure. The first return for a new position ends two closes after its signal. See the [timing review](research/crypto_ta_lab/README.md#execution-timing) for limitations of the August results.

## Fresh Data

Market data is collected at **08:30 America/New_York (05:30 Pacific)** on NYSE trading days, one hour before the open, using the previous trading session. Failure-only retries at 08:50 and 09:10 New York fetch only missing/stale/failed feeds. Holidays and weekends are skipped. Daily legacy market charts refresh with the main premarket run, with historical price requests explicitly bounded to the previous session.

Crypto collects completed UTC daily candles at **00:30 UTC**, with a missing-bar retry at 01:30 UTC. Weekly TGA and quarterly macro collections follow the next release dates published on FRED; the persisted calendar is checked at 14:00 Pacific on weekdays, with next-business-day retries for failures or unavailable calendars. The first calendar run collects a baseline once. FINRA checks start on the 15th of each month and retry on business days until the prior month's data arrives, then sleep until the following month. These are publication checks, not faster economic observations.

Only lightweight worker heartbeats and email retries run every 30 minutes; they do not download data or create market assessments. Restarting the worker does not trigger an all-source backfill. Refreshing the page reads the database and does not force collection.

| Input | Source | Observation and allowance |
|---|---|---|
| SPY / QQQ 200-session extension | Yahoo Finance through yfinance | Latest completed NYSE session; adjusted closes |
| VIX and VIX / VIX3M | Cboe indexes through Yahoo Finance | Aligned completed session |
| Five-session equity put/call mean | Cboe daily statistics | Five consecutive sessions; one session publication lag allowed |
| S&P 500 trailing and FY1 P/E | State Street SPY index characteristics | Explicit issuer date; two sessions allowed |
| Daily CAPE | Multpl daily table, then [BuyHoldTime](https://buyholdtime.com/en/indicators/shiller-pe-ratio) | Explicit observation date, up to two completed NYSE sessions of lag |

The scheduled evaluation uses the previous completed NYSE session. These are daily closing observations, not real-time ticks. Dashboard freshness follows the premarket deadline: a newly closed session is not due until the next trading day's premarket check. Source dates and fetch times are separate. Provider failures are visible; undated values do not silently replace missing data.

FY1 uses forecast fiscal-year earnings. Daily CAPE updates the price component of a ten-year inflation-adjusted earnings measure. If Multpl is unavailable or outside the permitted window, the backup uses earnings as first published. Values can differ between sources. The monitor shows the actual provider and date, and rejects stale, future or undated readings from either source. Monthly FINRA margin debt and quarterly GDP and corporate profits remain historical context outside the fast alerts.

## Alert Rules

Rules are centralized in `app/market_monitor.py` and shown beside each flag:

- **Overheating:** SPY at least 10% or QQQ at least 15% above its 200-session average, plus either five-session equity put/call at most 0.55 or VIX at most 13 with VIX/VIX3M at most 0.85.
- **Valuation:** CAPE at least 35 plus FY1 P/E at least 22 or trailing P/E at least 28; alternatively FY1 P/E at least 25 and trailing P/E at least 30 together.
- Entry requires two consecutive completed-session assessments. Two non-high assessments clear the flag. Repeated same-day polling cannot confirm an alert. Missing or stale inputs neither create nor clear a flag.
- All five overheating inputs or all three valuation inputs must be fresh for their respective condition. Feed outages may delay warnings. A worker heartbeat older than 90 minutes makes the displayed status unknown.

These are initial **heuristic monitoring thresholds**, not calibrated trade thresholds, crash probabilities, or fair-value estimates. The valuation measures share earnings/price information and are not independent confirmations. No backtested accuracy claim is made. Valuation can stay elevated for years; overheating can disappear during a crash. This monitor is not a crash-avoidance strategy or a recommendation to sell to cash.

## Email

Production uses the existing SNS topic and confirmed email subscription. Set `SNS_TOPIC_ARN` and `AWS_REGION` in the worker environment; EC2 uses instance-role credentials. No credentials belong in this public repository. Local notifications are intentionally disabled unless configured.

Only confirmed state changes enqueue market emails. The database outbox records SNS acceptance and message ID, retries failures after 30 minutes, suppresses obsolete transitions and expires unsent events after four days. A ten-minute claim lease recovers interrupted sends. Delivery is **at least once**: a crash after SNS acceptance but before the database commit can cause a duplicate. SNS acceptance does not prove inbox delivery. Crypto retains its own crossing ledger and schedule.

The dashboard shows this worker's configuration and market-event history. A manually sent delivery test is not a market event and does not appear there. AWS is the always-on sender; localhost need not remain running.

## API

- `GET /market-monitor`: conditions, dated inputs, feed health, worker heartbeat and market email history
- `GET /health`: API liveness
- `GET /latest`, `/metrics/{metric}`, `/composite`, `/composite/history`: legacy research data
- `GET /crypto`, `/crypto/history/{asset}`: crypto observations

## Verification

```bash
docker compose exec -T api python -m unittest discover -s tests -p 'test_*.py' -v
docker compose exec -T -e RUN_DB_TESTS=1 api python -m unittest discover -s tests -p 'test_market_outbox.py' -v
node --test tests/monitor-ui.test.cjs
```

Renderer tests cover null values, flag states, escaping and outage handling. Also check the running page at desktop and mobile widths, refresh, rule expansion and legacy chart links. Market outbox integration tests use an isolated temporary database schema and mocked SNS; they never send mail or modify live alerts. Earlier portfolio tests remain for archived code, not the current homepage.

See `DEPLOY.md` for EC2/SSM setup. Rebuild only `api` and `worker` for an application release; do not restart the database or Cloudflare quick tunnel unnecessarily.
