import logging
from datetime import datetime, timedelta, timezone

from apscheduler.schedulers.blocking import BlockingScheduler

from app import collector
from app.collection_schedule import EASTERN, PACIFIC, in_premarket_window, slow_source_job
from app.db import fetch_all, init_tables
from app.market_feeds import completed_sessions, run_market_feeds
from app.market_monitor import assess_market, dispatch_alerts, read_inputs, record_worker_heartbeat

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
LOGGER = logging.getLogger(__name__)

FEED_FOR_METRIC = {
    "spy_extension": "market_prices", "qqq_extension": "market_prices",
    "put_call5": "equity_options", "vix": "volatility", "vix_ratio": "volatility",
    "sp500_cape": "daily_cape", "sp500_forward_pe": "issuer_valuation",
    "sp500_trailing_pe": "issuer_valuation",
}


def pending_market_feeds(now: datetime) -> set[str]:
    missing = {FEED_FOR_METRIC[row["key"]] for row in read_inputs(completed_sessions(now))
               if row["quality"] != "current"}
    failed = {row["feed"] for row in fetch_all("SELECT feed FROM market_feed_status WHERE error IS NOT NULL")}
    return missing | failed


def legacy_market_job(target_date) -> None:
    # Price history is explicitly bounded to the previous session, never relabeled.
    target = datetime.combine(target_date, datetime.min.time())
    history_jobs = (collector.run_deviation, collector.run_ipo_heat, collector.run_volatility,
                    collector.run_concentration, collector.run_hot_sector,
                    collector.run_term_structure, collector.run_put_call)
    for job in history_jobs:
        try:
            job(target)
        except Exception:
            LOGGER.exception("Legacy daily collector %s failed", job.__name__)
    for job in (collector.run_sentiment, collector.run_valuation, collector.run_credit,
                lambda: collector.run_liquidity(refresh_tga=False),
                lambda: collector.run_fundamentals(refresh_macro=False)):
        try:
            job()
        except Exception:
            LOGGER.exception("Legacy daily snapshot failed")


def market_check_job(retry: bool = False, now: datetime | None = None) -> None:
    now = now or datetime.now(timezone.utc)
    if not in_premarket_window(now):
        return
    try:
        selected = pending_market_feeds(now) if retry else None
        if retry and not selected:
            return
        run_market_feeds(selected)
        assess_market(now)
        dispatch_alerts()
        if not retry:
            legacy_market_job(completed_sessions(now)[-1])
    except Exception:
        LOGGER.exception("Premarket collection failed")


def crypto_check_job(retry: bool = False, now: datetime | None = None) -> None:
    now = now or datetime.now(timezone.utc)
    if retry:
        dates = {row["asset"]: row["date"] for row in fetch_all(
            "SELECT asset,max(date) AS date FROM track_crypto GROUP BY asset")}
        target = now.astimezone(timezone.utc).date() - timedelta(days=1)
        if all(dates.get(asset) and dates[asset] >= target for asset in collector.CRYPTO_ASSETS):
            return
    try:
        collector.run_crypto()
    except Exception:
        LOGGER.exception("Daily crypto collection failed")


def maintenance_job() -> None:
    # Liveness and email retries do not fetch prices or manufacture assessments.
    for job in (record_worker_heartbeat, dispatch_alerts, collector.notify_crypto_signals):
        try:
            job()
        except Exception:
            LOGGER.exception("Worker maintenance failed")


def slow_sources_job() -> None:
    for name in ("weekly_tga", "margin_debt", "quarterly_macro"):
        try:
            slow_source_job(name)
        except Exception:
            LOGGER.exception("Slow-source scheduler failed for %s", name)


def build_scheduler(now: datetime | None = None) -> BlockingScheduler:
    now = now or datetime.now(timezone.utc)
    scheduler = BlockingScheduler(timezone=PACIFIC)
    options = {"max_instances": 1, "coalesce": True, "misfire_grace_time": 900}
    scheduler.add_job(market_check_job, "cron", day_of_week="mon-fri", hour=8, minute=30,
                      timezone=EASTERN, id="market_premarket", **options)
    for minute, hour in ((50, 8), (10, 9)):
        scheduler.add_job(market_check_job, "cron", day_of_week="mon-fri", hour=hour, minute=minute,
                          timezone=EASTERN, kwargs={"retry": True},
                          id=f"market_retry_{hour}_{minute}", **options)
    scheduler.add_job(crypto_check_job, "cron", hour=0, minute=30, timezone=timezone.utc,
                      id="crypto_daily", **options)
    scheduler.add_job(crypto_check_job, "cron", hour=1, minute=30, timezone=timezone.utc,
                      kwargs={"retry": True}, id="crypto_retry", **options)
    scheduler.add_job(slow_sources_job, "cron", day_of_week="mon-fri", hour=14, minute=0,
                      timezone=PACIFIC, id="slow_source_calendar", **options)
    scheduler.add_job(maintenance_job, "interval", minutes=30, next_run_time=now,
                      id="health_and_email_retries", **options)
    return scheduler


def run_scheduler() -> None:
    init_tables()
    scheduler = build_scheduler()
    LOGGER.info("Market collection: 08:30 New York on trading days; failure-only retries 08:50/09:10. "
                "Crypto: 00:30 UTC daily, missing-bar retry 01:30 UTC. "
                "Slow sources: release-calendar checks at 14:00 Pacific weekdays. "
                "Health/email retries: every 30 minutes, without data downloads.")
    scheduler.start()


if __name__ == "__main__":
    run_scheduler()
