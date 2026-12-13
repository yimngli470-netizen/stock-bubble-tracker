"""Dated feeds for the market-only risk monitor. No synthetic fresh dates."""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from functools import lru_cache
import logging
import math
import re

from bs4 import BeautifulSoup
import pandas as pd
import pandas_market_calendars as mcal
import requests
import yfinance as yf

from app.db import get_conn
from app.collector import _fetch_put_call_ratios

LOGGER = logging.getLogger(__name__)
SSGA_URL = "https://www.ssga.com/us/en/intermediary/etfs/state-street-spdr-sp-500-etf-trust-spy"
CAPE_URL = "https://www.multpl.com/shiller-pe/table/by-day"
CAPE_BACKUP_URL = "https://buyholdtime.com/en/indicators/shiller-pe-ratio"
CAPE_ALLOWED_LAG = 2


@lru_cache(maxsize=16)
def market_schedule(start: date, end: date):
    return mcal.get_calendar("NYSE").schedule(start_date=start, end_date=end)


def completed_sessions(now: datetime | None = None, days: int = 30) -> list[date]:
    now = now or datetime.now(timezone.utc)
    schedule = market_schedule(now.date() - timedelta(days=days), now.date())
    # Delay final-bar evaluation until both equity and VIX closes can settle.
    closed = schedule[schedule["market_close"] + pd.Timedelta(minutes=20) <= now]
    return [stamp.date() for stamp in closed.index]


def parse_issuer_valuation(html: str) -> tuple[date, dict]:
    soup = BeautifulSoup(html, "html.parser")
    heading = next((h for h in soup.find_all(["h2", "h3"]) if "Index Characteristics as of" in h.get_text(" ", strip=True)), None)
    if heading is None:
        raise ValueError("Issuer index-characteristics section missing")
    match = re.search(r"as of\s+([A-Za-z]+\s+\d{1,2}\s+\d{4})", heading.get_text(" ", strip=True))
    if not match:
        raise ValueError("Issuer observation date missing")
    observed = datetime.strptime(match.group(1), "%b %d %Y").date()
    table = heading.find_next("table")
    if table is None or table.find_previous(["h2", "h3"]) != heading:
        raise ValueError("Issuer valuation table moved")
    values = {}
    for row in table.find_all("tr"):
        cells = row.find_all(["td", "th"])
        if len(cells) < 2:
            continue
        label = cells[0].get_text(" ", strip=True)
        metric = {"Price/Earnings": "sp500_trailing_pe", "Price/Earnings Ratio FY1": "sp500_forward_pe"}.get(label)
        if metric:
            value = float(cells[-1].get_text(strip=True).replace(",", ""))
            if not 0 < value < 200:
                raise ValueError("Issuer P/E outside supported range")
            values[metric] = value
    if len(values) != 2:
        raise ValueError("Issuer trailing/FY1 P/E pair incomplete")
    return observed, values


def parse_daily_cape(html: str) -> tuple[date, float]:
    soup = BeautifulSoup(html, "html.parser")
    points = []
    for row in soup.select("table tr"):
        cells = row.find_all("td")
        if len(cells) < 2:
            continue
        try:
            observed = datetime.strptime(cells[0].get_text(" ", strip=True), "%b %d, %Y").date()
            value = float(cells[1].get_text(" ", strip=True).replace(",", ""))
        except ValueError:
            continue
        if 0 < value < 200:
            points.append((observed, value))
    if not points:
        raise ValueError("Dated CAPE rows missing")
    return max(points, key=lambda point: point[0])


def parse_backup_cape(html: str) -> tuple[date, float]:
    """Read the dated S&P 500 observation, never the page refresh date or a chart label."""
    soup = BeautifulSoup(html, "html.parser")
    for paragraph in soup.find_all("p"):
        match = re.search(
            r"\bThe S&P 500 CAPE is (\d+(?:\.\d+)?) as of ([A-Z][a-z]{2} \d{1,2}, \d{4})\.",
            " ".join(paragraph.stripped_strings),
        )
        if match:
            value = float(match.group(1))
            if 0 < value < 200:
                return datetime.strptime(match.group(2), "%b %d, %Y").date(), value
    raise ValueError("Dated S&P 500 CAPE observation missing from backup")


def save_observations(values: dict[str, float], observed: date, source: str, url: str, now: datetime) -> None:
    if observed > now.date():
        raise ValueError("Source observation is future dated")
    if not values or not all(math.isfinite(value) for value in values.values()):
        raise ValueError("Source contains missing or non-finite values")
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO market_observations (metric, observed_date, value, fetched_at, source, source_url) "
                "VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (metric, observed_date) DO UPDATE "
                "SET value = EXCLUDED.value, fetched_at = EXCLUDED.fetched_at, source = EXCLUDED.source, source_url = EXCLUDED.source_url",
                [(metric, observed, value, now, source, url) for metric, value in values.items()],)
        conn.commit()


def collect_prices(now: datetime) -> date:
    cutoff = completed_sessions(now)[-1]
    dates = []
    for symbol in ("SPY", "QQQ"):
        frame = yf.Ticker(symbol).history(start=cutoff - timedelta(days=450), end=cutoff + timedelta(days=1), auto_adjust=True)
        frame = frame[[stamp.date() <= cutoff for stamp in frame.index]]
        close = frame["Close"].dropna()
        if len(close) < 200:
            raise ValueError(f"{symbol}: insufficient completed sessions")
        observed = close.index[-1].date()
        average = float(close.iloc[-200:].mean())
        values = {symbol.lower() + "_extension": (float(close.iloc[-1]) / average - 1) * 100,
                  symbol.lower() + "_return20": (float(close.iloc[-1]) / float(close.iloc[-21]) - 1) * 100}
        save_observations(values, observed, "Yahoo Finance / yfinance", f"https://finance.yahoo.com/quote/{symbol}/", now)
        dates.append(observed)
    return min(dates)


def collect_issuer(now: datetime) -> date:
    response = requests.get(SSGA_URL, headers={"User-Agent": "Mozilla/5.0"}, timeout=25)
    response.raise_for_status()
    observed, values = parse_issuer_valuation(response.text)
    save_observations(values, observed, "State Street / S&P 500 index characteristics", SSGA_URL, now)
    return observed


def collect_volatility(now: datetime) -> date:
    cutoff = completed_sessions(now)[-1]
    closes = {}
    for symbol in ("^VIX", "^VIX3M"):
        frame = yf.Ticker(symbol).history(start=cutoff - timedelta(days=14), end=cutoff + timedelta(days=1))
        closes[symbol] = pd.Series(frame["Close"].to_numpy(), index=[stamp.date() for stamp in frame.index])
    joined = pd.DataFrame(closes).dropna()
    joined = joined[joined.index <= cutoff]
    if joined.empty or (joined.iloc[-1] <= 0).any():
        raise ValueError("No valid, aligned completed VIX/VIX3M observations")
    observed = joined.index[-1]
    save_observations({"vix": float(joined.iloc[-1]["^VIX"]),
                       "vix_ratio": float(joined.iloc[-1]["^VIX"] / joined.iloc[-1]["^VIX3M"])},
                      observed, "Cboe indexes via Yahoo Finance", "https://www.cboe.com/tradable_products/vix/", now)
    return observed


def collect_options(now: datetime) -> date:
    sessions = completed_sessions(now)[-6:]
    values = {}
    for session in sessions:
        ratios = _fetch_put_call_ratios(session)
        if ratios and all(math.isfinite(value) and value > 0 for value in ratios):
            values[session] = ratios[1]
    # Allow one publication-day lag, never bridge a missing session in the mean.
    for window in (sessions[-5:], sessions[-6:-1]):
        if len(window) == 5 and all(session in values for session in window):
            observed = window[-1]
            save_observations({"put_call5": sum(values[session] for session in window) / 5}, observed,
                              "Cboe daily equity option statistics", "https://www.cboe.com/us/options/market_statistics/daily/", now)
            return observed
    raise ValueError("Five consecutive Cboe daily observations unavailable")


def collect_cape(now: datetime) -> date:
    recent = completed_sessions(now)[-(CAPE_ALLOWED_LAG + 1):]
    sources = (
        ("Multpl daily CAPE", CAPE_URL, parse_daily_cape),
        ("BuyHoldTime as-recorded CAPE (backup)", CAPE_BACKUP_URL, parse_backup_cape),
    )
    for source, url, parse in sources:
        try:
            response = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=(5, 15))
            response.raise_for_status()
            observed, value = parse(response.text)
            if observed not in recent:
                raise ValueError(f"Observation {observed} outside allowed sessions")
        except (requests.RequestException, ValueError) as exc:
            LOGGER.warning("%s unavailable: %s", source, exc)
            continue
        save_observations({"sp500_cape": value}, observed, source, url, now)
        return observed
    raise ValueError("Neither CAPE source supplied an observation within the last three completed sessions")


def run_market_feeds(feed_names: set[str] | None = None) -> None:
    for name, collect in (("market_prices", collect_prices), ("volatility", collect_volatility),
                          ("equity_options", collect_options), ("issuer_valuation", collect_issuer), ("daily_cape", collect_cape)):
        if feed_names is not None and name not in feed_names:
            continue
        now = datetime.now(timezone.utc)
        observed, error = None, None
        try:
            observed = collect(now)
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"[:300]
            LOGGER.exception("Market feed %s failed", name)
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO market_feed_status (feed, attempted_at, succeeded_at, latest_date, error) "
                    "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (feed) DO UPDATE SET "
                    "attempted_at=EXCLUDED.attempted_at, error=EXCLUDED.error, "
                    "succeeded_at=COALESCE(EXCLUDED.succeeded_at, market_feed_status.succeeded_at), "
                    "latest_date=COALESCE(EXCLUDED.latest_date, market_feed_status.latest_date)",
                    (name, now, now if error is None else None, observed, error),)
            conn.commit()
