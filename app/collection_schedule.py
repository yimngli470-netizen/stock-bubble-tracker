"""Collection deadlines, separate from source observation dates."""
from datetime import date, datetime, time, timedelta, timezone
import logging
import re
from zoneinfo import ZoneInfo

from bs4 import BeautifulSoup
import requests

from app import collector
from app.db import fetch_one, get_conn
from app.market_feeds import market_schedule

LOGGER = logging.getLogger(__name__)
PACIFIC = ZoneInfo('America/Los_Angeles')
EASTERN = ZoneInfo('America/New_York')


def market_collection_window(now: datetime) -> dict:
    day = now.astimezone(EASTERN).date()
    schedule = market_schedule(day - timedelta(days=30), day + timedelta(days=14))
    checkpoints = [(stamp.date(), row.market_open.to_pydatetime() - timedelta(hours=1))
                   for stamp, row in schedule.iterrows()]
    due_index = max(i for i, (_, checkpoint) in enumerate(checkpoints) if checkpoint <= now)
    next_check = next(checkpoint for _, checkpoint in checkpoints if checkpoint > now)
    return {'due_at': checkpoints[due_index][1], 'target_date': checkpoints[due_index - 1][0],
            'next_collection_at': next_check}


def in_premarket_window(now: datetime) -> bool:
    day = now.astimezone(EASTERN).date()
    schedule = market_schedule(day, day)
    if schedule.empty:
        return False
    market_open = schedule.iloc[0].market_open.to_pydatetime()
    return market_open - timedelta(hours=1) <= now < market_open


def next_business_check(day: date) -> datetime:
    while day.weekday() >= 5:
        day += timedelta(days=1)
    return datetime.combine(day, time(14), tzinfo=PACIFIC)


def parse_next_release(html: str) -> date:
    text = BeautifulSoup(html, 'html.parser').get_text(' ', strip=True)
    match = re.search(r'Next Release Date:\s*([A-Za-z]{3} \d{1,2}, \d{4})', text)
    if not match:
        raise ValueError('FRED next release date unavailable')
    return datetime.strptime(match.group(1), '%b %d, %Y').date()


def next_fred_check(series: tuple[str, ...], now: datetime) -> datetime:
    dates = []
    for name in series:
        response = requests.get(f'https://fred.stlouisfed.org/series/{name}', timeout=25)
        response.raise_for_status()
        dates.append(parse_next_release(response.text))
    today = now.astimezone(PACIFIC).date()
    # A calendar that still lists today's release gets a next-business-day retry.
    return next_business_check(max(min(dates), today + timedelta(days=1)))


def previous_month_end(day: date) -> date:
    return day.replace(day=1) - timedelta(days=1)


def next_margin_check(day: date) -> datetime:
    first_next_month = (day.replace(day=1) + timedelta(days=32)).replace(day=1)
    return next_business_check(first_next_month.replace(day=15))


def slow_source_job(name: str, now: datetime | None = None) -> None:
    now = now or datetime.now(timezone.utc)
    state = fetch_one('SELECT * FROM source_collection_schedule WHERE name=%s', (name,))
    if state and state['next_attempt_at'] > now:
        return
    today = now.astimezone(PACIFIC).date()
    success, error = False, None
    try:
        if name == 'margin_debt':
            latest = fetch_one('SELECT max(date) AS date FROM track_margin_debt')['date']
            if not latest or latest < previous_month_end(today):
                if today.day < 15:
                    next_check = next_business_check(today.replace(day=15))
                else:
                    collector.run_margin_debt()
                    latest = fetch_one('SELECT max(date) AS date FROM track_margin_debt')['date']
                    if not latest or latest < previous_month_end(today):
                        raise ValueError('Prior-month FINRA observation not published yet')
                    success, next_check = True, next_margin_check(today)
            else:
                success, next_check = True, next_margin_check(today)
        else:
            series = {'weekly_tga': ('WTREGEN',), 'quarterly_macro': ('GDP', 'CP', 'CMDEBT', 'BCNSDODNS')}[name]
            result = collector.run_liquidity() if name == 'weekly_tga' else collector.run_fundamentals(refresh_market=False)
            if result is not True:
                raise ValueError('Slow-source collection incomplete; retry scheduled')
            success = True
            next_check = next_fred_check(series, now)
    except Exception as exc:
        LOGGER.warning('Source schedule %s: %s', name, exc)
        error = f'{type(exc).__name__}: {exc}'[:300]
        next_check = next_business_check(today + timedelta(days=1))
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute('INSERT INTO source_collection_schedule (name,last_attempt_at,last_success_at,next_attempt_at,error) '
                        'VALUES (%s,%s,%s,%s,%s) ON CONFLICT (name) DO UPDATE SET '
                        'last_attempt_at=EXCLUDED.last_attempt_at,last_success_at=COALESCE(EXCLUDED.last_success_at,source_collection_schedule.last_success_at),'
                        'next_attempt_at=EXCLUDED.next_attempt_at,error=EXCLUDED.error',
                        (name, now, now if success else None, next_check, error))
        conn.commit()
