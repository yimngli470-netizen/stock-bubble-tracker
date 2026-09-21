"""Source-aware display of existing observations; no trading-state classifier."""
from datetime import date

from app.composite import DEFAULT_STALENESS_DAYS, DISCONNECT_SIGNALS, SIGNALS, STALENESS_DAYS, compute, finite_number
from app.db import fetch_all

# Cadence describes the source, not the frequency of the daily snapshot table.
SOURCES = {
    "deviation": ("Yahoo Finance / yfinance", "https://finance.yahoo.com/quote/%5ENDX/", "Daily", "Price trend", "NDX price index, not QQQ total return."),
    "valuation": ("Yahoo Finance / yfinance", "https://finance.yahoo.com/quote/SPY/", "Current snapshot", "Valuation", "Trailing P/E with a fixed 16x anchor; no point-in-time history."),
    "hot_sector": ("Yahoo Finance / yfinance", "https://finance.yahoo.com/", "Daily", "Leadership", "Relative price leadership; not a bubble diagnosis."),
    "qqq_qqqe": ("Yahoo Finance / yfinance", "https://finance.yahoo.com/quote/QQQE/", "Daily", "Leadership", "Cap-weight versus equal-weight performance, not constituent concentration."),
    "margin_debt": ("FINRA", "https://www.finra.org/rules-guidance/key-topics/margin-accounts/margin-statistics", "Monthly", "Leverage", "Publication lag; rising debt partly follows rising equity prices."),
    "put_call": ("Cboe", "https://www.cboe.com/us/options/market_statistics/daily/", "Daily", "Sentiment", "Option volume does not identify investor intent or net exposure."),
    "fear_greed": ("CNN", "https://www.cnn.com/markets/fear-and-greed", "Current snapshot", "Sentiment", "Overlaps price, credit and volatility components; unofficial API."),
    "ipo_heat": ("Yahoo Finance / yfinance", "https://finance.yahoo.com/quote/IPO/", "Daily", "Sentiment", "ETF relative performance, not IPO issuance volume or first-day returns."),
    "credit": ("ICE BofA via FRED", "https://fred.stlouisfed.org/series/BAMLH0A0HYM2", "Daily", "Credit stress", "Widening spreads increase stress but lower the euphoria score."),
    "liquidity": ("Federal Reserve / FRED", "https://fred.stlouisfed.org/series/RRPONTSYD", "Daily / weekly", "Funding context", "Low RRP alone does not establish abundant liquidity or market risk."),
    "term_structure": ("Cboe via Yahoo Finance", "https://www.cboe.com/tradable_products/vix/", "Daily", "Volatility stress", "VIX/VIX3M is not a VIX futures curve or a crash forecast."),
    "vix": ("Cboe via Yahoo Finance", "https://www.cboe.com/tradable_products/vix/", "Daily", "Volatility stress", "Implied volatility is neither directional nor a crash probability."),
    "erp": ("Yahoo Finance + FRED", "https://fred.stlouisfed.org/series/DGS10", "Current snapshot", "Valuation", "Trailing earnings yield minus nominal bond yield is not an expected equity risk premium."),
    "multiple_expansion": ("Yahoo Finance + BEA/FRED", "https://fred.stlouisfed.org/series/CP", "Quarterly", "Macro proxy", "S&P price and economy-wide profits are different universes. Revisions and release lag are not archived."),
    "cape": ("Multpl", "https://www.multpl.com/shiller-pe", "Monthly", "Valuation", "Historical valuation context, not a short-term timing rule."),
    "margins": ("BEA / FRED", "https://fred.stlouisfed.org/series/CP", "Quarterly", "Macro proxy", "Corporate profits / GDP is not a company operating margin."),
    "credit_gap": ("Federal Reserve + BEA/FRED", "https://fred.stlouisfed.org/series/BCNSDODNS", "Quarterly", "Leverage", "Household plus nonfinancial corporate debt vs 40-quarter mean; not the BIS credit gap."),
}
NATIVE_HISTORY = {"multiple_expansion": "multiple_expansion", "cape": "cape_percentile", "margins": "margins", "credit_gap": "credit_gap"}


def evidence_snapshot(as_of: date | None = None) -> dict:
    as_of = as_of or date.today()
    groups = []
    for name, definitions in (("sentiment", SIGNALS), ("valuation", DISCONNECT_SIGNALS)):
        records, usable = [], {}
        for sig in definitions:
            rows = fetch_all(f"SELECT date, {sig['field']} AS value FROM {sig['table']} "
                             f"WHERE {sig['field']} IS NOT NULL ORDER BY date DESC LIMIT 1")
            row = rows[0] if rows else {}
            stored_date = row.get("date")
            value = row.get("value")
            age = (as_of - stored_date).days if stored_date else None
            max_age = STALENESS_DAYS.get(sig["key"], DEFAULT_STALENESS_DAYS)
            state = "missing"
            if finite_number(value) and age is not None:
                state = "future_dated" if age < 0 else "stale" if age > max_age else "recent_snapshot"
            period = None
            if sig["key"] in NATIVE_HISTORY:
                native = fetch_all("SELECT date, value FROM track_metric_history WHERE metric = %s ORDER BY date DESC LIMIT 1",
                                   (NATIVE_HISTORY[sig["key"]],))
                period = native[0]["date"] if native else None
                # The existing collector does not store a per-snapshot source vintage.
                if state == "recent_snapshot":
                    state = "period_unverified"
            if state in {"recent_snapshot", "period_unverified"}:
                usable[sig["key"]] = value
            source, url, cadence, role, limitation = SOURCES[sig["key"]]
            records.append({"key": sig["key"], "label": sig["label"], "weight": sig["weight"],
                            "value": value if finite_number(value) else None, "stored_date": stored_date,
                            "latest_source_period": period, "publication_date": None, "retrieved_at": None,
                            "age_days": age, "max_age_days": max_age, "status": state,
                            "source": source, "source_url": url, "cadence": cadence,
                            "role": role, "limitation": limitation})
        result = compute(usable, definitions)
        result.update({"key": name, "records": records})
        groups.append(result)
    return {"as_of": as_of, "groups": groups, "allocation_status": "not_validated",
            "missing_research": ["QQQ/SPY total-return trend and constituent breadth",
                                 "Point-in-time index earnings revisions and AI cash-flow evidence",
                                 "After-tax exit and re-entry policy validation"],
            "freshness_policy": "Display safeguards: daily snapshots <=7 calendar days; margin debt <=62. Not calibrated trading thresholds. Source release/retrieval timestamps are not stored."}
