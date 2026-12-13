"""Transparent market conditions, not crash probabilities or trade instructions."""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import math

from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from app import notify
from app.db import fetch_all, fetch_one, get_conn
from app.market_feeds import CAPE_ALLOWED_LAG, completed_sessions
from app.collection_schedule import market_collection_window

RULE_VERSION = "market-conditions-v1"
RULES = {
    "overheat": {
        "title": "Short-term overheating", "horizon": "Days to weeks",
        "description": "SPY >=10% or QQQ >=15% above its 200-session average, AND either equity put/call 5-session mean <=0.55 OR VIX <=13 with VIX/VIX3M <=0.85. Two consecutive completed-session assessments confirm an alert.",
        "thresholds": {"spy_extension": 10, "qqq_extension": 15, "put_call5": 0.55, "vix": 13, "vix_ratio": 0.85},
    },
    "valuation": {
        "title": "Long-term valuation", "horizon": "Years, not a crash clock",
        "description": "CAPE >=35 with FY1 P/E >=22 or trailing P/E >=28; alternatively FY1 P/E >=25 AND trailing P/E >=30. Two consecutive completed-session assessments confirm an alert.",
        "thresholds": {"sp500_cape": 35, "sp500_forward_pe": 22, "sp500_trailing_pe": 28,
                       "forward_extreme": 25, "trailing_extreme": 30},
    },
}
METRICS = {
    "spy_extension": ("SPY vs 200-session average", "%", "overheat", 0),
    "qqq_extension": ("QQQ vs 200-session average", "%", "overheat", 0),
    "put_call5": ("Equity put/call, 5-session mean", "ratio", "overheat", 1),
    "vix": ("VIX", "points", "overheat", 0),
    "vix_ratio": ("VIX / VIX3M", "ratio", "overheat", 0),
    "sp500_forward_pe": ("S&P 500 FY1 P/E", "x", "valuation", 2),
    "sp500_trailing_pe": ("S&P 500 trailing P/E", "x", "valuation", 2),
    "sp500_cape": ("S&P 500 daily CAPE", "x", "valuation", CAPE_ALLOWED_LAG),
}


def input_record(key: str, value, observed, fetched, source, url, sessions) -> dict:
    label, unit, kind, allowance = METRICS[key]
    if isinstance(observed, str):
        observed = date.fromisoformat(observed)
    usable_number = isinstance(value, (float, int)) and not isinstance(value, bool) and math.isfinite(value)
    lag = sum(session > observed for session in sessions) if observed else None
    quality = "missing"
    if usable_number and observed:
        quality = "future_dated" if observed > sessions[-1] else "stale" if lag > allowance else "current"
    return {"key": key, "label": label, "unit": unit, "kind": kind,
            "value": value if usable_number else None, "observed_date": observed,
            "fetched_at": fetched, "source": source, "source_url": url,
            "lag_sessions": lag, "allowed_lag_sessions": allowance, "quality": quality}


def read_inputs(sessions: list[date]) -> list[dict]:
    rows = fetch_all("SELECT DISTINCT ON (metric) * FROM market_observations ORDER BY metric, observed_date DESC")
    by_key = {row["metric"]: row for row in rows}
    inputs = []
    for key in METRICS:
        row = by_key.get(key, {})
        inputs.append(input_record(key, row.get("value"), row.get("observed_date"), row.get("fetched_at"), row.get("source", "Not collected"), row.get("source_url", ""), sessions))
    return inputs


def evaluate_conditions(kind: str, inputs: list[dict]) -> dict:
    selected = [row for row in inputs if row["kind"] == kind]
    values = {row["key"]: row["value"] for row in selected if row["quality"] == "current"}
    thresholds = RULES[kind]["thresholds"]
    missing = [row["label"] for row in selected if row["quality"] != "current"]
    # A partial set never produces a reassuring normal state or a new alert.
    if missing or len(selected) != (5 if kind == "overheat" else 3):
        return {"raw_state": "insufficient_data", "matched": [], "missing": missing, "inputs": selected}
    if kind == "overheat":
        extended = values["spy_extension"] >= thresholds["spy_extension"] or values["qqq_extension"] >= thresholds["qqq_extension"]
        speculative = values["put_call5"] <= thresholds["put_call5"]
        complacent = values["vix"] <= thresholds["vix"] and values["vix_ratio"] <= thresholds["vix_ratio"]
        flags = {"Price extension": extended, "Call-heavy activity": speculative, "Volatility complacency": complacent}
        high = extended and (speculative or complacent)
    else:
        cape = values["sp500_cape"] >= thresholds["sp500_cape"]
        forward = values["sp500_forward_pe"] >= thresholds["sp500_forward_pe"]
        trailing = values["sp500_trailing_pe"] >= thresholds["sp500_trailing_pe"]
        flags = {"Elevated CAPE": cape, "Elevated FY1 P/E": forward, "Elevated trailing P/E": trailing}
        high = (cape and (forward or trailing)) or (values["sp500_forward_pe"] >= thresholds["forward_extreme"] and values["sp500_trailing_pe"] >= thresholds["trailing_extreme"])
    return {"raw_state": "high" if high else "watch" if any(flags.values()) else "normal",
            "matched": [name for name, matched in flags.items() if matched], "missing": [], "inputs": selected}


def confirmed_transition(active: bool, raw: str, previous_raw: str | None) -> bool:
    if raw == "high" and previous_raw == "high":
        return True
    if raw in {"normal", "watch"} and previous_raw in {"normal", "watch"}:
        return False
    return active


def alert_text(kind: str, active: bool, day: date, assessment: dict) -> tuple[str, str]:
    title = RULES[kind]["title"]
    event = "RISK FLAG" if active else "FLAG CLEARED"
    subject = f"{event}: {title} - {day}"
    observations = "\n".join(f"- {row['label']}: {row['value']:.3f} {row['unit']} (source date {row['observed_date']})" for row in assessment["inputs"])
    body = f"{subject}\n\n{RULES[kind]['description']}\n\n{observations}\n\nConfirmed over two distinct completed-session assessments, not repeated polling.\n\nThese are configurable monitoring thresholds, not validated crash probabilities, fair-value estimates, or buy/sell instructions. A cleared overheating flag does not mean crash risk is lower.\nRule version: {RULE_VERSION}"
    return subject, body


def assess_market(now: datetime | None = None) -> None:
    now = now or datetime.now(timezone.utc)
    sessions = completed_sessions(now)
    inputs = read_inputs(sessions)
    for kind in RULES:
        assessment = evaluate_conditions(kind, inputs)
        # JSON has explicit ISO timestamps, so stored evidence can be audited.
        payload = {**assessment, "rule_version": RULE_VERSION,
                   "inputs": [{k: v.isoformat() if isinstance(v, (date, datetime)) else v for k, v in row.items()} for row in assessment["inputs"]]}
        with get_conn() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute("SELECT pg_advisory_xact_lock(824617)")
                cur.execute("SELECT raw_state FROM market_assessments WHERE kind=%s AND date=%s", (kind, sessions[-2]))
                previous = cur.fetchone()
                cur.execute("SELECT active FROM market_risk_state WHERE kind=%s", (kind,))
                old = cur.fetchone()
                active = old["active"] if old else False
                updated = confirmed_transition(active, assessment["raw_state"], previous["raw_state"] if previous else None)
                cur.execute("INSERT INTO market_assessments (kind,date,raw_state,payload) VALUES (%s,%s,%s,%s) "
                            "ON CONFLICT (kind,date) DO UPDATE SET raw_state=EXCLUDED.raw_state,payload=EXCLUDED.payload,evaluated_at=NOW()",
                            (kind, sessions[-1], assessment["raw_state"], Jsonb(payload)))
                if old is None or updated != active:
                    cur.execute("INSERT INTO market_risk_state (kind,active,changed_on) VALUES (%s,%s,%s) "
                                "ON CONFLICT (kind) DO UPDATE SET active=EXCLUDED.active,changed_on=EXCLUDED.changed_on",
                                (kind, updated, sessions[-1]))
                if updated != active:
                    subject, body = alert_text(kind, updated, sessions[-1], assessment)
                    cur.execute("INSERT INTO market_alert_outbox (event_key,kind,date,subject,body,active) VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                                (f"{RULE_VERSION}:{kind}:{sessions[-1]}:{updated}", kind, sessions[-1], subject, body, updated))
            conn.commit()
    record_worker_heartbeat(now)


def record_worker_heartbeat(now: datetime | None = None) -> None:
    now = now or datetime.now(timezone.utc)
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("INSERT INTO market_worker_status (id,checked_at,notifications_enabled) VALUES (1,%s,%s) "
                        "ON CONFLICT (id) DO UPDATE SET checked_at=EXCLUDED.checked_at,notifications_enabled=EXCLUDED.notifications_enabled",
                        (now, notify.enabled()))
        conn.commit()


def dispatch_alerts() -> None:
    if not notify.enabled():
        return
    for _ in range(10):
        with get_conn() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute("SELECT * FROM market_alert_outbox WHERE "
                            "(status='pending' AND next_attempt_at <= NOW()) OR (status='sending' AND claimed_at < NOW()-INTERVAL '10 minutes') "
                            "ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1")
                row = cur.fetchone()
                if row is None:
                    return
                cur.execute("SELECT active FROM market_risk_state WHERE kind=%s", (row["kind"],))
                state = cur.fetchone()
                if state is None or state["active"] != row["active"]:
                    cur.execute("UPDATE market_alert_outbox SET status='superseded',error='Condition changed before submission' WHERE id=%s", (row["id"],))
                    conn.commit()
                    continue
                if row["date"] < datetime.now(timezone.utc).date() - timedelta(days=4):
                    cur.execute("UPDATE market_alert_outbox SET status='expired',error='Older than four days; not sent' WHERE id=%s", (row["id"],))
                    conn.commit()
                    continue
                cur.execute("UPDATE market_alert_outbox SET status='sending',claimed_at=NOW(),attempts=attempts+1 WHERE id=%s", (row["id"],))
            conn.commit()
        result = notify.publish_result(row["subject"], row["body"])
        with get_conn() as conn:
            with conn.cursor() as cur:
                if result["accepted"]:
                    cur.execute("UPDATE market_alert_outbox SET status='sent',sent_at=NOW(),message_id=%s,error=NULL WHERE id=%s", (result["message_id"], row["id"]))
                else:
                    cur.execute("UPDATE market_alert_outbox SET status='pending',error=%s,next_attempt_at=NOW()+INTERVAL '30 minutes' WHERE id=%s", (result["error"], row["id"]))
            conn.commit()


def monitor_snapshot(now: datetime | None = None) -> dict:
    now = now or datetime.now(timezone.utc)
    sessions = completed_sessions(now)
    latest_completed = sessions[-1]
    window = market_collection_window(now)
    worker = fetch_one("SELECT checked_at, notifications_enabled FROM market_worker_status WHERE id=1")
    states = {row["kind"]: row for row in fetch_all("SELECT * FROM market_risk_state")}
    assessments = {row["kind"]: row for row in fetch_all("SELECT DISTINCT ON (kind) * FROM market_assessments ORDER BY kind,date DESC")}
    available_dates = [row['date'] for row in assessments.values() if row['date'] <= latest_completed]
    reference_date = max([window['target_date'], *available_dates])
    sessions = [session for session in sessions if session <= reference_date]
    inputs = read_inputs(sessions)
    conditions = []
    for kind, rule in RULES.items():
        current = evaluate_conditions(kind, inputs)
        saved = assessments.get(kind)
        active = states.get(kind, {}).get("active", False)
        stale_worker = not saved or saved["date"] != sessions[-1] or not worker or now - worker["checked_at"] > timedelta(minutes=90)
        status = "insufficient_data" if current["raw_state"] == "insufficient_data" or stale_worker else "alert" if active else "confirming" if current["raw_state"] == "high" else current["raw_state"]
        conditions.append({"kind": kind, **rule, **current, "status": status, "active": active,
                           "changed_on": states.get(kind, {}).get("changed_on"), "evaluated_at": saved["evaluated_at"] if saved else None})
    return {"as_of": sessions[-1], "latest_completed_session": latest_completed, **window,
            "rule_version": RULE_VERSION, "conditions": conditions,
            "feeds": fetch_all("SELECT * FROM market_feed_status ORDER BY feed"),
            "source_schedules": fetch_all("SELECT * FROM source_collection_schedule ORDER BY name"),
            "worker": worker,
            "alerts": fetch_all("SELECT kind,date,subject,status,attempts,sent_at,error FROM market_alert_outbox ORDER BY id DESC LIMIT 20")}
