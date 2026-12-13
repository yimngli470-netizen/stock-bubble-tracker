"""Outbound notifications (SNS email) for crypto regime signals.

Deliberately fail-soft: a notification problem must never break or halt data
collection. Every failure is logged and swallowed, and the caller is told
whether the send succeeded so it can decide whether to retry later.

Configuration (all optional — with no topic ARN set, notifications are simply
disabled, which is what local development wants):
    SNS_TOPIC_ARN   e.g. arn:aws:sns:us-east-2:...:bubble-tracker-signals
    AWS_REGION      defaults to the region embedded in the ARN
"""

from __future__ import annotations

import logging
import os

from app.crypto import execution_dates, signal_weight

LOGGER = logging.getLogger(__name__)

TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "").strip()


def enabled() -> bool:
    return bool(TOPIC_ARN)


def _client():
    import boto3  # imported lazily so the package is optional for local dev

    region = os.getenv("AWS_REGION") or (
        TOPIC_ARN.split(":")[3] if TOPIC_ARN.count(":") >= 4 else None
    )
    return boto3.client("sns", region_name=region)


def publish_result(subject: str, body: str) -> dict:
    """SNS acceptance is not a receipt from the recipient's inbox."""
    if not enabled():
        LOGGER.info("Notifications disabled (no SNS_TOPIC_ARN); would have sent: %s", subject)
        return {"accepted": False, "message_id": None, "error": "Notifications disabled"}
    try:
        # SNS rejects subjects over 100 chars or containing newlines.
        clean = " ".join(subject.split())[:99]
        self_id = _client().publish(TopicArn=TOPIC_ARN, Subject=clean, Message=body)
        LOGGER.info("Sent notification %s (%s)", self_id.get("MessageId"), clean)
        return {"accepted": True, "message_id": self_id.get("MessageId"), "error": None}
    except Exception as exc:
        LOGGER.exception("Failed to publish notification: %s", subject)
        return {"accepted": False, "message_id": None, "error": type(exc).__name__}


def publish(subject: str, body: str) -> bool:
    return publish_result(subject, body)["accepted"]


def format_signal(row: dict) -> tuple[str, str]:
    """Build the (subject, body) for one regime crossing."""
    asset = row["asset"].replace("-USD", "")
    execution, first_return = execution_dates(row["date"])
    subject = f"{asset} trend changed to {row['regime']} — {row['date']}"

    def num(v, fmt="{:,.0f}"):
        return fmt.format(v) if isinstance(v, (int, float)) else "n/a"

    weight = signal_weight(row)
    size = f"{weight:.1f}%" if weight is not None else "unavailable"
    body = f"""{asset} trend changed from {row['prev']} to {row['regime']} at the {row['date']} UTC close.

  close        ${num(row['close'])}
  MA{row['ma_n']:<10} ${num(row['ma_value'])}
  distance     {num(row.get('deviation_pct'), '{:+.2f}')}%
  20d vol      {num(row.get('vol_20_pct'), '{:.0f}')}%
  optional model weight at the next close  {size}

The simulation changes position at the {execution} UTC close. The previous
position earns the move up to that close. The first return using the new
position ends at the {first_return} UTC close.

Two earlier backtests counted a price move before the simulated trade.
See https://github.com/yimngli470-netizen/stock-bubble-tracker/tree/main/research/crypto_ta_lab#execution-timing

Research signal only. No trade has been placed.
"""
    return subject, body
