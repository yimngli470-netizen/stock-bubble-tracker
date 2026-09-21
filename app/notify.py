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
    to_long = row["regime"] == "LONG"
    action = "BUY / go long" if to_long else "SELL / move to cash"
    arrow = "closed ABOVE" if to_long else "closed BELOW"

    subject = f"{asset} {'BUY' if to_long else 'SELL'} signal — {row['date']}"

    def num(v, fmt="{:,.0f}"):
        return fmt.format(v) if isinstance(v, (int, float)) else "n/a"

    weight = row.get("overlay_weight_pct")
    body = f"""{asset} regime change: {row['prev']} -> {row['regime']}

ACTION: {action}

The UTC daily close for {row['date']} {arrow} its {row['ma_n']}-day moving average.

  close        ${num(row['close'])}
  MA{row['ma_n']:<10} ${num(row['ma_value'])}
  distance     {num(row.get('deviation_pct'), '{:+.2f}')}%
  20d vol      {num(row.get('vol_20_pct'), '{:.0f}')}%
  size (vol overlay) {num(weight, '{:.0f}')}% of full position

HOW TO ACT
  Execute at the NEXT daily close — that is the backtested convention, and it is
  what the out-of-sample record is based on. Do not chase this intraday.
  You have roughly one day of slack: acting at t+2 costs ~0.07-0.14 Sharpe,
  t+3 or later gives back most of the edge.

REMINDERS
  - The MA cross IS the exit. Do not add a stop-loss or a profit target; both
    were tested and both made the strategy worse.
  - Most individual trades lose a little. The record depends on a handful of
    long holds, so skipping a signal after a run of whipsaws is the reliable
    way to turn this into a losing strategy.
  - Taxable account: sales can realize gains or losses. Short- versus long-term
    treatment depends on each actual tax lot's holding period.

Research only — not investment advice.
"""
    return subject, body
