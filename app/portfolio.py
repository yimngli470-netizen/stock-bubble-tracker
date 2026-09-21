"""Private, manually maintained portfolio snapshot. No execution or tax advice."""
from __future__ import annotations

import hmac
import os
from datetime import date
from pathlib import Path
import secrets
from typing import Literal

from fastapi import Header, HTTPException
from psycopg.types.json import Jsonb
from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.db import fetch_one, get_conn


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


class Holding(StrictModel):
    symbol: str = Field(min_length=1, max_length=32, pattern=r"^[A-Za-z0-9 .+\-]+$")
    weight_pct: float = Field(ge=0, le=100)
    asset_class: Literal["core_equity", "equity", "crypto", "long_bonds", "cash", "gold", "other"]
    note: str = Field(default="", max_length=240)


class EmployerExposure(StrictModel):
    company: str = Field(default="", max_length=80)
    vested_usd: float | None = Field(default=None, ge=0, le=1e12)
    unvested_usd: float | None = Field(default=None, ge=0, le=1e12)
    next_12m_vesting_usd: float | None = Field(default=None, ge=0, le=1e12)
    note: str = Field(default="", max_length=500)


class Portfolio(StrictModel):
    as_of: date
    value_usd: float | None = Field(default=None, gt=0, le=1e12)
    account_type: Literal["unknown", "taxable", "retirement", "mixed"] = "unknown"
    tax_residency: str = Field(default="", max_length=80)
    horizon_years: int = Field(default=10, ge=1, le=60)
    drawdown_tolerance_pct: float = Field(default=30, gt=0, le=100)
    equity_floor_pct: float = Field(default=0, ge=0, le=100)
    holdings: list[Holding] = Field(default_factory=list, max_length=200)
    remainder_note: str = Field(default="Unreconciled", max_length=240)
    employer: EmployerExposure = Field(default_factory=EmployerExposure)

    @model_validator(mode="after")
    def reconcile(self):
        symbols = [h.symbol.strip().upper() for h in self.holdings]
        if any(not symbol for symbol in symbols) or len(set(symbols)) != len(symbols):
            raise ValueError("Holding names must be nonempty and unique")
        if sum(h.weight_pct for h in self.holdings) > 100.000001:
            raise ValueError("Holdings exceed 100% of the investment portfolio")
        if self.as_of > date.today():
            raise ValueError("Snapshot date cannot be in the future")
        return self


class PortfolioUpdate(StrictModel):
    revision: int = Field(ge=0)
    portfolio: Portfolio


def access_key() -> str:
    configured = os.getenv("PORTFOLIO_ACCESS_KEY")
    if configured:
        return configured
    path = Path(os.getenv("PORTFOLIO_KEY_FILE", ".local/portfolio-key"))
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        return path.read_text().strip()
    with os.fdopen(fd, "w") as stream:
        key = secrets.token_urlsafe(32)
        stream.write(key)
    return key


def require_access(authorization: str | None = Header(default=None)) -> None:
    supplied = (authorization or "").removeprefix("Bearer ")
    if not supplied or not hmac.compare_digest(supplied.encode(), access_key().encode()):
        raise HTTPException(401, "Portfolio access key required")


def read_portfolio() -> dict:
    row = fetch_one("SELECT payload, revision, updated_at FROM portfolio_state WHERE id = 1")
    if not row:
        return {"portfolio": None, "revision": 0, "updated_at": None}
    return {"portfolio": row["payload"], "revision": row["revision"], "updated_at": row["updated_at"]}


def save_portfolio(update: PortfolioUpdate) -> dict:
    payload = update.portfolio.model_dump(mode="json")
    with get_conn() as conn:
        with conn.cursor() as cur:
            if update.revision == 0:
                cur.execute(
                    "INSERT INTO portfolio_state (id, payload, revision) VALUES (1, %s, 1) "
                    "ON CONFLICT (id) DO NOTHING RETURNING revision", (Jsonb(payload),))
            else:
                cur.execute(
                    "UPDATE portfolio_state SET payload = %s, revision = revision + 1, updated_at = NOW() "
                    "WHERE id = 1 AND revision = %s RETURNING revision",
                    (Jsonb(payload), update.revision),)
            if cur.fetchone() is None:
                raise HTTPException(409, "A newer snapshot exists. Reload before saving.")
        conn.commit()
    return read_portfolio()
