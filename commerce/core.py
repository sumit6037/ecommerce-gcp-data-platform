"""Shared deterministic transformations, contracts and run identity."""
from __future__ import annotations

import hashlib
import hmac
import json
import logging
import os
from contextvars import ContextVar
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

UTC = timezone.utc
RUN_CONTEXT = ContextVar("commerce_run_id", default="")
STATUSES = {"placed", "completed", "cancelled", "refunded"}
CURRENCIES = {"USD", "EUR", "GBP", "INR"}


def timestamp(value: str | datetime) -> datetime:
    result = value if isinstance(value, datetime) else datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is None:
        result = result.replace(tzinfo=UTC)
    return result.astimezone(UTC)


def iso(value: datetime) -> str:
    return timestamp(value).isoformat().replace("+00:00", "Z")


def window(logical_date: str, hours: int = 1) -> tuple[str, str]:
    start = timestamp(logical_date)
    if hours <= 0:
        raise ValueError("hours must be positive")
    return iso(start), iso(start + timedelta(hours=hours))


def canonical(value) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str).encode()


def digest(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def customer_token(customer_id: str, key: str) -> str:
    if len(key.encode()) < 32:
        raise ValueError("tokenization key must contain at least 32 bytes")
    return hmac.new(key.encode(), customer_id.encode(), hashlib.sha256).hexdigest()


def run_key(source: str, start: str, end: str, revision: str = "v1") -> str:
    return digest(canonical([source, iso(timestamp(start)), iso(timestamp(end)), revision]))[:24]


def latest(records: list[dict], keys: tuple[str, ...]) -> list[dict]:
    """A content hash breaks timestamp ties independently of input ordering."""
    chosen = {}
    for record in records:
        key = tuple(record[k] for k in keys)
        rank = (timestamp(record["updated_at"]), digest(canonical(record)))
        if key not in chosen or rank > chosen[key][0]:
            chosen[key] = (rank, record)
    return [chosen[k][1] for k in sorted(chosen)]


def money(value) -> Decimal:
    result = Decimal(str(value))
    if not result.is_finite():
        raise InvalidOperation("non-finite number")
    return result


def validate_record(source: str, row: dict) -> list[str]:
    errors = []
    try:
        timestamp(row["updated_at"])
    except (KeyError, ValueError, TypeError):
        errors.append("INVALID_TIMESTAMP")
    try:
        if source == "orders":
            if not row.get("order_id") or not row.get("customer_id"):
                errors.append("MISSING_KEY")
            timestamp(row["created_at"])
            if row.get("order_status") not in STATUSES:
                errors.append("INVALID_STATUS")
            if row.get("currency") not in CURRENCIES:
                errors.append("INVALID_CURRENCY")
            if money(row["order_total"]) < 0:
                errors.append("INVALID_AMOUNT")
        elif source == "items":
            if not all(row.get(k) for k in ("order_id", "item_id", "product_id")):
                errors.append("MISSING_KEY")
            quantity = money(row["quantity"])
            if quantity <= 0 or quantity != quantity.to_integral_value() or money(row["unit_price"]) < 0:
                errors.append("INVALID_AMOUNT")
        elif source == "customers":
            if not row.get("customer_id"):
                errors.append("MISSING_KEY")
            if row.get("marketing_consent") not in {"Y", "N"}:
                errors.append("INVALID_CONSENT")
        elif source == "products":
            if not row.get("product_id") or money(row["list_price"]) < 0:
                errors.append("INVALID_PRODUCT")
    except (KeyError, ValueError, TypeError, InvalidOperation):
        errors.append("INVALID_VALUE")
    return sorted(set(errors))


def enforce_schema(source: str, columns: list[str], contract: dict) -> None:
    missing = set(contract["required_columns"]) - set(columns)
    if missing:
        raise ValueError(f"SCHEMA_BREAK source={source} missing_columns={','.join(sorted(missing))}")
    unexpected = set(columns) - set(contract["required_columns"]) - set(contract.get("optional_columns", []))
    if unexpected and not contract.get("allow_additive", False):
        raise ValueError(f"SCHEMA_BREAK source={source} unexpected_columns={','.join(sorted(unexpected))}")


def reconcile(order: dict | None, items: list[dict], now: datetime, grace_hours: int = 8) -> dict:
    origin = timestamp(order["created_at"] if order else min(r["updated_at"] for r in items))
    amount = sum((money(r["quantity"]) * money(r["unit_price"]) for r in items), Decimal(0))
    status = "order_pending" if order is None else "items_pending" if not items else (
        "matched" if abs(amount - money(order["order_total"])) <= Decimal("0.01") else "mismatch"
    )
    return {"reconciliation_status": status, "item_total": str(amount),
            "inside_grace": timestamp(now) < origin + timedelta(hours=grace_hours)}


def point_in_time(versions: list[dict], at: str) -> dict | None:
    eligible = [r for r in versions if timestamp(r["valid_from"]) <= timestamp(at)
                and (not r.get("valid_to") or timestamp(at) < timestamp(r["valid_to"]))]
    return max(eligible, key=lambda r: timestamp(r["valid_from"])) if eligible else None


class JsonFormatter(logging.Formatter):
    def format(self, record):
        return json.dumps({"severity": record.levelname, "message": record.getMessage(),
                           "service": os.getenv("SERVICE", "cli"), "run_id": getattr(record, "run_id", RUN_CONTEXT.get() or os.getenv("RUN_ID", "")),
                           "airflow_run_id": os.getenv("AIRFLOW_RUN_ID", ""),
                           "exception": self.formatException(record.exc_info) if record.exc_info else None})


def configure_logging():
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)
