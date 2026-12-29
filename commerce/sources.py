"""Reproducible upstream simulation with durable, immutable GCS batches."""
from __future__ import annotations

import csv
import io
import json
import math
import os
from datetime import datetime, timedelta
from decimal import Decimal

from .core import UTC, canonical, digest, iso, latest, timestamp
from .storage import committed, publish, read_json, store


def deletion_state():
    storage = store("source")
    records = [read_json(storage, key) for key in storage.list("control/deleted/")]
    return {r["customer_id"] for r in records}, {oid for r in records for oid in r.get("order_ids", [])}


def order(number: int, count=1_000_000, days=60, epoch="2026-10-01T00:00:00Z") -> dict:
    created = timestamp(epoch) + timedelta(seconds=(number - 1) * days * 86400 // count)
    customer_count = int(os.getenv("CUSTOMER_COUNT", "200000"))
    customer = 1 if number % 20 == 0 else 2 + (number * 7919) % (customer_count - 1)
    if number % 997 == 0:
        customer = customer_count + number % 100 + 1
    quantity = 1 + number % 4
    price = Decimal(10 + number % 200) + Decimal("0.25")
    return {"order_id": f"ORD-{number}", "customer_id": f"CUST-{customer}",
            "order_status": "completed" if number % 10 else "placed",
            "order_total": str(price * quantity), "currency": ["USD", "EUR", "GBP", "INR"][number % 4],
            "created_at": iso(created), "updated_at": iso(created)}


def write_batch(storage, prefix, rows, source, metadata=None, fmt="json"):
    deleted_customers, deleted_orders = deletion_state() if source != "customer_history" else (set(), set())
    rows = [r for r in rows if r.get("customer_id") not in deleted_customers and r.get("order_id") not in deleted_orders]
    if committed(storage, prefix):
        return
    if fmt == "csv":
        columns = list(rows[0]) if rows else (["order_id", "item_id", "product_id", "quantity", "unit_price", "updated_at"] if source == "items" else [])
        stream = io.StringIO(newline="")
        writer = csv.DictWriter(stream, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)
        data = stream.getvalue().encode()
        if source == "items":
            lines = data.decode().splitlines()
            for index in range(1, len(lines)):
                if "not-a-number" in lines[index] and index % 3 == 0:
                    lines[index] = ','.join(lines[index].split(',')[:-2])
                elif "not-a-number" in lines[index] and index % 3 == 1:
                    lines[index] = lines[index].replace(',', ',"unclosed-', 1)
            data = ('\r\n'.join(lines) + '\r\n').encode()
    else:
        columns = list(rows[0]) if rows else []
        data = canonical(rows)
    # Content-addressed attempt directory makes interrupted writes safe to repeat.
    object_key = f"{prefix}/objects/{digest(data)}.{fmt}"
    storage.put(object_key, data)
    if metadata and metadata.get("available_at") and timestamp(metadata["available_at"]) > datetime.now(UTC):
        manifest = {"source": source, "columns": columns, "format": fmt, "row_count": len(rows),
                    **metadata, "objects": [{"key": object_key, "sha256": digest(data), "rows": len(rows)}]}
        storage.put(prefix + "/manifest.json", canonical(manifest))
        storage.put(f"pending/{digest(prefix.encode())}.json", canonical({"prefix": prefix, "available_at": metadata["available_at"]}))
        return
    if storage.exists(prefix + "/manifest.json"):
        storage.delete(prefix + "/manifest.json")
    publish(storage, prefix, [{"key": object_key, "sha256": digest(data), "rows": len(rows)}],
            {"source": source, "columns": columns, "format": fmt, "row_count": len(rows), **(metadata or {})})


def seed_orders(count=1_000_000, days=60, epoch="2026-10-01T00:00:00Z"):
    storage = store("source")
    rows = []
    hour = None
    for n in range(1, count + 1):
        row = order(n, count, days, epoch)
        partition = row["updated_at"][:13]
        if hour is not None and partition != hour:
            write_batch(storage, f"orders/hour={hour}/seed", rows, "orders")
            rows = []
        hour = partition
        rows.append(row)
    if rows:
        write_batch(storage, f"orders/hour={hour}/seed", rows, "orders")
    storage.put("catalog.json", canonical({"count": count, "days": days, "epoch": epoch}))


def day_orders(day, catalog):
    start = timestamp(catalog["epoch"])
    offset = (timestamp(day + "T00:00:00Z") - start).total_seconds()
    low = max(1, math.ceil(offset * catalog["count"] / (catalog["days"] * 86400)) + 1)
    high = min(catalog["count"], math.ceil((offset + 86400) * catalog["count"] / (catalog["days"] * 86400)))
    rows = [order(n, catalog["count"], catalog["days"], catalog["epoch"]) for n in range(low, high + 1)]
    storage = store("source")
    for marker in storage.list(f"orders/hour={day}T"):
        if "/advance-" in marker and marker.endswith("/_SUCCESS"):
            manifest = committed(storage, marker.rsplit("/", 1)[0])
            for obj in manifest["objects"]:
                rows.extend(r for r in read_json(storage, obj["key"]) if r["created_at"][:10] == day)
    return latest(rows, ("order_id",))


def generate_files(day: str, source="all", correction=False, malformed_rate=0.0005, drift="none", repair=False):
    if repair and (source != "items" or correction or malformed_rate != 0 or drift != "none"):
        raise ValueError("repair requires clean items without correction or drift")
    storage = store("landing")
    catalog = json.loads(store("source").get("catalog.json"))
    customers = int(os.getenv("CUSTOMER_COUNT", "200000"))
    products = int(os.getenv("PRODUCT_COUNT", "5000"))
    daily_index = (timestamp(day + "T00:00:00Z") - timestamp(catalog["epoch"])).days
    revision = f"{'repaired-v1' if repair else 'corrected' if correction else 'original'}-{drift}-{malformed_rate}"
    metadata = {"date": day, "revision": revision, "updated_at": day + "T01:00:00Z"}
    if source in {"all", "items"}:
        rows = []
        deleted_customers, deleted_orders = deletion_state()
        for entry in day_orders(day, catalog):
            if entry["customer_id"] in deleted_customers or entry["order_id"] in deleted_orders:
                continue
            n = int(entry["order_id"].split("-")[1])
            product = products + n % 100 + 1 if n % 991 == 0 else n % products + 1
            row = {"order_id": entry["order_id"], "item_id": "ITEM-1", "product_id": f"P{product}",
                   "quantity": 1 + n % 4 + int(correction), "unit_price": str(Decimal(10 + n % 200) + Decimal("0.25")),
                   "updated_at": iso(timestamp(entry["updated_at"]) + timedelta(days=1 if correction else 0))}
            if repair:
                # Restore this synthetic source's one-line order from its source
                # total, preserving older bad revisions as recovery evidence.
                quantity = Decimal(entry["order_total"]) / Decimal(row["unit_price"])
                if quantity <= 0 or quantity != quantity.to_integral_value():
                    raise ValueError(f"cannot repair non-integral source order {entry['order_id']}")
                row["quantity"] = int(quantity)
                row["updated_at"] = iso(timestamp(entry["updated_at"]) + timedelta(days=2))
            # Deterministic sample, not random per execution.
            if int(digest(str(n).encode())[:8], 16) / 2**32 < malformed_rate:
                row["quantity"] = "not-a-number"
            if drift == "breaking":
                row["price"] = row.pop("unit_price")
            rows.append(row)
        item_metadata = dict(metadata)
        delay = int(os.getenv("ITEMS_DELAY_HOURS", "0"))
        if not 0 <= delay <= 6:
            raise ValueError("ITEMS_DELAY_HOURS must be between 0 and 6")
        if delay:
            item_metadata["available_at"] = iso(timestamp(day + "T02:00:00Z") + timedelta(days=1, hours=delay))
        write_batch(storage, f"items/date={day}/{revision}", rows, "items", item_metadata, "csv")
    if source in {"all", "customers"}:
        rows = []
        extra = 100 if daily_index >= 2 else 0
        for n in range(1, customers + extra + 1):
            # Every day a different 0.5% changes; past snapshots remain reproducible.
            changes = max(0, (daily_index - n % 200) // 200 + 1)
            region = ["US", "GB", "DE", "IN"][(n + changes) % 4]
            row = {"customer_id": f"CUST-{n}", "name": f"Synthetic Customer {n}",
                   "email": f"customer{n}@example.invalid", "phone": f"+1-202-555-{n % 10000:04}",
                   "address": f"{n} Synthetic Street", "region": region,
                   "segment": "retail" if n % 3 else "business", "marketing_consent": "N" if changes % 2 else "Y",
                   "updated_at": day + "T00:00:00Z"}
            if drift == "additive":
                row["loyalty_tier"] = "gold" if n % 5 == 0 else "standard"
            rows.append(row)
        write_batch(storage, f"customers/date={day}/{revision}", rows, "customers", metadata, "csv")
    if source in {"all", "products"}:
        rows = [{"product_id": f"P{n}", "product_name": f"Synthetic Product {n}",
                 "category": ["Home", "Office", "Electronics"][((n + daily_index // 7) % 3)],
                 "list_price": str(10 + n % 200 + daily_index // 7), "updated_at": day + "T00:00:00Z"}
                for n in range(1, products + (100 if daily_index >= 7 else 0) + 1)]
        write_batch(storage, f"products/date={day}/{revision}", rows, "products", metadata, "csv")
    if source in {"all", "fx"}:
        rows = [{"date": day, "currency": currency, "rate_to_usd": rate, "updated_at": day + "T00:00:00Z"}
                for currency, rate in {"USD": "1", "EUR": "1.08", "GBP": "1.27", "INR": "0.012"}.items()]
        write_batch(storage, f"fx/date={day}/{revision}", rows, "fx", metadata)


def advance_orders(at: str, count=100):
    """A scheduler invokes this job; events include new orders and 20-day-old changes."""
    storage = store("source")
    catalog = json.loads(storage.get("catalog.json"))
    clock = timestamp(at)
    nbase = catalog["count"] + int((clock - timestamp(catalog["epoch"])).total_seconds())
    rows = []
    for offset in range(count):
        row = order(nbase + offset, catalog["count"], catalog["days"], catalog["epoch"])
        row.update(created_at=iso(clock), updated_at=iso(clock), order_status="placed")
        rows.append(row)
    historical = day_orders((clock - timedelta(days=20)).date().isoformat(), catalog)
    for row in historical[:count]:
        row.update(order_status="refunded", updated_at=iso(clock))
        rows.append(row)
    write_batch(storage, f"orders/hour={iso(clock)[:13]}/advance-{iso(clock)}", rows, "orders")


def release_pending(now=None):
    storage = store("landing")
    now = timestamp(now) if now else datetime.now(UTC)
    released = []
    for key in storage.list("pending/"):
        pending = read_json(storage, key)
        if timestamp(pending["available_at"]) > now:
            continue
        prefix = pending["prefix"]
        manifest = read_json(storage, prefix + "/manifest.json")
        for obj in manifest["objects"]:
            if digest(storage.get(obj["key"])) != obj["sha256"]:
                raise ValueError(f"pending file checksum mismatch: {obj['key']}")
        if not storage.exists(prefix + "/_SUCCESS"):
            storage.put(prefix + "/_SUCCESS", canonical({"manifest_sha256": digest(canonical(manifest)),
                        "row_count": manifest["row_count"]}), create_only=True)
        storage.delete(key)
        released.append(prefix)
    return released
