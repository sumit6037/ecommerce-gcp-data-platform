"""Small, dependency-free reference run; cloud execution always uses Spark + BigQuery."""
from __future__ import annotations

import csv
import io
import json
import os
from pathlib import Path
from collections import defaultdict
from datetime import timedelta

from .core import canonical, customer_token, digest, enforce_schema, latest, money, reconcile, timestamp, validate_record
from .secrets import secret
from .storage import committed, store
from .warehouse import Warehouse


def read_source(source):
    storage = store("raw")
    rows = []
    for marker in storage.list(source + "/"):
        if not marker.endswith("/_SUCCESS"):
            continue
        manifest = committed(storage, marker.rsplit("/", 1)[0])
        contract = json.loads(Path(f"contracts/{source}.yaml").read_text(encoding="utf-8"))
        enforce_schema(source, manifest["columns"], contract)
        for obj in manifest["objects"]:
            data = storage.get(obj["key"])
            if manifest["format"] == "csv":
                records = list(csv.DictReader(io.StringIO(data.decode())))
            else:
                records = json.loads(data)
                if isinstance(records, dict):
                    records = records["data"]
            for row in records:
                rows.append({**row, "source_run_id": manifest.get("run_id", digest(canonical(manifest))[:24])})
    return rows


def process(day, threshold=.01):
    datasets = {}
    key = secret("TOKEN_KEY")
    run_id = digest(canonical([day, {s: read_source(s) for s in ("orders", "items", "customers", "products", "fx")}]))[:24]
    warehouse = Warehouse()
    warehouse.record_run(run_id, day, "RUNNING")
    try:
        for source in ("orders", "items", "customers", "products", "fx"):
            records = read_source(source)
            good, bad = [], []
            quality = defaultdict(lambda: [0, 0])
            for record in records:
                reasons = validate_record(source, record) if source != "fx" else []
                quality[record["source_run_id"]][0] += 1
                quality[record["source_run_id"]][1] += bool(reasons)
                if reasons:
                    bad.append({"source": source, "record_hash": digest(canonical(record)), "reason_codes": reasons,
                                "source_run_id": record["source_run_id"]})
                else:
                    good.append(record)
            if bad:
                store("quarantine").put(f"{run_id}/{source}.json", canonical(bad))
            if any(total and failures / total > threshold for total, failures in quality.values()):
                raise ValueError(f"DQ_GATE_FAILED source={source}")
            keys = {"orders": ("order_id",), "items": ("order_id", "item_id"),
                    "customers": ("customer_id", "updated_at"), "products": ("product_id", "updated_at"),
                    "fx": ("date", "currency")}[source]
            datasets[source] = latest(good, keys)
        tombstones = set(store("ops").list("tombstones/"))
        datasets["orders"] = [r for r in datasets["orders"] if
                              f"tombstones/{customer_token(r['customer_id'], key)}.json" not in tombstones]
        fx = {(r["date"], r["currency"]): money(r["rate_to_usd"]) for r in datasets["fx"]}
        by_order = defaultdict(list)
        for row in datasets["items"]:
            by_order[row["order_id"]].append(row)
        customers = {r["customer_id"]: r for r in sorted(datasets["customers"], key=lambda r: r["updated_at"])}
        for identity, contact in customers.items():
            token = customer_token(identity, key)
            if f"tombstones/{token}.json" not in tombstones:
                store("vault").put(f"customers/{token}.json", canonical({k: contact[k] for k in ("name", "email", "phone", "address")}))
        output = []
        for row in datasets["orders"]:
            date = row["created_at"][:10]
            rate = fx.get((date, row["currency"]))
            if rate is None:
                raise ValueError(f"MISSING_FX date={date} currency={row['currency']}")
            token = customer_token(row["customer_id"], key)
            contact = customers.get(row["customer_id"])
            enriched = {k: v for k, v in row.items() if k != "customer_id"}
            enriched.update(customer_token=token, order_date=date, order_total_usd=str(money(row["order_total"]) * rate),
                            region=contact["region"] if contact else "UNKNOWN", is_inferred=contact is None,
                            **reconcile(row, by_order[row["order_id"]], timestamp(day + "T06:00:00Z")))
            output.append(enriched)
        # Commit a complete version, then atomically move the local publication pointer.
        storage = store("processed")
        storage.put(f"versions/{run_id}/orders.json", canonical(output))
        storage.put("current.json", canonical({"run_id": run_id, "path": f"versions/{run_id}/orders.json"}))
        partitions = defaultdict(list)
        for row in output:
            partitions[row["order_date"]].append(row)
        for date, rows in partitions.items():
            final = all(r["reconciliation_status"] == "matched" and not r["is_inferred"] for r in rows)
            status = {"dataset": "daily_finance", "partition_date": date, "status": "FINAL" if final else "PROVISIONAL",
                      "last_refresh": day + "T06:00:00Z", "row_count": len(rows), "dq_passed": final, "run_id": run_id}
            store("ops").put(f"status/daily_finance/{date}.json", canonical(status))
        warehouse.record_run(run_id, day, "SUCCEEDED")
        return {"run_id": run_id, "orders": len(output), "partitions": len(partitions)}
    except Exception as exc:
        warehouse.record_run(run_id, day, "FAILED", str(exc))
        raise


def demo():
    from .extractor import extract
    from .ingestion import ingest_files
    from .sources import day_orders, generate_files, seed_orders
    os.environ.setdefault("LOCAL_ROOT", ".local")
    os.environ.setdefault("TOKEN_KEY", "local-demo-key-only-change-in-cloud-0123456789")
    os.environ.setdefault("CUSTOMER_COUNT", "200")
    os.environ.setdefault("PRODUCT_COUNT", "50")
    seed_orders(1000, 2, "2026-12-01T00:00:00Z")
    catalog = json.loads(store("source").get("catalog.json"))
    for day in ("2026-12-01", "2026-12-02"):
        rows = day_orders(day, catalog)
        extract(day + "T00:00:00Z", hours=24, fetch=lambda url, rows=rows: {"data": rows, "next_page_token": None})
        generate_files(day, malformed_rate=0)
        for source in ("items", "customers", "products", "fx"):
            ingest_files(day, source)
    return process("2026-12-02")
