"""Auditable erasure, including raw object manifests and downstream snapshots."""
from __future__ import annotations

import csv
import io
import json
import os
import uuid
from datetime import datetime

from .coordination import Coordinator
from .core import UTC, canonical, customer_token, digest, iso
from .secrets import secret
from .storage import store
from .warehouse import Warehouse


def delete_customer(customer_id):
    token = customer_token(customer_id, secret("TOKEN_KEY"))
    request_id, started = uuid.uuid4().hex, iso(datetime.now(UTC))
    evidence = {"request_id": request_id, "customer_token": token, "requested_at": started, "objects": {},
                "retention": "GCS soft-delete/versioning disabled; BigQuery time travel up to 48h; audit evidence retained"}
    coordinator = Coordinator()
    warehouse = Warehouse()
    with coordinator.lease("warehouse-publication", 3600), coordinator.lease("privacy-erasure", 3600):
        tombstone = {"customer_id": customer_id, "customer_token": token, "request_id": request_id}
        store("raw").put(f"privacy/deleted/{digest(customer_id.encode())}.json", canonical(tombstone))
        store("source").put(f"control/deleted/{digest(customer_id.encode())}.json", canonical(tombstone))
        store("ops").put(f"tombstones/{token}.json", canonical({"request_id": request_id, "at": started}))
        order_ids = set()
        if not warehouse.local:
            warehouse.execute(f"MERGE `{warehouse.project}.ops.tombstones` t USING(SELECT @token customer_token) s ON t.customer_token=s.customer_token WHEN NOT MATCHED THEN INSERT(customer_token,deleted_at,request_id) VALUES(@token,CURRENT_TIMESTAMP(),@id)",
                              {"token": ("STRING", token), "id": ("STRING", request_id)})
            order_ids.update(r.order_id for r in warehouse.execute(f"SELECT order_id FROM `{warehouse.project}.curated.orders` WHERE customer_token=@token", {"token": ("STRING", token)}))
        # Find order IDs before removing any source records, including records not yet curated.
        for layer in ("source", "raw"):
            storage = store(layer)
            for obj_key in storage.list():
                if obj_key.endswith(".json") and not any(s in obj_key for s in ("manifest.json", "control/", "privacy/")):
                    value = json.loads(storage.get(obj_key))
                    rows = value.get("data", []) if isinstance(value, dict) else value if isinstance(value, list) else []
                    order_ids.update(r["order_id"] for r in rows if r.get("customer_id") == customer_id and "order_id" in r)
        tombstone["order_ids"] = sorted(order_ids)
        store("raw").put(f"privacy/deleted/{digest(customer_id.encode())}.json", canonical(tombstone))
        store("source").put(f"control/deleted/{digest(customer_id.encode())}.json", canonical(tombstone))

        def retain(row):
            return row.get("customer_id") != customer_id and row.get("customer_token") != token and row.get("order_id") not in order_ids

        for layer in ("source", "landing", "raw", "processed", "quarantine"):
            storage, changed = store(layer), []
            for obj_key in storage.list():
                if any(part in obj_key for part in ("control/", "privacy/")) or obj_key.endswith(("manifest.json", "_SUCCESS")):
                    continue
                data = storage.get(obj_key)
                replacement = None
                if obj_key.endswith(".csv"):
                    reader = csv.DictReader(io.StringIO(data.decode()))
                    records = list(reader)
                    filtered = [r for r in records if retain(r)]
                    if len(records) != len(filtered):
                        output = io.StringIO(newline="")
                        writer = csv.DictWriter(output, fieldnames=reader.fieldnames)
                        writer.writeheader()
                        writer.writerows(filtered)
                        replacement = output.getvalue().encode()
                elif obj_key.endswith(".json"):
                    value = json.loads(data)
                    records = value.get("data") if isinstance(value, dict) else value if isinstance(value, list) else None
                    if records is not None:
                        filtered = [r for r in records if retain(r)]
                        if len(records) != len(filtered):
                            replacement = canonical({**value, "data": filtered} if isinstance(value, dict) else filtered)
                elif obj_key.endswith(".parquet"):
                    import pyarrow as pa
                    import pyarrow.parquet as pq
                    table = pq.read_table(pa.BufferReader(data))
                    records = table.to_pylist()
                    filtered = [r for r in records if retain(r)]
                    if len(records) != len(filtered):
                        output = pa.BufferOutputStream()
                        pq.write_table(pa.Table.from_pylist(filtered, schema=table.schema), output)
                        replacement = output.getvalue().to_pybytes()
                if replacement is not None:
                    storage.put(obj_key, replacement)
                    changed.append(obj_key)
            # Erasure is an audited exception to raw immutability; repair checksums atomically per marker.
            for manifest_key in [k for k in storage.list() if k.endswith("/manifest.json")]:
                manifest = json.loads(storage.get(manifest_key))
                touched = False
                for obj in manifest.get("objects", []):
                    if obj["key"] in changed:
                        payload = storage.get(obj["key"])
                        obj["sha256"] = digest(payload)
                        if manifest.get("format") == "csv":
                            obj["rows"] = sum(1 for _ in csv.DictReader(io.StringIO(payload.decode())))
                        else:
                            value = json.loads(payload)
                            obj["rows"] = len(value["data"] if isinstance(value, dict) else value)
                        touched = True
                if touched:
                    manifest["row_count"] = sum(o["rows"] for o in manifest["objects"])
                    data = canonical(manifest)
                    storage.put(manifest_key, data)
                    storage.put(manifest_key.rsplit("/", 1)[0] + "/_SUCCESS", canonical({"manifest_sha256": digest(data)}))
            # Fingerprints become invalid after erasure. Recompute on the next Spark replay.
            if layer == "processed":
                for index in storage.list("index/"):
                    storage.delete(index)
            evidence["objects"][layer] = {"rewritten": len(changed), "keys": changed}
        if warehouse.local:
            store("vault").delete(f"customers/{token}.json")
        else:
            project = warehouse.project
            params = {"token": ("STRING", token)}
            warehouse.execute(f"BEGIN TRANSACTION; DELETE FROM `{project}.curated.items` WHERE customer_token=@token; DELETE FROM `{project}.curated.orders` WHERE customer_token=@token; DELETE FROM `{project}.curated.customer_observations` WHERE customer_token=@token; DELETE FROM `{project}.curated.dim_customer` WHERE customer_token=@token; DELETE FROM `{project}.vault.customer_contacts` WHERE customer_token=@token; COMMIT TRANSACTION;", params)
            for table in warehouse.bq.list_tables(project + ".staging"):
                schema = warehouse.bq.get_table(table.reference).schema
                if any(field.name == "customer_token" for field in schema):
                    warehouse.execute(f"DELETE FROM `{project}.staging.{table.table_id}` WHERE customer_token=@token", params)
        evidence["completed_at"] = iso(datetime.now(UTC))
        store("ops").put(f"deletions/{request_id}.json", canonical(evidence))
        if not warehouse.local:
            errors = warehouse.bq.insert_rows_json(f"{warehouse.project}.ops.deletion_evidence", [{
                "request_id": request_id, "customer_token": token, "requested_at": started,
                "completed_at": evidence["completed_at"], "evidence_json": json.dumps(evidence)}])
            if errors:
                raise RuntimeError("deletion completed but BigQuery evidence write failed; inspect ops deletion evidence")
        return evidence
