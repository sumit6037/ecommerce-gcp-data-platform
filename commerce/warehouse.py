"""BigQuery control plane, with a JSON adapter for the local demonstration."""
from __future__ import annotations

import json
import os
import re
import uuid
from datetime import datetime
from pathlib import Path

from .core import UTC, canonical, customer_token, digest, iso
from .storage import store


def staging_suffix(run_id):
    """Keep named run identities while deriving an SQL-safe staging identifier."""
    if isinstance(run_id, str) and re.fullmatch(r"[a-f0-9]{24,64}", run_id):
        return run_id
    if not isinstance(run_id, str) or not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,62}", run_id):
        raise ValueError("invalid run identifier")
    # Preserve existing Airflow staging names; hash other names without collisions
    # from substitutions such as treating a-b and a_b as the same identifier.
    return digest(run_id.encode())[:24]


class Warehouse:
    def __init__(self):
        self.local = bool(os.getenv("LOCAL_ROOT"))
        if not self.local:
            from google.cloud import bigquery
            self.bq = bigquery.Client()
        self.project = os.getenv("GOOGLE_CLOUD_PROJECT", "local")

    def execute(self, sql, params=None):
        from google.cloud import bigquery
        config = bigquery.QueryJobConfig(query_parameters=[
            bigquery.ScalarQueryParameter(k, kind, value) for k, (kind, value) in (params or {}).items()
        ])
        if re.fullmatch(r"[a-z0-9_-]{1,63}", os.getenv("RUN_ID", "")):
            config.labels = {"run_id": os.environ["RUN_ID"]}
        return list(self.bq.query(sql, job_config=config).result())

    def partition_status(self, dataset, day):
        if self.local:
            storage = store("ops")
            key = f"status/{dataset}/{day}.json"
            return json.loads(storage.get(key)) if storage.exists(key) else None
        rows = self.execute(f"SELECT * FROM `{self.project}.ops.partition_status` WHERE dataset=@dataset AND partition_date=@day",
                            {"dataset": ("STRING", dataset), "day": ("DATE", day)})
        return dict(rows[0]) if rows else None

    def freshness(self, dataset):
        if self.local:
            storage = store("ops")
            rows = [json.loads(storage.get(k)) for k in storage.list(f"status/{dataset}/")]
            return {"dataset": dataset, "last_refresh": max((r["last_refresh"] for r in rows), default=None)}
        rows = self.execute(f"SELECT MAX(last_refresh) AS last_refresh, TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(last_refresh), SECOND) AS age_seconds FROM `{self.project}.ops.partition_status` WHERE dataset=@dataset",
                            {"dataset": ("STRING", dataset)})
        return {"dataset": dataset, **dict(rows[0])}

    def lookup(self, customer_id):
        from .secrets import secret
        token = customer_token(customer_id, secret("TOKEN_KEY"))
        if self.local:
            storage = store("vault")
            key = f"customers/{token}.json"
            return json.loads(storage.get(key)) if storage.exists(key) else None
        rows = self.execute(f"SELECT name,email,phone,address FROM `{self.project}.vault.customer_contacts` WHERE customer_token=@token",
                            {"token": ("STRING", token)})
        return dict(rows[0]) if rows else None

    def audit(self, who, customer_id, outcome):
        from .secrets import secret
        row = {"event_id": uuid.uuid4().hex, "who": who,
               "customer_token": customer_token(customer_id, secret("TOKEN_KEY")),
               "looked_up_at": iso(datetime.now(UTC)), "outcome": outcome}
        if self.local:
            store("audit").put(f"lookups/{row['event_id']}.json", canonical(row), create_only=True)
        else:
            errors = self.bq.insert_rows_json(f"{self.project}.ops.lookup_audit", [row], row_ids=[row["event_id"]])
            if errors:
                raise RuntimeError("audit write failed; refusing lookup response")

    def publish_processed(self, manifest: dict):
        """Load unique staging tables, gate them, then commit curated changes + status atomically."""
        if self.local:
            raise RuntimeError("use local-demo for the dependency-free reference pipeline")
        from google.cloud import bigquery
        run_id = manifest["run_id"]
        suffix = staging_suffix(run_id)
        staging = {}
        for table in ("orders", "items", "customer_observations", "product_observations"):
            paths = manifest["tables"].get(table, [])
            name = f"{self.project}.staging.{table}_{suffix}"
            config = bigquery.LoadJobConfig(source_format=bigquery.SourceFormat.PARQUET,
                                           write_disposition="WRITE_TRUNCATE")
            if not paths:
                # Empty batches need the correct schema and must clear an earlier attempt.
                self.execute(f"CREATE OR REPLACE TABLE `{name}` AS SELECT * FROM `{self.project}.curated.{table}` WHERE FALSE")
            else:
                self.bq.load_table_from_uri(paths, name, job_config=config,
                                           job_id=f"load_{table}_{run_id}_{uuid.uuid4().hex[:8]}").result()
            staging[table] = name
        values = {"project": self.project, "run_id": run_id, "run_date": manifest["run_date"],
                  **{f"stage_{k}": v for k, v in staging.items()}}
        # The server-side transaction is bounded by a shared publication lease held by the DAG.
        gate_sql = Path("sql/quality.sql").read_text().format(**values)
        results = [dict(row) for row in self.execute(gate_sql)]
        for result in results:
            result.update(run_id=run_id, checked_at=iso(datetime.now(UTC)))
        errors = self.bq.insert_rows_json(f"{self.project}.ops.dq_results", results)
        if errors:
            raise RuntimeError(f"cannot persist DQ results: {errors}")
        if any(not r["passed"] for r in results):
            raise ValueError("DQ_GATE_FAILED: curated publication blocked")
        self.execute(Path("sql/publish.sql").read_text().format(**values))
        for sql_path in sorted(Path("sql/marts").glob("*.sql")):
            self.execute(sql_path.read_text().format(**values))
            name = re.search(r"marts\.([a-z_]+)", sql_path.read_text())[1]
            table = self.bq.get_table(f"{self.project}.marts.{name}")
            table.schema = [bigquery.SchemaField.from_api_repr({**field.to_api_repr(),
                "description": f"{field.name.replace('_', ' ')}; owner: commerce-engineering; classification: internal"})
                for field in table.schema]
            table.labels = {**(table.labels or {}), "owner": "commerce-engineering", "classification": "internal"}
            self.bq.update_table(table, ["schema", "labels"])
        self.execute(f"UPDATE `{self.project}.ops.runs` SET state='SUCCEEDED', completed_at=CURRENT_TIMESTAMP(),rows_processed=@rows,quarantined_rows=@bad WHERE run_id=@run_id",
                     {"run_id": ("STRING", run_id), "rows": ("INT64", manifest.get("metrics", {}).get("rows_processed", 0)),
                      "bad": ("INT64", manifest.get("metrics", {}).get("quarantined_rows", 0))})

    def record_run(self, run_id, run_date, state, error=None):
        row = {"run_id": run_id, "run_date": run_date, "state": state,
               "started_at": iso(datetime.now(UTC)), "error": error}
        if self.local:
            store("ops").put(f"runs/{run_id}.json", canonical(row))
            return
        self.execute(f"MERGE `{self.project}.ops.runs` t USING (SELECT @id run_id) s ON t.run_id=s.run_id WHEN MATCHED THEN UPDATE SET state=@state,error=@error WHEN NOT MATCHED THEN INSERT(run_id,run_date,state,started_at,error) VALUES(@id,@day,@state,CURRENT_TIMESTAMP(),@error)",
                     {"id": ("STRING", run_id), "day": ("DATE", run_date),
                      "state": ("STRING", state), "error": ("STRING", error)})
