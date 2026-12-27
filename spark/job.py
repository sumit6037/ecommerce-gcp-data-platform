"""Dataproc entry point. Bundle commerce/ in platform.zip via scripts/manage.py package.

Raw history is the correctness baseline: only changed output partitions are written.
At larger scale replace full raw scans with an indexed incremental state table.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
from pathlib import Path
from datetime import datetime
from functools import reduce
from collections import defaultdict

from commerce.core import UTC, canonical, configure_logging, customer_token, digest, enforce_schema
from commerce.secrets import secret
from commerce.storage import committed, store
from commerce.spark_transforms import deduplicate, line_amounts

FIELDS = {
    "orders": ["order_id", "customer_id", "order_status", "order_total", "currency", "created_at", "updated_at"],
    "items": ["order_id", "item_id", "product_id", "quantity", "unit_price", "updated_at"],
    "customers": ["customer_id", "name", "email", "phone", "address", "region", "segment", "marketing_consent", "updated_at", "loyalty_tier"],
    "products": ["product_id", "product_name", "category", "list_price", "updated_at"],
    "fx": ["date", "currency", "rate_to_usd", "updated_at"],
    "customer_history": ["customer_token", "region", "segment", "marketing_consent", "loyalty_tier", "updated_at", "source_run_id", "record_hash"],
}


def main():
    from pyspark.sql import SparkSession, Window, functions as F, types as T
    import yaml
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--run-date", required=True)
    parser.add_argument("--raw-bucket", required=True)
    parser.add_argument("--processed-bucket", required=True)
    parser.add_argument("--quarantine-bucket", required=True)
    parser.add_argument("--token-key-secret", required=True)
    parser.add_argument("--bad-threshold", type=float, default=.01)
    parser.add_argument("--grace-hours", type=int, default=8)
    args = parser.parse_args()
    os.environ.update(RAW_BUCKET=args.raw_bucket, PROCESSED_BUCKET=args.processed_bucket,
                      QUARANTINE_BUCKET=args.quarantine_bucket, TOKEN_KEY_SECRET=args.token_key_secret,
                      RUN_ID=args.run_id, SERVICE="spark")
    configure_logging()
    spark = SparkSession.builder.appName("commerce-" + args.run_id).getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
    spark.conf.set("spark.sql.shuffle.partitions", os.getenv("SPARK_PARTITIONS", "32"))
    raw, processed = store("raw"), store("processed")
    key = secret("TOKEN_KEY")
    tokenize = F.udf(lambda value: customer_token(value, key) if value else None, T.StringType())
    datasets, lineage = {}, {}
    metrics = {"rows_processed": 0, "quarantined_rows": 0}
    for source, fields in FIELDS.items():
        frames = []
        groups = defaultdict(list)
        contract = yaml.safe_load(Path(f"contracts/{source}.yaml").read_text(encoding="utf-8"))
        for marker in raw.list(source + "/"):
            if not marker.endswith("/_SUCCESS"):
                continue
            manifest = committed(raw, marker.rsplit("/", 1)[0])
            enforce_schema(source, manifest["columns"], contract)
            source_run = manifest.get("run_id", digest(canonical(manifest))[:24])
            for obj in manifest["objects"]:
                groups[(tuple(manifest["columns"]), manifest["format"])].append(
                    (f"gs://{args.raw_bucket}/{obj['key']}", source_run))
        # One distributed read per compatible schema, not thousands of per-file Spark actions.
        for (columns, fmt), entries in groups.items():
            schema = T.StructType([T.StructField(field, T.StringType(), True) for field in fields] +
                                  [T.StructField("_corrupt_record", T.StringType(), True)])
            paths = [entry[0] for entry in entries]
            if source == "orders":
                envelope = T.StructType([T.StructField("data", T.ArrayType(schema), True)])
                frame = spark.read.schema(envelope).option("multiLine", True).json(paths).select(F.explode("data").alias("r")).select("r.*")
            elif fmt == "csv":
                # Read each file's actual header order; validate before allowing an optional column.
                actual_schema = T.StructType([T.StructField(c, T.StringType(), True) for c in columns] +
                                             [T.StructField("_corrupt_record", T.StringType(), True)])
                frame = spark.read.schema(actual_schema).option("header", True).option("mode", "PERMISSIVE").option("multiLine", False).csv(paths)
                for field in fields:
                    if field not in frame.columns:
                        frame = frame.withColumn(field, F.lit(None).cast("string"))
            else:
                frame = spark.read.schema(schema).option("multiLine", True).json(paths)
            lineage_frame = spark.createDataFrame(entries, "_source_path string, _batch_run_id string")
            frame = frame.withColumn("_source_path", F.input_file_name()).join(F.broadcast(lineage_frame), "_source_path", "left")
            if "source_run_id" in frame.columns:
                frame = frame.withColumn("source_run_id", F.coalesce("source_run_id", "_batch_run_id"))
            else:
                frame = frame.withColumn("source_run_id", F.col("_batch_run_id"))
            frame = frame.drop("_source_path", "_batch_run_id")
            frame = frame.withColumn("record_hash", F.sha2(F.to_json(F.struct(*[F.col(c) for c in fields])), 256))
            frame = frame.withColumn("updated_at", F.expr("try_cast(updated_at AS TIMESTAMP)"))
            if source == "orders":
                frame = frame.withColumn("created_at", F.expr("try_cast(created_at AS TIMESTAMP)"))
                frame = frame.withColumn("order_total", F.expr("try_cast(order_total AS DECIMAL(20,4))"))
                invalid = F.col("order_id").isNull() | F.col("customer_id").isNull() | F.col("created_at").isNull() | F.col("order_total").isNull() | (F.col("order_total") < 0) | ~F.col("order_status").isin("placed", "completed", "cancelled", "refunded") | ~F.col("currency").isin("USD", "EUR", "GBP", "INR")
                keys = ["order_id"]
            elif source == "items":
                frame = frame.withColumn("quantity_decimal", F.expr("try_cast(quantity AS DECIMAL(20,4))"))
                frame = frame.withColumn("unit_price", F.expr("try_cast(unit_price AS DECIMAL(20,4))"))
                invalid = F.col("order_id").isNull() | F.col("item_id").isNull() | F.col("product_id").isNull() | F.col("quantity_decimal").isNull() | (F.col("quantity_decimal") <= 0) | (F.col("quantity_decimal") != F.floor("quantity_decimal")) | F.col("unit_price").isNull() | (F.col("unit_price") < 0)
                frame = frame.withColumn("quantity", F.col("quantity_decimal").cast("long")).drop("quantity_decimal")
                keys = ["order_id", "item_id"]
            elif source in {"customers", "customer_history"}:
                identity = "customer_id" if source == "customers" else "customer_token"
                invalid = F.col(identity).isNull() | ~F.col("marketing_consent").isin("Y", "N")
                keys = [identity, "updated_at"]
            elif source == "products":
                frame = frame.withColumn("list_price", F.expr("try_cast(list_price AS DECIMAL(20,4))"))
                invalid = F.col("product_id").isNull() | F.col("list_price").isNull() | (F.col("list_price") < 0)
                keys = ["product_id", "updated_at"]
            else:
                frame = frame.withColumn("rate_to_usd", F.expr("try_cast(rate_to_usd AS DECIMAL(20,8))"))
                frame = frame.withColumn("date", F.expr("try_cast(date AS DATE)"))
                invalid = F.col("date").isNull() | F.col("rate_to_usd").isNull() | (F.col("rate_to_usd") <= 0) | ~F.col("currency").isin("USD", "EUR", "GBP", "INR")
                keys = ["date", "currency"]
            invalid = F.coalesce(invalid, F.lit(True)) | F.col("updated_at").isNull() | F.col("_corrupt_record").isNotNull() | F.col("source_run_id").isNull()
            frame = frame.withColumn("invalid", invalid).cache()
            total = frame.count()
            bad = frame.filter("invalid").count()
            metrics["rows_processed"] += total
            metrics["quarantined_rows"] += bad
            if bad:
                # No PII or corrupt raw payload is allowed in quarantine.
                quarantine = frame.filter("invalid").select("source_run_id", "record_hash", F.lit(source).alias("source"),
                                                            F.lit("CONTRACT_VALUE_INVALID").alias("reason_code"))
                quarantine.write.mode("append").json(f"gs://{args.quarantine_bucket}/run={args.run_id}/{source}")
                logging.warning("quarantined source=%s rows=%s total=%s", source, bad, total)
            threshold = min(args.bad_threshold, contract.get("dq", {}).get("bad_fraction_threshold", .01))
            batch_quality = frame.groupBy("source_run_id").agg(F.count("*").alias("total"),
                            F.sum(F.col("invalid").cast("long")).alias("bad")).collect()
            failed = [r for r in batch_quality if r.total and r.bad / r.total > threshold]
            if failed:
                raise ValueError(f"DQ_GATE_FAILED source={source} source_run={failed[0].source_run_id} invalid_fraction={failed[0].bad/failed[0].total}")
            clean = frame.filter("NOT invalid").drop("invalid", "_corrupt_record")
            frames.append(deduplicate(clean, keys))
        if not frames:
            schema = T.StructType([T.StructField(c, T.TimestampType() if c == "updated_at" else T.StringType())
                                  for c in list(dict.fromkeys(fields + ["source_run_id", "record_hash"]))])
            datasets[source] = spark.createDataFrame([], schema)
        else:
            combined = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), frames)
            keys = {"orders": ["order_id"], "items": ["order_id", "item_id"], "customers": ["customer_id", "updated_at"],
                    "products": ["product_id", "updated_at"], "fx": ["date", "currency"],
                    "customer_history": ["customer_token", "updated_at"]}[source]
            datasets[source] = deduplicate(combined, keys)
    orders = datasets["orders"].withColumn("customer_token", tokenize("customer_id")).drop("customer_id")
    deleted = [json.loads(raw.get(k)) for k in raw.list("privacy/deleted/")]
    deleted_tokens = [r["customer_token"] for r in deleted]
    deleted_orders = [oid for r in deleted for oid in r.get("order_ids", [])]
    if deleted_tokens:
        orders = orders.filter(~F.col("customer_token").isin(deleted_tokens))
    orders = orders.withColumn("order_date", F.to_date("created_at"))
    items = line_amounts(datasets["items"])
    if deleted_orders:
        items = items.filter(~F.col("order_id").isin(deleted_orders))
    fx = F.broadcast(datasets["fx"].select(F.col("date").alias("order_date"), "currency", "rate_to_usd"))
    orders = orders.join(fx, ["order_date", "currency"], "left")
    missing_fx = orders.filter("rate_to_usd IS NULL").count()
    if missing_fx:
        logging.warning("MISSING_FX orders=%s; USD amounts remain NULL and finance stays provisional", missing_fx)
    orders = orders.withColumn("order_total_usd", (F.col("order_total") * F.col("rate_to_usd")).cast("decimal(20,4)"))
    totals = items.groupBy("order_id").agg(F.sum("line_total").alias("item_total"))
    orders = orders.join(totals, "order_id", "left").withColumn("reconciliation_status",
        F.when(F.col("item_total").isNull(), "items_pending").when(F.abs(F.col("item_total")-F.col("order_total")) <= .01, "matched").otherwise("mismatch"))
    orders = orders.withColumn("inside_grace", F.col("created_at") + F.expr(f"INTERVAL {args.grace_hours} HOURS") > F.to_timestamp(F.lit(args.run_date + "T06:00:00Z")))
    items = items.join(orders.select("order_id", "order_date", "currency", "rate_to_usd", "customer_token", F.col("created_at").alias("order_created_at")), "order_id", "left")
    items = items.withColumn("order_date", F.coalesce("order_date", F.to_date("updated_at")))
    items = items.withColumn("line_total_usd", (F.col("line_total") * F.col("rate_to_usd")).cast("decimal(20,4)"))
    customers = datasets["customers"].withColumn("customer_token", tokenize("customer_id"))
    if deleted_tokens:
        customers = customers.filter(~F.col("customer_token").isin(deleted_tokens))
    # Vault ingestion is a separate job identity; Spark never writes the vault.
    customer_observations = customers.select("customer_token", "region", "segment", "marketing_consent", "loyalty_tier", "updated_at", "source_run_id", "record_hash")
    history = datasets["customer_history"].select(*customer_observations.columns)
    if deleted_tokens:
        history = history.filter(~F.col("customer_token").isin(deleted_tokens))
    customer_observations = deduplicate(customer_observations.unionByName(history), ["customer_token", "updated_at"])
    product_observations = datasets["products"]

    def intervals(frame, identity):
        validity = Window.partitionBy(identity).orderBy("updated_at")
        return frame.withColumn("valid_to", F.lead("updated_at").over(validity)).withColumn("valid_from",
            F.when(F.row_number().over(validity) == 1, F.to_timestamp(F.lit("1900-01-01"))).otherwise(F.col("updated_at")))

    customer_versions = intervals(customer_observations, "customer_token").alias("c")
    o = orders.alias("o")
    orders = o.join(customer_versions, (F.col("o.customer_token") == F.col("c.customer_token")) &
        (F.col("o.created_at") >= F.col("c.valid_from")) &
        (F.col("c.valid_to").isNull() | (F.col("o.created_at") < F.col("c.valid_to"))), "left").select(
            "o.*", F.coalesce(F.col("c.region"), F.lit("UNKNOWN")).alias("customer_region"),
            F.coalesce(F.col("c.segment"), F.lit("UNKNOWN")).alias("customer_segment"),
            F.col("c.customer_token").isNull().alias("customer_inferred"))
    product_versions = F.broadcast(intervals(product_observations, "product_id")).alias("p")
    i = items.alias("i")
    item_time = F.coalesce(F.col("i.order_created_at"), F.col("i.updated_at"))
    items = i.join(product_versions, (F.col("i.product_id") == F.col("p.product_id")) &
        (item_time >= F.col("p.valid_from")) & (F.col("p.valid_to").isNull() | (item_time < F.col("p.valid_to"))), "left").select(
            "i.*", F.coalesce(F.col("p.product_name"), F.lit("UNKNOWN")).alias("product_name"),
            F.coalesce(F.col("p.category"), F.lit("UNKNOWN")).alias("category"),
            F.col("p.product_id").isNull().alias("product_inferred")).drop("order_created_at")
    outputs = {"orders": orders.drop("rate_to_usd"), "items": items.drop("rate_to_usd"),
               "customer_observations": customer_observations, "product_observations": product_observations}
    manifest = {"run_id": args.run_id, "run_date": args.run_date, "tables": {}, "metrics": metrics}
    for table, frame in outputs.items():
        # Stable fingerprint excludes processing time and run id. Source lineage remains.
        partition_col = "order_date" if table in {"orders", "items"} else "updated_date"
        if partition_col == "updated_date":
            frame = frame.withColumn(partition_col, F.to_date("updated_at"))
        # BigQuery target observation schemas exclude this helper partition column.
        paths = []
        for row in frame.select(partition_col).distinct().collect():
            day = str(row[0])
            partition = frame.filter(F.col(partition_col) == F.lit(day))
            payload = partition.drop(partition_col) if partition_col == "updated_date" else partition
            fingerprints = payload.select(F.xxhash64(F.to_json(F.struct(*sorted(payload.columns)))).alias("h"))
            stats = fingerprints.agg(F.count("h").alias("n"), F.sum(F.col("h").cast("decimal(38,0)")).alias("s"), F.min("h").alias("min"), F.max("h").alias("max")).first().asDict()
            fingerprint = digest(canonical(stats))
            index = f"index/{table}/{day}.json"
            previous = json.loads(processed.get(index)) if processed.exists(index) else None
            if previous and previous["fingerprint"] == fingerprint:
                paths.append(previous["uri"])
                continue
            uri = f"gs://{args.processed_bucket}/data/{table}/date={day}/version={fingerprint}"
            payload.repartition(max(1, min(32, stats["n"] // 250000 + 1))).write.mode("overwrite").option("maxRecordsPerFile", 250000).parquet(uri)
            entry = {"fingerprint": fingerprint, "uri": uri + "/*.parquet"}
            processed.put(index, canonical(entry))
            paths.append(entry["uri"])
        manifest["tables"][table] = paths
    processed.put(f"runs/{args.run_id}/manifest.json", canonical(manifest))
    processed.put(f"runs/{args.run_id}/_SUCCESS", canonical({"sha256": digest(canonical(manifest))}))
    logging.info("spark processing complete run_id=%s", args.run_id)
    spark.stop()


if __name__ == "__main__":
    main()
