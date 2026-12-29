"""Cloud Run jobs: source generation, vault loading and publication."""
import argparse
import json
import logging
import os
import uuid
import time
from datetime import datetime, timedelta

from .core import UTC, canonical, configure_logging, customer_token, latest
from .coordination import Coordinator
from .secrets import secret
from .storage import store


def vault_load(day):
    from google.cloud import bigquery
    from .local import read_source
    bq = bigquery.Client()
    project = os.environ["GOOGLE_CLOUD_PROJECT"]
    key = secret("TOKEN_KEY")
    tombstones = {r.customer_token for r in bq.query(f"SELECT customer_token FROM `{project}.ops.tombstones`").result()}
    from .sources import write_batch
    from .core import digest
    observations = latest(read_source("customers"), ("customer_id", "updated_at"))
    history = []
    for row in observations:
        token = customer_token(row["customer_id"], key)
        if token in tombstones:
            continue
        safe = {"customer_token": token, **{k: row.get(k) for k in
                ("region", "segment", "marketing_consent", "loyalty_tier", "updated_at", "source_run_id")}}
        safe["record_hash"] = digest(canonical(safe))
        history.append(safe)
    if history:
        revision = digest(canonical(history))[:24]
        write_batch(store("raw"), f"customer_history/date={day}/revision={revision}", history,
                    "customer_history", {"date": day})
    rows = []
    for row in latest(observations, ("customer_id",)):
        token = customer_token(row["customer_id"], key)
        if token not in tombstones:
            rows.append({"customer_token": token, **{k: row[k] for k in ("name", "email", "phone", "address", "updated_at")}})
    stage = f"{project}.vault.load_{uuid.uuid4().hex}"
    if not rows:
        return
    schema = bq.get_table(f"{project}.vault.customer_contacts").schema
    bq.load_table_from_json(rows, stage, job_config=bigquery.LoadJobConfig(schema=schema)).result()
    try:
        bq.query(f"MERGE `{project}.vault.customer_contacts` t USING `{stage}` s ON t.customer_token=s.customer_token WHEN MATCHED AND s.updated_at>=t.updated_at THEN UPDATE SET name=s.name,email=s.email,phone=s.phone,address=s.address,updated_at=s.updated_at WHEN NOT MATCHED THEN INSERT ROW").result()
    finally:
        bq.delete_table(stage, not_found_ok=True)


def main():
    from .sources import advance_orders, generate_files, seed_orders
    from .extractor import extract
    configure_logging()
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["seed", "generate", "repair-items", "advance", "extract", "vault", "publish", "delete", "release"])
    parser.add_argument("--start")
    parser.add_argument("--end")
    parser.add_argument("--date", default=os.getenv("LOGICAL_DATE"))
    parser.add_argument("--source", default=os.getenv("SOURCE", "all"))
    parser.add_argument("--run-id", default=os.getenv("RUN_ID"))
    parser.add_argument("--customer-id")
    parser.add_argument("--publication-hold-seconds", type=int, default=0,
                        help="Acceptance test: hold the publication lease before writing (0-300 seconds)")
    parser.add_argument("--correction", action="store_true")
    parser.add_argument("--drift", choices=["none", "additive", "breaking"], default="none")
    parser.add_argument("--malformed-rate", type=float, default=.0005)
    parser.add_argument("--revision", default=os.getenv("EXTRACTION_REVISION", "v1"))
    parser.add_argument("--hours", type=int, default=1)
    parser.add_argument("--page-size", type=int, default=int(os.getenv("PAGE_SIZE", "500")))
    parser.add_argument("--kill-after-page", type=int, default=int(os.getenv("KILL_AFTER_PAGE", "0")))
    args = parser.parse_args()
    if not 0 <= args.publication_hold_seconds <= 300 or (args.publication_hold_seconds and args.command != "publish"):
        parser.error("--publication-hold-seconds requires publish and a value from 0 to 300")
    if not 1 <= args.hours <= 24 or not 1 <= args.page_size <= 5000 or args.kill_after_page < 0:
        parser.error("--hours must be 1-24, --page-size 1-5000, --kill-after-page nonnegative")
    if args.run_id:
        os.environ["RUN_ID"] = args.run_id
    os.environ["SERVICE"] = "job-" + args.command
    day = (args.date or (datetime.now(UTC) - timedelta(days=int(os.getenv("SOURCE_DAY_OFFSET", "0")))).date().isoformat())[:10]
    if args.command == "seed":
        seed_orders(int(os.getenv("ORDER_COUNT", "1000000")), int(os.getenv("HISTORY_DAYS", "60")), os.getenv("SOURCE_EPOCH", "2026-10-01T00:00:00Z"))
        if os.getenv("SEED_FILES", "true") == "true":
            epoch = datetime.fromisoformat(os.getenv("SOURCE_EPOCH", "2026-10-01T00:00:00Z").replace("Z", "+00:00"))
            for offset in range(int(os.getenv("HISTORY_DAYS", "60"))):
                generate_files((epoch + timedelta(days=offset)).date().isoformat())
    elif args.command == "repair-items":
        if not args.start or not args.end:
            parser.error("repair-items requires --start and --end YYYY-MM-DD")
        start, end = datetime.strptime(args.start, "%Y-%m-%d"), datetime.strptime(args.end, "%Y-%m-%d")
        if start > end:
            parser.error("start must be <= end")
        while start <= end:
            repair_day = start.date().isoformat()
            generate_files(repair_day, "items", malformed_rate=0, repair=True)
            logging.info("repaired synthetic items date=%s", repair_day)
            start += timedelta(days=1)
    elif args.command == "advance":
        advance_orders(args.date or datetime.now(UTC).replace(minute=0, second=0, microsecond=0).isoformat())
    elif args.command == "generate":
        if args.source == "products" and not args.date:
            day = datetime.now(UTC).date().isoformat()
        # A source-clock job may use wall time; extraction windows never do.
        generate_files(day, args.source, args.correction, args.malformed_rate, args.drift)
        if args.source == "fx" and not args.date:
            generate_files(datetime.now(UTC).date().isoformat(), "fx", False, 0, "none")
        if os.getenv("AUTO_CORRECTIONS", "false") == "true" and args.source in {"all", "items"}:
            corrected = (datetime.fromisoformat(day) - timedelta(days=4)).date().isoformat()
            generate_files(corrected, "items", True, args.malformed_rate, args.drift)
    elif args.command == "extract":
        if not args.date:
            parser.error("extract requires --date (Airflow logical date)")
        os.environ["PAGE_SIZE"] = str(args.page_size)
        extract(args.date, hours=args.hours, revision=args.revision, kill_after=args.kill_after_page or None)
    elif args.command == "release":
        from .sources import release_pending
        release_pending()
    elif args.command == "vault":
        vault_load(day)
    elif args.command == "publish":
        from .warehouse import Warehouse
        if not args.run_id:
            parser.error("publish requires --run-id")
        manifest = json.loads(store("processed").get(f"runs/{args.run_id}/manifest.json"))
        from .core import digest
        marker = json.loads(store("processed").get(f"runs/{args.run_id}/_SUCCESS"))
        if marker["sha256"] != digest(canonical(manifest)):
            raise ValueError("processed manifest checksum mismatch")
        with Coordinator().lease("warehouse-publication", 3600):
            if args.publication_hold_seconds:
                logging.info("acceptance publication lease acquired; holding seconds=%s", args.publication_hold_seconds)
                time.sleep(args.publication_hold_seconds)
            warehouse = Warehouse()
            warehouse.record_run(args.run_id, day, "PUBLISHING")
            try:
                warehouse.publish_processed(manifest)
            except Exception as exc:
                warehouse.record_run(args.run_id, day, "FAILED", str(exc))
                raise
    elif args.command == "delete":
        from .privacy import delete_customer
        if not args.customer_id:
            parser.error("delete requires --customer-id")
        delete_customer(args.customer_id)
    logging.info("job finished command=%s date=%s", args.command, day)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        logging.exception("job failed")
        raise
