"""Live acceptance checks. Only aggregate observations enter public evidence.

Run through scripts/scenarios.py in a dedicated assessment deployment. Source
fixtures are synthetic but intentionally alter downstream facts. Checkpoints never
represent an unexecuted cloud scenario as passed.
"""
from __future__ import annotations

import csv
import io
import json
import os
import re
import time
import threading
import traceback
import urllib.error
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path

from .core import UTC, canonical, customer_token, digest, iso, latest, run_key, timestamp, window
from .coordination import Busy, Coordinator
from .extractor import extract, request_page
from .storage import committed, read_json, store


CASES = {
    1: ("Crash after page 50 of 75", ("run",)),
    2: ("One hour of 30% 429 and 10% 5xx", ("run",)),
    3: ("Parallel 14-day backfill versus daily baseline", ("run",)),
    4: ("Refund a 20-day-old order", ("prepare", "refund", "verify")),
    5: ("Five-hour-late items and D-4 correction", ("prepare", "cutoff", "verify")),
    6: ("Inferred customer and product resolution", ("prepare", "inferred", "resolve", "verify")),
    7: ("Mid-month region change", ("prepare", "verify")),
    8: ("0.05% accepted and 5% rejected malformed rows", ("prepare", "accepted", "reject", "verify")),
    9: ("Additive and breaking schema drift", ("prepare", "accepted", "reject", "verify")),
    10: ("Concurrent same-date publication", ("run",)),
    11: ("Analyst denial and audited support lookup", ("run",)),
    12: ("Cross-layer customer erasure", ("prepare", "run")),
}


class Blocked(RuntimeError):
    """A real prerequisite is missing; do not manufacture a passing observation."""


def private_diagnostic(directory, label, error):
    """Full provider error chains belong only in ignored, owner-readable files."""
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    path = Path(directory) / f"{stamp}-{label}.txt"
    descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as output:
        output.writelines(traceback.TracebackException.from_exception(error).format())
    return str(path)


def check(name, actual, expected=True):
    return {"name": name, "passed": actual == expected or canonical(actual) == canonical(expected), "actual": actual, "expected": expected}


def outcome(checks):
    return "INCOMPLETE" if not checks else "PASSED" if all(c["passed"] for c in checks) else "FAILED"


def content_summary(manifest, reader=None):
    """Compare API contents, excluding run-specific pagination cursors and lineage."""
    rows = []
    raw = store("raw")
    for obj in manifest["objects"]:
        data = reader(obj["key"]) if reader else raw.get(obj["key"])
        if digest(data) != obj["sha256"]:
            raise ValueError("raw page checksum mismatch: " + obj["key"])
        rows.extend(json.loads(data)["data"])
    unique = latest(rows, ("order_id",))
    return {"distinct_orders": len(unique), "sha256": digest(canonical(unique)), "pages": manifest["pages"]}


def restore_chaos(backup):
    backup = Path(backup)
    if not backup.exists():
        raise Blocked("No saved chaos configuration exists for this session.")
    state = json.loads(backup.read_text())
    source = store("source")
    if state["present"]:
        source.put("control/chaos.json", bytes.fromhex(state["payload_hex"]))
    elif source.exists("control/chaos.json"):
        source.delete("control/chaos.json")
    Coordinator().release("acceptance-chaos", state["owner"])
    backup.unlink()


@contextmanager
def chaos(configuration, backup=None):
    source, key = store("source"), "control/chaos.json"
    with Coordinator().lease("acceptance-chaos", ttl=7200) as owner:
        previous = source.get(key) if source.exists(key) else None
        if backup:
            with Path(backup).open("x", encoding="utf-8") as output:
                json.dump({"present": previous is not None, "payload_hex": previous.hex() if previous is not None else "", "owner": owner}, output)
        try:
            source.put(key, canonical(configuration))
            yield
        finally:
            if backup:
                restore_chaos(backup)
            elif previous is None:
                source.delete(key)
            else:
                source.put(key, previous)


class Suite:
    def __init__(self, project, session, day, region="us-central1", **options):
        if not re.fullmatch(r"[a-z][a-z0-9-]{5,62}", project):
            raise ValueError("invalid project")
        if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,24}", session):
            raise ValueError("session must contain 1-25 lowercase letters, digits or hyphens")
        self.day = datetime.strptime(day, "%Y-%m-%d").date()
        self.project, self.session, self.region, self.options = project, session, region, options
        self.root = Path("evidence/cloud") / session
        self.private = Path("evidence/private") / session
        self.root.mkdir(parents=True, exist_ok=True)
        self.private.mkdir(parents=True, exist_ok=True)
        os.environ["GOOGLE_CLOUD_PROJECT"] = project
        for layer in ("source", "landing", "raw", "processed", "quarantine", "ops", "audit"):
            os.environ[layer.upper() + "_BUCKET"] = f"{project}-commerce-{layer}"
        for name in ("API_TOKEN", "TOKEN_KEY"):
            os.environ[name + "_SECRET"] = f"projects/{project}/secrets/commerce-{name.lower().replace('_', '-')}/versions/latest"
        self._warehouse = None

    @property
    def warehouse(self):
        if self._warehouse is None:
            from .warehouse import Warehouse
            self._warehouse = Warehouse()
        return self._warehouse

    def sql(self, text, params=None):
        return [dict(row) for row in self.warehouse.execute(text.replace("{project}", self.project), params)]

    def curated_snapshot(self):
        return {name: self.sql(f"SELECT COUNT(*) n,COALESCE(SUM(CAST(FARM_FINGERPRINT(TO_JSON_STRING(t)) AS BIGNUMERIC)),0) fingerprint FROM `{{project}}.curated.{name}` t")
                for name in ("orders", "items", "customer_observations", "product_observations", "dim_customer", "dim_product")}

    def save_state(self, number, value):
        value.update(_project=self.project, _day=str(self.day))
        (self.private / f"scenario-{number:02}.json").write_text(json.dumps(value, default=str), encoding="utf-8")

    def state(self, number):
        path = self.private / f"scenario-{number:02}.json"
        if not path.exists():
            raise Blocked("Run this scenario's prepare phase first, using the same session and day.")
        state = json.loads(path.read_text(encoding="utf-8"))
        if state.get("_project") != self.project or state.get("_day") != str(self.day):
            raise Blocked("Checkpoint project/day differs from its prepare phase.")
        return state

    def published(self):
        run = self.options.get("run_id")
        if not run or not re.fullmatch(r"[a-z0-9_-]{1,64}", run):
            raise Blocked("Supply --run-id for the successfully published checkpoint.")
        rows = self.sql("SELECT state FROM `{project}.ops.runs` WHERE run_id=@run",
                        {"run": ("STRING", run)})
        if not rows or rows[0]["state"] != "SUCCEEDED":
            raise Blocked("The checkpoint run must have completed publication successfully.")
        return run

    def fixture_ids(self, number):
        suffix = int(digest(self.session.encode())[:8], 16)
        return f"SCN-{self.session}-{number}", f"CUST-{900000000000 + suffix * 100 + number}", f"SCN-P-{self.session}-{number}"

    def batch(self, source, rows, label, day=None, pending_at=None, ingest=True):
        from .sources import write_batch
        day = str(day or self.day)
        prefix = f"{source}/date={day}/scenario-{self.session}-{label}"
        metadata = {"date": day, "revision": f"scenario-{self.session}-{label}"}
        if pending_at:
            metadata["available_at"] = iso(pending_at)
        write_batch(store("landing"), prefix, rows, source, metadata, "json" if source == "fx" else "csv")
        if not pending_at and ingest:
            from .ingestion import ingest_files
            ingest_files(day, source)
        return prefix

    def order(self, number, created=None, status="completed", updated=None, total="100.00", suffix=""):
        from .sources import write_batch
        oid, cid, _ = self.fixture_ids(number)
        created = created or iso(timestamp(str(self.day) + "T01:00:00Z"))
        row = {"order_id": oid + suffix, "customer_id": cid, "order_status": status,
               "order_total": total, "currency": "USD", "created_at": created, "updated_at": updated or created}
        prefix = f"orders/hour={row['updated_at'][:13]}/scenario-{self.session}-{number}-{status}{suffix}"
        write_batch(store("source"), prefix, [row], "orders")
        extract(row["updated_at"][:13] + ":00:00Z", revision=f"scn-{self.session}-{number}-{status}{suffix}")
        return row

    def dimensions(self, number, day=None, region="US", consent="Y", tier=None, label="dimensions"):
        _, cid, pid = self.fixture_ids(number)
        day = str(day or self.day)
        customer = {"customer_id": cid, "name": "Synthetic Assessment", "email": "synthetic@example.invalid",
                    "phone": "+1-555-0100", "address": "Synthetic address", "region": region,
                    "segment": "retail", "marketing_consent": consent, "updated_at": day + "T00:00:00Z"}
        if tier:
            customer["loyalty_tier"] = tier
        self.batch("customers", [customer], label, day)
        self.batch("products", [{"product_id": pid, "product_name": "Synthetic assessment item", "category": "Office",
                                  "list_price": "100.00", "updated_at": day + "T00:00:00Z"}], label, day)
        self.batch("fx", [{"date": day, "currency": "USD", "rate_to_usd": "1", "updated_at": day + "T00:00:00Z"}], label, day)

    def items(self, number, day=None, quantity="1", label="items", pending_at=None, breaking=False):
        oid, _, pid = self.fixture_ids(number)
        day = str(day or self.day)
        row = {"order_id": oid, "item_id": "ITEM-1", "product_id": pid, "quantity": quantity,
               "unit_price": "100.00", "updated_at": day + "T03:00:00Z"}
        if breaking:
            row["price"] = row.pop("unit_price")
        return self.batch("items", [row], label, day, pending_at)

    def run(self, number, phase):
        if number not in CASES or phase not in CASES[number][1]:
            raise ValueError("unknown scenario or phase")
        started = iso(datetime.now(UTC))
        try:
            checks, observations = getattr(self, f"case{number}")(phase)
            status = outcome(checks)
        except Blocked as exc:
            status, checks, observations = "BLOCKED", [], {"reason": str(exc)}
        except Exception as exc:
            # Public evidence contains only type and a pointer, never the message.
            private = private_diagnostic(self.private, f"scenario-{number:02}-{phase}", exc)
            status, checks, observations = "ERROR", [], {"exception_type": type(exc).__name__, "private_diagnostics": private}
        report = {"schema_version": 1, "kind": "local-acceptance-test" if os.getenv("LOCAL_ROOT") else "live-cloud-checkpoint", "project": self.project,
                  "session": self.session, "scenario": number, "title": CASES[number][0], "phase": phase,
                  "day": str(self.day), "started_at": started, "completed_at": iso(datetime.now(UTC)),
                  "status": status, "checks": checks, "observations": observations}
        stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
        directory = self.root / f"scenario-{number:02}"
        directory.mkdir(exist_ok=True)
        path = directory / f"{stamp}-{phase}.json"
        path.write_bytes(canonical(report))
        return report, path

    def case1(self, phase):
        start = str(self.day) + "T00:00:00Z"
        revision = f"scn-{self.session}-crash"
        begin, end = window(start, 24)
        prefix = f"orders/start={begin}/run={run_key('orders', begin, end, revision)}"
        # 16,666/16,667 seeded daily orders produce exactly 75 pages at size 225.
        old_size = os.environ.get("PAGE_SIZE")
        os.environ["PAGE_SIZE"] = "225"
        checks = []
        try:
            with chaos({"rate_429": 0, "rate_5xx": 0, "rate_slow": 0, "duplicates": True, "seed": 42}, self.private / "chaos-backup.json"):
                if not os.getenv("LOCAL_ROOT") and self.options.get("resume"):
                    from .acceptance_cloud import resume_extraction_evidence
                    return resume_extraction_evidence(self, start, revision)
                if store("raw").list(prefix + "/"):
                    raise Blocked("This session already attempted its crash test. Use a new session.")
                if not os.getenv("LOCAL_ROOT"):
                    from .acceptance_cloud import cloud_extraction
                    partial = cloud_extraction(self, start, revision, interrupted=True)
                    self.save_state(1, {"partial": partial})
                    checks += [check("cloud_run_job_failed", partial["failed"]),
                               check("interrupted_at_page_50", partial["page_objects"], 50),
                               check("partial_run_unpublished", partial["unpublished"])]
                    from .acceptance_cloud import summarize_extraction
                    recovered = summarize_extraction(self, cloud_extraction(self, start, revision), "recovered")
                    clean = summarize_extraction(self, cloud_extraction(self, start, f"scn-{self.session}-clean"), "clean")
                    checks += [check("total_pages", recovered["pages"], 75),
                               check("same_distinct_order_count", recovered["distinct_orders"], clean["distinct_orders"]),
                               check("same_content_checksum", recovered["sha256"], clean["sha256"])]
                    return checks, {"recovered": recovered, "clean": clean, "execution": "deployed Cloud Run extractor"}
                interrupted = False
                try:
                    extract(start, hours=24, revision=revision, kill_after=50)
                except RuntimeError as exc:
                    if "injected extractor interruption after page 50" not in str(exc):
                        raise
                    interrupted = True
                checks += [check("interrupted_at_page_50", interrupted),
                           check("partial_run_unpublished", not store("raw").exists(prefix + "/_SUCCESS"))]
                recovered = content_summary(extract(start, hours=24, revision=revision))
                clean = content_summary(extract(start, hours=24, revision=f"scn-{self.session}-clean"))
                checks += [check("total_pages", recovered["pages"], 75),
                           check("same_distinct_order_count", recovered["distinct_orders"], clean["distinct_orders"]),
                           check("same_content_checksum", recovered["sha256"], clean["sha256"])]
                return checks, {"recovered": recovered, "clean": clean}
        finally:
            if old_size is None:
                os.environ.pop("PAGE_SIZE", None)
            else:
                os.environ["PAGE_SIZE"] = old_size

    def case2(self, phase):
        duration = self.options.get("duration", 3600)
        if duration < 3600:
            raise Blocked("The PDF requires one actual hour; --duration must be >=3600 seconds.")
        from .secrets import secret
        from urllib.parse import urlencode
        token = secret("API_TOKEN")
        start, end = window(str(self.day) + "T00:00:00Z")
        url = os.environ["ORDERS_URL"] + "/v1/orders?" + urlencode({"updated_after": start, "updated_before": end, "page_size": 500})
        granted, statuses, failures, successes = Counter(), Counter(), 0, 0
        attempts_this_request, maximum_attempts = 0, 0
        coordinator = Coordinator()

        class Meter:
            def permit(inner, key, limit):
                allowed = coordinator.permit(key, limit)
                if allowed:
                    granted[int(time.time())] += 1
                return allowed

        def opener(request, timeout):
            nonlocal attempts_this_request
            attempts_this_request += 1
            try:
                response = urllib.request.urlopen(request, timeout=timeout)
                statuses[response.status] += 1
                return response
            except urllib.error.HTTPError as exc:
                statuses[exc.code] += 1
                raise

        began = time.monotonic()
        with chaos({"rate_429": .30, "rate_5xx": .10, "rate_slow": 0, "duplicates": True, "seed": 42}, self.private / "chaos-backup.json"):
            while time.monotonic() - began < duration:
                attempts_this_request = 0
                try:
                    request_page(url, token, Meter(), opener=opener, request_id=f"scn-{self.session}-chaos")
                    successes += 1
                except RuntimeError:
                    failures += 1
                maximum_attempts = max(maximum_attempts, attempts_this_request)
        elapsed = time.monotonic() - began
        checks = [check("one_hour_elapsed", elapsed >= 3600), check("client_rate_at_most_5_per_second", max(granted.values(), default=0) <= 5),
                  check("429_observed", statuses[429] > 0), check("5xx_observed", statuses[503] > 0),
                  check("success_or_bounded_failure_observed", successes + failures > 0),
                  check("retry_attempts_bounded", 0 < maximum_attempts <= 7)]
        return checks, {"elapsed_seconds": round(elapsed, 2), "configured_429": .30, "configured_5xx": .10,
                        "http_status_counts": dict(statuses), "retry_budget_exhaustions": failures,
                        "maximum_attempts_per_request": maximum_attempts,
                        "maximum_client_requests_in_one_second": max(granted.values(), default=0),
                        "scope": "live API retry/rate probe; exhausted budgets require separate failure-alert evidence"}

    def case3(self, phase):
        # Threads execute HTTP extraction concurrently; identifiers remain local to
        # extract(), and the shared Firestore limiter bounds aggregate API traffic.
        days = [self.day + timedelta(days=n) for n in range(14)]
        checks, results = [], []
        from .secrets import secret
        token, coordinator, granted, mutex = secret("API_TOKEN"), Coordinator(), Counter(), threading.Lock()
        class Meter:
            def permit(inner, key, limit):
                allowed = coordinator.permit(key, limit)
                if allowed:
                    with mutex:
                        granted[int(time.time())] += 1
                return allowed
        meter = Meter()
        def fetch(url):
            return request_page(url, token, meter, request_id=f"scn-{self.session}-backfill")
        with chaos({"rate_429": 0, "rate_5xx": 0, "rate_slow": 0, "duplicates": True, "seed": 42}, self.private / "chaos-backup.json"):
            for day in days:
                daily = content_summary(extract(str(day) + "T00:00:00Z", hours=24, revision=f"scn-{self.session}-daily", fetch=fetch))
                def hourly(hour):
                    return extract(f"{day}T{hour:02}:00:00Z", revision=f"scn-{self.session}-parallel", fetch=fetch)
                with ThreadPoolExecutor(max_workers=4) as pool:
                    manifests = list(pool.map(hourly, range(24)))
                joined = {"objects": [obj for m in manifests for obj in m["objects"]], "pages": sum(m["pages"] for m in manifests)}
                parallel = content_summary(joined)
                checks += [check(f"{day}_nonempty", daily["distinct_orders"] > 0),
                           check(f"{day}_same_count", parallel["distinct_orders"], daily["distinct_orders"]),
                           check(f"{day}_same_content", parallel["sha256"], daily["sha256"])]
                results.append({"day": str(day), "daily": daily, "parallel": parallel})
        checks.append(check("shared_client_rate_at_most_5_per_second", max(granted.values(), default=0) <= 5))
        checks.append(check("live_requests_were_measured", sum(granted.values()) > 0))
        return checks, {"days": results, "parallelism": 4, "maximum_client_requests_in_one_second": max(granted.values(), default=0),
                        "scope": "raw extraction equivalence; attach rate-limit and publication overlap logs from the cloud run"}

    def case4(self, phase):
        oid, cid, _ = self.fixture_ids(4)
        if phase == "prepare":
            created = iso(timestamp(str(self.day - timedelta(days=20)) + "T01:00:00Z"))
            self.dimensions(4, day=self.day - timedelta(days=20))
            self.items(4, day=self.day - timedelta(days=20))
            self.order(4, created=created)
            self.save_state(4, {"created": created})
            return [check("twenty_day_old_fixture_created", True)], {"next": "Publish baseline, then run scenario 4 refund phase using --action refund."}
        state = self.state(4)
        if phase == "refund":
            self.published()
            rows = self.sql("SELECT order_status FROM `{project}.curated.orders` WHERE order_id=@id", {"id": ("STRING", oid)})
            if not rows or rows[0]["order_status"] != "completed":
                raise Blocked("Publish the completed baseline fixture before refunding it.")
            state["baseline"] = self.sql("SELECT COALESCE(SUM(revenue_usd),0) revenue FROM `{project}.marts.daily_sales` WHERE order_date=@day",
                                         {"day": ("DATE", state["created"][:10])})[0]["revenue"]
            state["baseline"] = str(state["baseline"])
            self.order(4, created=state["created"], updated=str(self.day) + "T01:00:00Z", status="refunded")
            self.save_state(4, state)
            return [check("refund_source_event_created", True)], {"next": "Process and publish again, then run verify."}
        if "baseline" not in state:
            raise Blocked("Capture baseline and create refund with the refund phase first.")
        self.published()
        rows = self.sql("SELECT order_status FROM `{project}.curated.orders` WHERE order_id=@id", {"id": ("STRING", oid)})
        revenue = self.sql("SELECT COALESCE(SUM(revenue_usd),0) revenue FROM `{project}.marts.daily_sales` WHERE order_date=@day",
                           {"day": ("DATE", state["created"][:10])})[0]["revenue"]
        status = self.sql("SELECT COUNT(*) n FROM `{project}.ops.partition_status` WHERE partition_date=@day AND run_id=@run",
                          {"day": ("DATE", state["created"][:10]), "run": ("STRING", self.options["run_id"])})[0]["n"]
        return [check("curated_refunded", bool(rows) and rows[0]["order_status"] == "refunded"),
                check("historic_revenue_decreased_by_100", Decimal(state["baseline"]) - Decimal(str(revenue)), Decimal("100")),
                check("historic_status_recomputed", status >= 2)], {"historic_partition": state["created"][:10]}

    def case5(self, phase):
        if phase == "prepare":
            # Live test must be staged before 06:00 UTC; no accelerated fake clock.
            now = datetime.now(UTC)
            # The daily cron's ds is the previous business day. Its partition D
            # cutoff is therefore 06:00 UTC on D+1, not wall-clock D.
            cutoff = timestamp(str(self.day + timedelta(days=1)) + "T06:00:00Z")
            if now >= cutoff:
                raise Blocked("Stage before 06:00 UTC on the day after --day (the business partition date).")
            self.dimensions(5)
            self.order(5)
            prefix = self.items(5, pending_at=cutoff + timedelta(hours=5), label="five-hours-late")
            previous = self.day - timedelta(days=4)
            self.dimensions(5, day=previous, label="d4-dimensions")
            self.order(5, created=str(previous) + "T01:00:00Z", suffix="-d4")
            oid, _, pid = self.fixture_ids(5)
            self.batch("items", [{"order_id": oid + "-d4", "item_id": "ITEM-1", "product_id": pid,
                "quantity": "1", "unit_price": "100", "updated_at": str(previous) + "T03:00:00Z"}], "d4-baseline", previous)
            self.save_state(5, {"prefix": prefix, "available_at": iso(cutoff + timedelta(hours=5)), "cutoff": iso(cutoff)})
            return [check("late_marker_withheld", not store("landing").exists(prefix + "/_SUCCESS"))], {"available_at": iso(cutoff + timedelta(hours=5))}
        state = self.state(5)
        if phase == "cutoff":
            rows = self.sql("SELECT status,last_refresh FROM `{project}.ops.partition_status` WHERE dataset='daily_finance' AND partition_date=@day",
                            {"day": ("DATE", str(self.day))})
            checks = [check("provisional_at_cutoff", bool(rows) and rows[0]["status"] == "PROVISIONAL"),
                      check("cutoff_publication_within_5_minutes", bool(rows) and 0 <= (rows[0]["last_refresh"] - timestamp(state["cutoff"])).total_seconds() <= 300)]
            state["cutoff_passed"] = outcome(checks) == "PASSED"
            previous = self.day - timedelta(days=4)
            baseline = self.sql("SELECT status,last_refresh FROM `{project}.ops.partition_status` WHERE dataset='daily_finance' AND partition_date=@day", {"day": ("DATE", str(previous))})
            if not baseline:
                raise Blocked("D-4 baseline has not been published by the scheduled workflow.")
            state["d4_refresh"] = iso(baseline[0]["last_refresh"])
            oid, _, pid = self.fixture_ids(5)
            state["d4_prefix"] = self.batch("items", [{"order_id": oid + "-d4", "item_id": "ITEM-1", "product_id": pid,
                "quantity": "2", "unit_price": "100", "updated_at": iso(timestamp(state["cutoff"]) + timedelta(minutes=1))}],
                "d4-corrected", previous, ingest=False)
            self.save_state(5, state)
            return checks, {"scope": "Must be produced automatically by the scheduled Airflow workflow."}
        if datetime.now(UTC) < timestamp(state["available_at"]):
            raise Blocked("The real five-hour delay has not elapsed.")
        # Deliberately do not ingest or trigger processing here: automatic discovery
        # and refresh are the behavior this scenario must prove.
        marker = committed(store("raw"), state["prefix"])
        rows = self.sql("SELECT status FROM `{project}.ops.partition_status` WHERE dataset='daily_finance' AND partition_date=@day",
                        {"day": ("DATE", str(self.day))})
        oid, _, _ = self.fixture_ids(5)
        corrected = self.sql("SELECT item_total,reconciliation_status FROM `{project}.curated.orders` WHERE order_id=@id", {"id": ("STRING", oid + "-d4")})
        d4_status = self.sql("SELECT last_refresh FROM `{project}.ops.partition_status` WHERE dataset='daily_finance' AND partition_date=@day", {"day": ("DATE", str(self.day - timedelta(days=4)))})
        return [check("cutoff_checkpoint_passed", state.get("cutoff_passed", False)),
                check("late_file_automatically_ingested", marker is not None),
                check("finance_became_final", bool(rows) and rows[0]["status"] == "FINAL"),
                check("d4_automatically_ingested", bool(state.get("d4_prefix")) and committed(store("raw"), state["d4_prefix"]) is not None),
                check("d4_corrected_total", bool(corrected) and corrected[0]["item_total"] == Decimal("200")),
                check("d4_reconciliation_updated", bool(corrected) and corrected[0]["reconciliation_status"] == "mismatch"),
                check("d4_status_refreshed", bool(d4_status) and d4_status[0]["last_refresh"] > timestamp(state["d4_refresh"]))], {"scope": "Automatic scheduling must be corroborated with DAG run logs."}

    def case6(self, phase):
        oid, cid, pid = self.fixture_ids(6)
        from .secrets import secret
        token = customer_token(cid, secret("TOKEN_KEY"))
        if phase == "prepare":
            self.order(6)
            self.items(6)
            self.batch("fx", [{"date": str(self.day), "currency": "USD", "rate_to_usd": "1", "updated_at": str(self.day) + "T00:00:00Z"}], "unknown-fx")
            self.save_state(6, {})
            return [check("unknown_entity_inputs_committed", True)], {"next": "Process/publish, then capture inferred checkpoint."}
        if phase == "resolve":
            state = self.state(6)
            if not state.get("inferred_passed"):
                raise Blocked("Capture the inferred checkpoint before publishing dimension fixtures.")
            self.dimensions(6, label="resolved")
            return [check("resolving_snapshots_committed", True)], {"next": "Process/publish, then verify."}
        self.published()
        c = self.sql("SELECT is_inferred FROM `{project}.curated.dim_customer` WHERE customer_token=@token AND is_current", {"token": ("STRING", token)})
        p = self.sql("SELECT is_inferred FROM `{project}.curated.dim_product` WHERE product_id=@id AND is_current", {"id": ("STRING", pid)})
        expected = phase == "inferred"
        checks = [check("customer_inferred_state", bool(c) and c[0]["is_inferred"] == expected),
                  check("product_inferred_state", bool(p) and p[0]["is_inferred"] == expected)]
        if expected:
            state = self.state(6)
            state["inferred_passed"] = outcome(checks) == "PASSED"
            self.save_state(6, state)
        else:
            checks.append(check("inferred_checkpoint_executed", self.state(6).get("inferred_passed", False)))
        return checks, {"checkpoint": "inferred" if expected else "resolved"}

    def case7(self, phase):
        oid, cid, _ = self.fixture_ids(7)
        month = self.day.replace(day=1)
        mid = month + timedelta(days=15)
        if phase == "prepare":
            before = self.sql("SELECT region,historical_region_revenue_usd,current_region_revenue_usd FROM `{project}.marts.monthly_region_comparison` WHERE month=@month", {"month": ("DATE", str(month))})
            self.save_state(7, {"baseline": before})
            self.dimensions(7, day=month, region="US", label="region-us")
            self.dimensions(7, day=mid, region="GB", label="region-gb")
            self.order(7, created=str(mid - timedelta(days=1)) + "T01:00:00Z", suffix="-before")
            self.order(7, created=str(mid + timedelta(days=1)) + "T01:00:00Z", total="200.00", suffix="-after")
            _, _, pid = self.fixture_ids(7)
            for day, suffix, price in ((mid - timedelta(days=1), "-before", "100"), (mid + timedelta(days=1), "-after", "200")):
                self.batch("fx", [{"date": str(day), "currency": "USD", "rate_to_usd": "1", "updated_at": str(day) + "T00:00:00Z"}], "region-fx" + suffix, day)
                self.batch("items", [{"order_id": oid + suffix, "item_id": "ITEM-1", "product_id": pid,
                    "quantity": "1", "unit_price": price, "updated_at": str(day) + "T03:00:00Z"}], "region-items" + suffix, day)
            return [check("mid_month_region_inputs_committed", True)], {"next": "Process/publish with run date on/after the second order."}
        self.published()
        before = {r["region"]: r for r in self.state(7)["baseline"]}
        after = {r["region"]: r for r in self.sql("SELECT region,historical_region_revenue_usd,current_region_revenue_usd FROM `{project}.marts.monthly_region_comparison` WHERE month=@month", {"month": ("DATE", str(month))})}
        checks = []
        for region, historic, current in (("US", 100, 0), ("GB", 200, 300)):
            for field, expected in (("historical_region_revenue_usd", historic), ("current_region_revenue_usd", current)):
                delta = Decimal(str(after.get(region, {}).get(field, 0))) - Decimal(str(before.get(region, {}).get(field, 0)))
                checks.append(check(region + "_" + field + "_delta", delta, Decimal(expected)))
        return checks, {"month": str(month), "scope": "Query 6 compared against captured baseline plus known source fixture amounts."}

    def rejected(self, number, expected_error):
        batch = self.options.get("batch_id")
        if not batch:
            raise Blocked("Supply --batch-id for the deliberately rejected Spark batch.")
        from .acceptance_cloud import command_json, logging_messages
        state = command_json("gcloud", "dataproc", "batches", "describe", batch, "--project", self.project, "--region", self.region)
        messages = logging_messages(self.project, batch)
        run = self.options.get("run_id")
        if not run:
            raise Blocked("Supply --run-id used by the rejected Spark batch.")
        state_before = self.state(number)
        current = self.curated_snapshot()
        checks = [check("spark_rejected_batch", state.get("state"), "FAILED"),
                  check("precise_failure_in_logs", expected_error in messages),
                  check("no_processed_commit", not store("processed").exists(f"runs/{run}/_SUCCESS")),
                  check("all_curated_tables_unchanged", current, state_before["curated"])]
        state_before["rejection_verified"] = outcome(checks) == "PASSED"
        self.save_state(number, state_before)
        # An alert policy's existence is not proof a notification fired.
        return checks, {"expected_error": expected_error, "alert_notification": "Attach notification evidence; automated data checks do not prove delivery."}

    def case8(self, phase):
        if phase in {"prepare", "reject"}:
            if phase == "reject" and not self.state(8).get("accepted_passed"):
                raise Blocked("Capture accepted low-rate checkpoint before staging high-rate input.")
            oid, _, pid = self.fixture_ids(8)
            if phase == "prepare":
                self.dimensions(8)
                self.order(8, total="0.00")
            count, bad = 10000, 5 if phase == "prepare" else 500
            rows = [{"order_id": oid, "item_id": f"ITEM-{n}", "product_id": pid,
                     "quantity": "not-a-number" if n < bad else "1", "unit_price": "0",
                     "updated_at": str(self.day) + "T03:00:00Z"} for n in range(count)]
            prefix = self.batch("items", rows, "malformed-low" if phase == "prepare" else "malformed-high")
            if phase == "prepare":
                low_manifest = committed(store("raw"), prefix)
                self.save_state(8, {"low_prefix": prefix, "low_source_run_id": digest(canonical(low_manifest))[:24]})
            else:
                state = self.state(8)
                if not state.get("accepted_passed"):
                    raise Blocked("Capture accepted low-rate checkpoint before staging high-rate input.")
                state["rejected_prefix"] = prefix
                state["curated"] = self.curated_snapshot()
                self.save_state(8, state)
            return [check("controlled_malformed_rows", bad, 5 if phase == "prepare" else 500)], {"rows": count, "bad_fraction": bad / count, "prefix": prefix}
        if phase == "accepted":
            run = self.published()
            paths = [k for k in store("quarantine").list(f"run={run}/items/") if k.endswith(".json")]
            state = self.state(8)
            count = sum(json.loads(line).get("source_run_id") == state["low_source_run_id"]
                        for k in paths for line in store("quarantine").get(k).splitlines() if line.strip())
            checks = [check("five_rows_from_controlled_batch_quarantined", count, 5)]
            state["accepted_passed"] = outcome(checks) == "PASSED"
            self.save_state(8, state)
            return checks, {"controlled_batch_quarantine_rows": count}
        return self.rejected(8, "DQ_GATE_FAILED source=items")

    def case9(self, phase):
        oid, cid, _ = self.fixture_ids(9)
        if phase == "prepare":
            self.dimensions(9, tier="gold", label="additive-loyalty")
            self.save_state(9, {})
            return [check("additive_source_committed", True)], {"next": "Process/publish before accepted checkpoint."}
        if phase == "accepted":
            from .secrets import secret
            self.published()
            token = customer_token(cid, secret("TOKEN_KEY"))
            rows = self.sql("SELECT loyalty_tier FROM `{project}.curated.dim_customer` WHERE customer_token=@token AND is_current", {"token": ("STRING", token)})
            checks = [check("loyalty_tier_flowed_through", bool(rows) and rows[0]["loyalty_tier"] == "gold")]
            state = self.state(9)
            state["accepted_passed"] = outcome(checks) == "PASSED"
            self.save_state(9, state)
            return checks, {}
        if phase == "reject":
            state = self.state(9)
            if not state.get("accepted_passed"):
                raise Blocked("Capture additive acceptance before staging the breaking file.")
            state["rejected_prefix"] = self.items(9, breaking=True, label="breaking-unit-price")
            state["curated"] = self.curated_snapshot()
            self.save_state(9, state)
            return [check("breaking_source_committed", True)], {}
        return self.rejected(9, "SCHEMA_BREAK source=items missing_columns=unit_price")

    def case10(self, phase):
        from .acceptance_cloud import concurrent_publication
        return concurrent_publication(self)

    def case11(self, phase):
        from .acceptance_cloud import persona_checks
        return persona_checks(self)

    def case12(self, phase):
        from .secrets import secret
        from .acceptance_cloud import scan_deleted_subject, require_quiet_sources, command_json
        oid, cid, _ = self.fixture_ids(12)
        token = customer_token(cid, secret("TOKEN_KEY"))
        if phase == "prepare":
            self.dimensions(12)
            self.order(12)
            self.items(12)
            from google.cloud import bigquery
            contacts = f"{self.project}.vault.customer_contacts"
            row = {"customer_token": token, "name": "Synthetic Assessment", "email": "synthetic@example.invalid",
                   "phone": "+1-555-0100", "address": "Synthetic address", "updated_at": str(self.day) + "T00:00:00Z"}
            self.warehouse.bq.load_table_from_json([row], contacts,
                job_config=bigquery.LoadJobConfig(schema=self.warehouse.bq.get_table(contacts).schema)).result()
            self.save_state(12, {})
            return [check("synthetic_deletion_subject_staged", True)], {"next": "Process/publish, pause source schedules and Airflow ingestion, then run erasure."}
        self.published()
        require_quiet_sources(self)
        before = self.sql("SELECT COUNT(*) n FROM `{project}.vault.customer_contacts` WHERE customer_token=@token", {"token": ("STRING", token)})[0]["n"]
        if before != 1:
            raise Blocked("The synthetic deletion subject must exist in the vault before testing removal.")
        # Operators pause source/ingestion schedules before invoking this phase.
        began = datetime.now(UTC)
        command_json("gcloud", "run", "jobs", "execute", "commerce-eraser", "--project", self.project,
                     "--region", self.region, "--wait", "--args=delete,--customer-id," + cid)
        rows = self.sql("SELECT evidence_json FROM `{project}.ops.deletion_evidence` WHERE customer_token=@token AND requested_at>=@began ORDER BY requested_at DESC LIMIT 1",
                        {"token": ("STRING", token), "began": ("TIMESTAMP", began)})
        if not rows:
            raise Blocked("The eraser job returned without a matching BigQuery evidence record.")
        evidence = json.loads(rows[0]["evidence_json"])
        counts = scan_deleted_subject(cid, token, {oid})
        checks = [check(f"{layer}_remaining_subject_rows", n, 0) for layer, n in counts.items()]
        for table in ("curated.orders", "curated.items", "curated.customer_observations", "curated.dim_customer", "vault.customer_contacts"):
            count = self.sql(f"SELECT COUNT(*) n FROM `{{project}}.{table}` WHERE customer_token=@token", {"token": ("STRING", token)})[0]["n"]
            checks.append(check(table + "_remaining_subject_rows", count, 0))
        for table in self.warehouse.bq.list_tables(self.project + ".staging"):
            schema = self.warehouse.bq.get_table(table.reference).schema
            if any(field.name == "customer_token" for field in schema):
                count = self.sql(f"SELECT COUNT(*) n FROM `{{project}}.staging.{table.table_id}` WHERE customer_token=@token", {"token": ("STRING", token)})[0]["n"]
                checks.append(check("staging_" + table.table_id + "_remaining_subject_rows", count, 0))
        recorded = self.sql("SELECT COUNT(*) n FROM `{project}.ops.deletion_evidence` WHERE request_id=@id", {"id": ("STRING", evidence["request_id"])})[0]["n"]
        checks += [check("evidence_record_exists", recorded, 1),
                   check("completed_within_72_hours", (timestamp(evidence["completed_at"]) - timestamp(evidence["requested_at"])).total_seconds() <= 72 * 3600)]
        return checks, {"request_id": evidence["request_id"], "remaining_rows": counts,
                        "retention": "Audit/tombstone evidence retained; BigQuery time travel up to 48 hours; verify again after replay."}

    def retire(self, number):
        """Withdraw only this session's intentionally invalid input after capture.

        Preserve marker/manifest in the same raw bucket. No personal payload is
        copied to evidence or to a different storage classification.
        """
        if number not in (8, 9):
            raise ValueError("Only rejected malformed/schema fixtures can be retired")
        state = self.state(number)
        if not state.get("rejection_verified"):
            raise Blocked("Verify the failed batch before retiring its deliberately invalid input.")
        prefix = state.get("rejected_prefix", "")
        if f"/scenario-{self.session}-" not in prefix:
            raise Blocked("No rejected fixture owned by this session exists.")
        for layer in ("raw", "landing"):
            storage = store(layer)
            for name in ("manifest.json", "_SUCCESS"):
                storage.put(f"scenario-archive/{self.session}/{number}/{name}", storage.get(prefix + "/" + name))
            storage.delete(prefix + "/_SUCCESS")
        return {"withdrawn_prefix": prefix, "archive": f"scenario-archive/{self.session}/{number}"}
