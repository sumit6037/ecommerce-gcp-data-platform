"""Cloud adapters used by the live acceptance runner. Never persist raw HTTP bodies."""
from __future__ import annotations

import csv
import io
import json
import re
import subprocess
import time
import urllib.error
import urllib.request
from datetime import datetime

from .core import UTC, canonical, digest
from .storage import store


def cloud_extraction(suite, logical_date, revision, interrupted=False):
    """Exercise the deployed extractor's attached identity and container failure."""
    from .core import run_key, window
    from .storage import committed
    start, end = window(logical_date, 24)
    identity = run_key("orders", start, end, revision)
    prefix = f"orders/start={start}/run={identity}"
    args = f"extract,--date,{logical_date},--hours,24,--page-size,225,--revision,{revision},--kill-after-page,{50 if interrupted else 0}"
    result = subprocess.run(["gcloud", "run", "jobs", "execute", "commerce-extractor", "--project", suite.project,
                             "--region", suite.region, "--wait", "--args=" + args], capture_output=True, text=True)
    if interrupted:
        return {"failed": result.returncode != 0,
                "page_objects": sum(k.endswith(".json") for k in store("raw").list(prefix + "/pages/")),
                "unpublished": not store("raw").exists(prefix + "/_SUCCESS")}
    if result.returncode:
        raise RuntimeError("Deployed extractor failed; inspect its execution logs before continuing")
    manifest = committed(store("raw"), prefix)
    if not manifest:
        raise RuntimeError("Extractor job completed without a valid committed manifest")
    return manifest


def command_json(*args):
    result = subprocess.run([*args, "--format=json"], capture_output=True, text=True, check=True)
    return json.loads(result.stdout or "null")


def logging_messages(project, batch):
    if not all(c.isalnum() or c == "-" for c in batch):
        raise ValueError("invalid batch ID")
    rows = command_json("gcloud", "logging", "read",
                        f'resource.type="cloud_dataproc_batch" AND resource.labels.batch_id="{batch}"',
                        "--project", project, "--limit", "1000", "--order", "desc")
    return "\n".join(str(r.get("textPayload", "")) + " " + str(r.get("jsonPayload", {}).get("message", "")) + " " + str(r.get("jsonPayload", {}).get("exception", "")) for r in rows)


def process(suite, run_id, stop_airflow=False):
    """Submit without a blocking log stream. Resuming never creates a second batch."""
    from .acceptance import Blocked
    from .warehouse import staging_suffix
    staging_suffix(run_id)
    if not re.fullmatch(r"[a-z][a-z0-9-]{3,62}", run_id):
        raise ValueError("run ID must also be a valid lowercase Dataproc batch ID")
    project, region = suite.project, suite.region
    if stop_airflow:
        subprocess.run(["gcloud", "compute", "instances", "stop", "commerce-airflow", "--project", project,
                        "--zone", region + "-a"], check=True)
    args = ["gcloud", "dataproc", "batches", "submit", "pyspark", f"gs://{project}-commerce-artifacts/spark/job.py",
            "--project", project, "--region", region, "--batch", run_id, "--async", "--version=2.2",
            f"--container-image={region}-docker.pkg.dev/{project}/commerce/spark:v1",
            f"--service-account=commerce-spark@{project}.iam.gserviceaccount.com",
            f"--subnet=projects/{project}/regions/{region}/subnetworks/commerce",
            f"--py-files=gs://{project}-commerce-artifacts/platform.zip",
            f"--archives=gs://{project}-commerce-artifacts/contracts.zip#contracts",
            "--properties=spark.driver.cores=4,spark.executor.cores=4,spark.executor.instances=2,"
            "spark.dynamicAllocation.enabled=false,spark.dataproc.driverEnv.PYSPARK_PYTHON=/usr/local/bin/python3,"
            "spark.executorEnv.PYSPARK_PYTHON=/usr/local/bin/python3,spark.dataproc.lineage.enabled=true",
            "--", "--run-id", run_id, "--run-date", str(suite.day), "--raw-bucket", project + "-commerce-raw",
            "--processed-bucket", project + "-commerce-processed", "--quarantine-bucket", project + "-commerce-quarantine",
            "--token-key-secret", f"projects/{project}/secrets/commerce-token-key/versions/latest"]
    subprocess.run(args, check=True)


def finish(suite, batch_id, publish=True, restart_airflow=False):
    from .acceptance import Blocked
    if not re.fullmatch(r"[a-z][a-z0-9-]{3,62}", batch_id):
        raise ValueError("invalid batch ID")
    batch = command_json("gcloud", "dataproc", "batches", "describe", batch_id, "--project", suite.project, "--region", suite.region)
    state = batch["state"]
    if state not in {"SUCCEEDED", "FAILED", "CANCELLED"}:
        raise Blocked(f"Batch is {state}; leave Airflow stopped and check again later.")
    if restart_airflow:
        subprocess.run(["gcloud", "compute", "instances", "start", "commerce-airflow", "--project", suite.project,
                        "--zone", suite.region + "-a"], check=True)
    if state == "SUCCEEDED" and publish:
        subprocess.run(["gcloud", "run", "jobs", "execute", "commerce-publisher", "--project", suite.project,
                        "--region", suite.region, "--wait", f"--args=publish,--run-id,{batch_id},--date,{suite.day}"], check=True)
    return state


def concurrent_publication(suite):
    from .acceptance import Blocked, check
    from .coordination import Coordinator
    run = suite.published()
    before = suite.curated_snapshot()
    def launch(hold=0):
        return command_json("gcloud", "run", "jobs", "execute", "commerce-publisher", "--project", suite.project,
                            "--region", suite.region, "--async",
                            f"--args=publish,--run-id,{run},--date,{suite.day},--publication-hold-seconds,{hold}")
    coordinator = Coordinator()
    existing = coordinator.db.collection("coordination").document("warehouse-publication").get().to_dict()
    if existing and existing["expires"] > time.time():
        raise Blocked("A publisher already owns the lease. Wait for it before testing concurrency.")
    first = launch(180)
    first_name = first["metadata"]["name"]
    deadline = time.monotonic() + 300
    active = False
    while time.monotonic() < deadline:
        lock = coordinator.db.collection("coordination").document("warehouse-publication").get().to_dict()
        if lock and lock["expires"] > time.time():
            active = True
            break
        time.sleep(3)
    if not active:
        raise Blocked("First publisher did not acquire its lease within five minutes. Inspect execution logs.")
    second = launch()
    second_name = second["metadata"]["name"]
    states = []
    for name in (first_name, second_name):
        deadline = time.monotonic() + 900
        while time.monotonic() < deadline:
            execution = command_json("gcloud", "run", "jobs", "executions", "describe", name,
                                     "--project", suite.project, "--region", suite.region)
            status = execution.get("status", {})
            if status.get("completionTime"):
                states.append({"name": name, "succeeded": status.get("succeededCount", 0), "failed": status.get("failedCount", 0)})
                break
            time.sleep(5)
        else:
            raise Blocked("Publisher execution is still active. Do not start another concurrency test.")
    after = suite.curated_snapshot()
    rejection_logs = command_json("gcloud", "logging", "read",
        'resource.type="cloud_run_job" AND resource.labels.job_name="commerce-publisher" AND labels."run.googleapis.com/execution_name"="' + second_name + '"',
        "--project", suite.project, "--limit", "100")
    rejection_text = json.dumps(rejection_logs)
    return [check("only_first_publisher_succeeded", states[0]["succeeded"], 1),
            check("competing_publisher_failed", states[1]["failed"], 1),
            check("competing_failure_was_publication_lease_rejection", "another run owns warehouse-publication" in rejection_text),
            check("all_committed_curated_content_unchanged", after, before)], {"executions": states, "same_run_id": run}


def persona_checks(suite):
    from .acceptance import Blocked, check
    analyst, support = suite.options.get("analyst_sa"), suite.options.get("support_sa")
    if not analyst or not support or analyst == support:
        raise Blocked("Supply distinct --analyst-sa and --support-sa; one Gmail identity cannot prove isolation.")
    import google.auth
    from google.auth import impersonated_credentials
    from google.auth.transport.requests import Request
    from google.cloud import bigquery
    from google.api_core.exceptions import Forbidden
    source, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    def credentials(identity):
        return impersonated_credentials.Credentials(source_credentials=source, target_principal=identity,
                target_scopes=["https://www.googleapis.com/auth/cloud-platform"], lifetime=900)
    client = bigquery.Client(project=suite.project, credentials=credentials(analyst))
    list(client.query(f"SELECT COUNT(*) n FROM `{suite.project}.marts.daily_sales`").result())
    denied = False
    try:
        list(client.query(f"SELECT COUNT(*) FROM `{suite.project}.vault.customer_contacts`").result())
    except Forbidden:
        denied = True
    service = command_json("gcloud", "run", "services", "describe", "commerce-pii-lookup",
                           "--project", suite.project, "--region", suite.region)
    url = service["status"]["url"]
    id_credentials = impersonated_credentials.IDTokenCredentials(credentials(support), target_audience=url, include_email=True)
    id_credentials.refresh(Request())
    subject = suite.options.get("customer_id")
    if not subject or not subject.startswith("CUST-") or not subject[5:].isdigit():
        raise Blocked("Supply --customer-id for an existing synthetic customer in the vault.")
    began = datetime.now(UTC)
    request = urllib.request.Request(url + "/v1/customers/" + subject, headers={"Authorization": "Bearer " + id_credentials.token})
    with urllib.request.urlopen(request, timeout=60) as response:
        status = response.status
        # Do not print, persist, hash or include the contact response in evidence.
        fields = set(json.load(response))
    deadline, audit = time.monotonic() + 60, 0
    while time.monotonic() < deadline:
        audit = suite.sql("SELECT COUNT(*) n FROM `{project}.ops.lookup_audit` WHERE who=@who AND outcome='FOUND' AND looked_up_at>=@began",
                          {"who": ("STRING", support), "began": ("TIMESTAMP", began)})[0]["n"]
        if audit:
            break
        time.sleep(2)
    return [check("analyst_can_query_marts", True), check("analyst_vault_denied", denied),
            check("support_lookup_status", status, 200), check("lookup_has_contact_fields", {"name", "email", "phone", "address"}.issubset(fields)),
            check("support_audit_exists", audit >= 1)], {"distinct_principals": True, "support_http_status": status, "audit_rows": audit}


def require_quiet_sources(suite):
    from .acceptance import Blocked
    jobs = command_json("gcloud", "scheduler", "jobs", "list", "--project", suite.project, "--location", suite.region)
    if any(j["name"].rsplit("/", 1)[-1].startswith("commerce-") and j.get("state") != "PAUSED" for j in jobs):
        raise Blocked("Pause Commerce source Cloud Scheduler jobs before erasure.")
    code = ('import json; from airflow.models import DagModel,DagRun; from airflow.settings import Session; '
            's=Session(); names=["commerce_orders","commerce_daily_files","commerce_late_files",'
            '"commerce_weekly_products","commerce_process"]; '
            'enabled=s.query(DagModel).filter(DagModel.dag_id.in_(names),DagModel.is_paused.is_(False)).count(); '
            'active=s.query(DagRun).filter(DagRun.dag_id.in_(names),DagRun.state.in_(["running","queued"])).count(); '
            'print(json.dumps({"enabled":enabled,"active":active})); s.close()')
    result = command_json("gcloud", "compute", "ssh", "commerce-airflow", "--project", suite.project,
                          "--zone", suite.region + "-a", "--tunnel-through-iap", "--command",
                          "cd /opt/commerce && sudo docker compose -f airflow/compose.yaml exec -T scheduler python -c '" + code + "'")
    if result["enabled"] or result["active"]:
        raise Blocked("Pause Airflow source/processing DAGs and wait for running/queued DAG runs before erasure.")
    batches = command_json("gcloud", "dataproc", "batches", "list", "--project", suite.project, "--region", suite.region)
    if any(batch.get("state") not in {"SUCCEEDED", "FAILED", "CANCELLED"} for batch in batches):
        raise Blocked("Wait for active Spark batches before erasure.")
    # Pause does not terminate a job already submitted by a scheduler/DAG.
    for name in ("seed", "items", "customers", "products", "fx", "advance", "release", "extractor", "vault", "publisher", "eraser"):
        executions = command_json("gcloud", "run", "jobs", "executions", "list", "--job", "commerce-" + name,
                                  "--project", suite.project, "--region", suite.region, "--limit", "20")
        if any(not e.get("status", {}).get("completionTime") for e in executions):
            raise Blocked("Wait for in-flight Commerce jobs before erasure.")


def scan_deleted_subject(customer_id, token, order_ids):
    counts = {}
    for layer in ("source", "landing", "raw", "processed", "quarantine"):
        storage, remaining = store(layer), 0
        for key in storage.list():
            if any(x in key for x in ("control/", "privacy/")) or key.endswith(("manifest.json", "_SUCCESS")):
                continue
            data = storage.get(key)
            if key.endswith(".csv"):
                rows = csv.DictReader(io.StringIO(data.decode()))
            elif key.endswith(".json"):
                value = json.loads(data)
                rows = value.get("data", []) if isinstance(value, dict) else value if isinstance(value, list) else []
            elif key.endswith(".parquet"):
                import pyarrow as pa
                import pyarrow.parquet as pq
                rows = pq.read_table(pa.BufferReader(data)).to_pylist()
            else:
                continue
            remaining += sum(r.get("customer_id") == customer_id or r.get("customer_token") == token or r.get("order_id") in order_ids for r in rows)
        counts[layer] = remaining
    return counts
