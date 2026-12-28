"""Cross-platform deployment and recovery commands. No shell interpolation."""
from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import textwrap
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def terraform_candidates():
    name = "terraform.exe" if os.name == "nt" else "terraform"
    paths = [Path.home() / ".local/bin" / name, ROOT / ".local/tools" / name]
    discovered = shutil.which("terraform")
    return list(dict.fromkeys([str(p) for p in paths if p.is_file()] + ([discovered] if discovered else [])))


def find_terraform():
    for executable in terraform_candidates():
        try:
            result = subprocess.run([executable, "version", "-json"], cwd=ROOT, capture_output=True,
                                    text=True, timeout=20, check=False)
            metadata = json.loads(result.stdout)
            version = re.match(r"^(\d+)\.(\d+)\.(\d+)", metadata["terraform_version"])
            if result.returncode == 0 and version and tuple(map(int, version.groups())) >= (1, 6, 0):
                return executable
        except (OSError, subprocess.TimeoutExpired, ValueError, KeyError, TypeError):
            continue
    raise SystemExit("A working Terraform >=1.6 was not found. Cloud Shell may expose an installation stub. "
                     "Run: python3 scripts/install_terraform.py\nThen rerun your deployment command.")


def run(*args, capture=False):
    executable = find_terraform() if str(args[0]) == "terraform" else shutil.which(str(args[0]))
    if not executable:
        raise SystemExit(f"Required tool is not installed: {args[0]}")
    result = subprocess.run([executable, *map(str, args[1:])], cwd=ROOT, check=True,
                            text=True, capture_output=capture)
    return result.stdout.strip() if capture else None


def settings():
    path = ROOT / "infra/terraform.tfvars"
    if not path.exists():
        raise SystemExit("Copy infra/terraform.tfvars.example to infra/terraform.tfvars and set your project, billing and groups.")
    result = dict(re.findall(r'^\s*(\w+)\s*=\s*"([^"\n]*)"', path.read_text(), re.M))
    result.setdefault("region", "us-central1")
    result.setdefault("image_tag", "v1")
    return result


def validate_personas(configuration):
    identity_type = configuration.get("persona_identity_type", "group")
    if identity_type not in {"group", "user"}:
        raise SystemExit("persona_identity_type must be group or user.")
    for field in ("analyst_group", "support_group", "engineer_group"):
        email = configuration.get(field, "")
        if identity_type == "group" and email.lower().endswith(("@gmail.com", "@googlemail.com")):
            raise SystemExit(f"{field} contains a personal Gmail account, but persona_identity_type is group. "
                             'Use a real Google Group, or explicitly set persona_identity_type = "user" '
                             "for initial individual-account setup. Separate identities are required for access-isolation evidence.")


def schemas():
    sql = (ROOT / "sql/schema.sql").read_text()
    result = {}
    pattern = r'CREATE TABLE IF NOT EXISTS `\{project\}\.(\w+)\.(\w+)`\s*\((.*?)\)\s*((?:PARTITION|CLUSTER).*?)?;'
    for dataset, table, columns, suffix in re.findall(pattern, sql, re.S):
        fields = []
        for column in columns.split(","):
            name, kind, *rest = column.strip().split()
            fields.append({"name": name, "type": {"INT64": "INTEGER", "BOOL": "BOOLEAN"}.get(kind, kind),
                           "mode": "REQUIRED" if "NOT NULL" in " ".join(rest) else "NULLABLE",
                           "description": f"{name.replace('_', ' ')}; owner: commerce-engineering; classification: {'restricted-pii' if dataset == 'vault' else 'internal'}"})
        partition = re.search(r"PARTITION BY (?:DATE\()?([a-z_]+)", suffix)
        clustering = re.search(r"CLUSTER BY (.*)", suffix)
        result[f"{dataset}.{table}"] = {"dataset": dataset, "table": table, "fields": fields,
            "partition_field": partition[1] if partition else None,
            "clustering": [c.strip() for c in clustering[1].split(",")] if clustering else [],
            "description": f"Commerce {table.replace('_', ' ')}. Owner: commerce-engineering. See docs/table-catalogue.md for grain and load semantics."}
    if len(result) != 14:
        raise ValueError(f"Expected 14 managed tables, parsed {len(result)}")
    (ROOT / "infra/table_schemas.json").write_text(json.dumps(result, indent=2) + "\n")
    return result


def package():
    output = ROOT / ".local/package"
    output.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(output / "platform.zip", "w", zipfile.ZIP_DEFLATED) as archive:
        for path in (ROOT / "commerce").glob("*.py"):
            archive.write(path, path.relative_to(ROOT))
    with zipfile.ZipFile(output / "contracts.zip", "w", zipfile.ZIP_DEFLATED) as archive:
        for path in (ROOT / "contracts").glob("*.yaml"):
            archive.write(path, path.name)
    allowed = ["commerce", "dags", "airflow", "contracts", "sql", "scripts", "spark"]
    with zipfile.ZipFile(output / "release.zip", "w", zipfile.ZIP_DEFLATED) as archive:
        for directory in allowed:
            for path in (ROOT / directory).rglob("*"):
                if path.is_file() and "__pycache__" not in path.parts:
                    archive.write(path, path.relative_to(ROOT))
    return output


def deploy(apply, skip_budget=False):
    cfg = settings()
    validate_personas(cfg)
    schemas()
    output = package()
    budget_args = ["-var=enable_budget=false"] if skip_budget else []
    run("terraform", "-chdir=infra", "init")
    run("terraform", "-chdir=infra", "validate")
    if not apply:
        run("terraform", "-chdir=infra", "plan", *budget_args)
        return
    # Keep the budget optional, with the same setting on every Terraform invocation.
    if not skip_budget:
        run("terraform", "-chdir=infra", "apply", "-auto-approve", "-target=google_billing_budget.platform")
    targets = ["google_storage_bucket.layers", "google_artifact_registry_repository.images",
               "google_storage_bucket_iam_member.runtime", "google_artifact_registry_repository_iam_member.builder",
               "google_project_iam_member.runtime", "google_secret_manager_secret_version.secrets"]
    run("terraform", "-chdir=infra", "apply", "-auto-approve", *budget_args, *["-target=" + target for target in targets])
    project, region = cfg["project_id"], cfg["region"]
    bucket = f"{project}-commerce-artifacts"
    image = f"{region}-docker.pkg.dev/{project}/commerce/platform:{cfg['image_tag']}"
    spark_image = f"{region}-docker.pkg.dev/{project}/commerce/spark:{cfg['image_tag']}"
    run("gcloud", "builds", "submit", ".", "--project", project, "--region", region,
        "--config", "cloudbuild.yaml", "--substitutions", f"_IMAGE={image},_SPARK_IMAGE={spark_image}",
        "--service-account", f"projects/{project}/serviceAccounts/commerce-build@{project}.iam.gserviceaccount.com",
        "--gcs-source-staging-dir", f"gs://{bucket}/build-source")
    for name in ("platform.zip", "contracts.zip", "release.zip"):
        run("gcloud", "storage", "cp", output / name, f"gs://{bucket}/{name}", "--project", project)
    run("gcloud", "storage", "cp", ROOT / "spark/job.py", f"gs://{bucket}/spark/job.py", "--project", project)
    run("terraform", "-chdir=infra", "apply", "-auto-approve", *budget_args)
    for path in sorted((ROOT / "sql/marts").glob("*.sql")):
        run("bq", "--project_id=" + project, "query", "--use_legacy_sql=false", path.read_text().format(project=project))
    print("Deployment completed. Run seed once, ingest the initial history, then unpause the DAGs; see docs/runbook.md.")


def cloud_job(job, args):
    cfg = settings()
    # gcloud's custom separator preserves comma-containing arguments.
    run("gcloud", "run", "jobs", "execute", "commerce-" + job, "--project", cfg["project_id"],
        "--region", cfg["region"], "--wait", "--args", "^|^" + "|".join(args))


def airflow_command(command):
    cfg = settings()
    # Commands here are assembled only from validated dates and fixed DAG names.
    run("gcloud", "compute", "ssh", "commerce-airflow", "--project", cfg["project_id"],
        "--zone", cfg["region"] + "-a", "--tunnel-through-iap", "--command",
        "cd /opt/commerce && sudo docker compose -f airflow/compose.yaml exec -T scheduler airflow " + command)


def analysis_pdf():
    lines = []
    for line in (ROOT / "docs/analysis.md").read_text(encoding="utf-8").splitlines():
        lines.extend(textwrap.wrap(line.replace("#", "").replace("`", ""), 95) or [""])
    pages = [lines[i:i + 54] for i in range(0, len(lines), 54)]
    objects = [b"<< /Type /Catalog /Pages 2 0 R >>", b"", b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>"]
    page_ids = []
    for page in pages:
        page_id = len(objects) + 1
        stream_id = page_id + 1
        page_ids.append(page_id)
        objects.append(f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 3 0 R >> >> /Contents {stream_id} 0 R >>".encode())
        escaped = [line.encode("ascii", "replace").decode().replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)") for line in page]
        stream = ("BT /F1 10 Tf 13 TL 40 752 Td " + " ".join(f"({line}) Tj T*" for line in escaped) + " ET").encode()
        objects.append(f"<< /Length {len(stream)} >>\nstream\n".encode() + stream + b"\nendstream")
    objects[1] = f"<< /Type /Pages /Count {len(pages)} /Kids [{' '.join(f'{n} 0 R' for n in page_ids)}] >>".encode()
    data = bytearray(b"%PDF-1.4\n")
    offsets = [0]
    for n, obj in enumerate(objects, 1):
        offsets.append(len(data))
        data.extend(f"{n} 0 obj\n".encode() + obj + b"\nendobj\n")
    xref = len(data)
    data.extend(f"xref\n0 {len(offsets)}\n0000000000 65535 f \n".encode())
    for offset in offsets[1:]:
        data.extend(f"{offset:010} 00000 n \n".encode())
    data.extend(f"trailer << /Size {len(offsets)} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n".encode())
    (ROOT / "docs/analysis.pdf").write_bytes(data)


def main():
    os.chdir(ROOT)
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["schemas", "package", "deploy", "seed", "backfill", "replay", "delete", "teardown", "analysis"])
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--skip-budget", action="store_true", help="Defer optional budget creation; project billing stays enabled")
    parser.add_argument("--extract-only", action="store_true", help="Backfill orders without queuing Spark; useful when trial CPU quota requires stopping Airflow first")
    parser.add_argument("--start")
    parser.add_argument("--end")
    parser.add_argument("--customer-id")
    args = parser.parse_args()
    if args.extract_only and args.command != "backfill":
        parser.error("--extract-only requires backfill")
    if args.command == "schemas":
        print(f"Generated {len(schemas())} managed table schemas")
    elif args.command == "package":
        print(package())
    elif args.command == "deploy":
        deploy(args.apply, skip_budget=args.skip_budget)
    elif args.command == "seed":
        cloud_job("seed", ["seed"])
    elif args.command in {"backfill", "replay"}:
        if not args.start or not args.end:
            parser.error("--start and --end required (inclusive YYYY-MM-DD)")
        start, end = datetime.strptime(args.start, "%Y-%m-%d"), datetime.strptime(args.end, "%Y-%m-%d")
        if start > end:
            parser.error("start must be <= end")
        if args.command == "backfill":
            # Airflow 2.10 uses the DAG's max_active_runs, not a CLI option.
            airflow_command(f"dags backfill commerce_orders --start-date {start.date()} --end-date {(end + timedelta(hours=23)).isoformat()} --rerun-failed-tasks")
            if args.extract_only:
                print("Order extraction completed. Processing was not queued; submit Spark separately after freeing CPU quota.")
                return
            conf = json.dumps({"date": end.date().isoformat(), "backfill_start": start.date().isoformat()})
        else:
            conf = json.dumps({"date": end.date().isoformat(), "replay_start": start.date().isoformat()})
        # A manually triggered run of a paused DAG stays queued.
        airflow_command("dags unpause commerce_process")
        airflow_command("dags trigger commerce_process --conf '" + conf + "'")
        print("Processing queued. Check commerce_process in Airflow for Spark and BigQuery completion.")
    elif args.command == "delete":
        if not args.customer_id or not re.fullmatch(r"CUST-\d+", args.customer_id):
            parser.error("--customer-id CUST-N required")
        cloud_job("eraser", ["delete", "--customer-id", args.customer_id])
    elif args.command == "teardown":
        run("terraform", "-chdir=infra", "destroy", "-var=force_destroy=true", *(["-auto-approve"] if args.apply else []))
    elif args.command == "analysis":
        analysis_pdf()


if __name__ == "__main__":
    main()
