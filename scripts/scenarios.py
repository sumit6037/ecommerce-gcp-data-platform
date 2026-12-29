"""Operator-assisted live assessment runner. See docs/scenarios.md before execution."""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from commerce.acceptance import Blocked, CASES, Suite


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["list", "run", "report", "process", "finish", "retire", "restore-chaos", "doctor"])
    parser.add_argument("scenario", type=int, nargs="?")
    parser.add_argument("--project")
    parser.add_argument("--region", default="us-central1")
    parser.add_argument("--session")
    parser.add_argument("--day")
    parser.add_argument("--phase", default="run")
    parser.add_argument("--run-id")
    parser.add_argument("--batch-id")
    parser.add_argument("--duration", type=int, default=3600)
    parser.add_argument("--analyst-sa")
    parser.add_argument("--support-sa")
    parser.add_argument("--customer-id")
    parser.add_argument("--stop-airflow", action="store_true")
    parser.add_argument("--restart-airflow", action="store_true")
    parser.add_argument("--no-publish", action="store_true")
    parser.add_argument("--resume", action="store_true", help="Resume scenario 1 from existing cloud/checkpoint evidence")
    parser.add_argument("--download-transport", choices=["sdk", "gcloud"], default="sdk",
                        help="Raw-page verification transport; gcloud helps diagnose SDK download timeouts")
    args = parser.parse_args()
    os.chdir(ROOT)
    if args.command == "list":
        for number, (title, phases) in CASES.items():
            print(f"{number:2}  {title}  [{', '.join(phases)}]")
        return 0
    if args.command == "report":
        if not args.session or not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,24}", args.session):
            parser.error("--session required")
        root = ROOT / "evidence/cloud" / args.session
        for number, (title, phases) in CASES.items():
            latest = {}
            for path in sorted((root / f"scenario-{number:02}").glob("*.json")):
                value = json.loads(path.read_text())
                if value.get("kind") == "live-cloud-checkpoint":
                    latest[value["phase"]] = value
            status = "NOT_RUN" if not latest else "PASSED" if all(latest.get(p, {}).get("status") == "PASSED" for p in phases) else "INCOMPLETE"
            # These scenarios also require alert delivery, automatic scheduling,
            # distributed rate/overlap logs or retention/replay evidence.
            if number in (2, 3, 5, 8, 9, 12) and status == "PASSED":
                status = "CHECKPOINTS_PASSED_REVIEW_REQUIRED"
            print(f"{number:2} {status:38} {title}")
        return 0
    if not all((args.project, args.session, args.day)):
        parser.error("--project, --session and --day are required")
    if os.getenv("LOCAL_ROOT"):
        parser.error("Live runner refuses LOCAL_ROOT; local tests are not cloud evidence")
    options = {k: v for k, v in vars(args).items() if k not in {"project", "session", "day", "region"}}
    suite = Suite(args.project, args.session, args.day, args.region, **options)
    if args.command == "doctor":
        from commerce.acceptance_diagnostics import diagnose
        report = diagnose(suite)
        print(json.dumps(report, indent=2))
        return 0 if all(c["status"] == "OK" for c in report["checks"]) else 1
    if args.command == "run":
        from commerce.acceptance_cloud import command_json
        service = command_json("gcloud", "run", "services", "describe", "commerce-orders-api", "--project", args.project, "--region", args.region)
        os.environ["ORDERS_URL"] = service["status"]["url"]
    if args.command == "run":
        report, path = suite.run(args.scenario, args.phase)
        print(json.dumps({"status": report["status"], "evidence": str(path), "observations": report["observations"]}, default=str, indent=2))
        return 0 if report["status"] == "PASSED" else 1
    from commerce.acceptance_cloud import command_json, finish, process
    try:
        if args.command == "process":
            if not args.run_id:
                parser.error("process requires --run-id (a new lowercase Dataproc batch ID)")
            process(suite, args.run_id, args.stop_airflow)
            print("Submitted. Use finish with the same --run-id after the batch reaches a terminal state.")
        elif args.command == "finish":
            if not args.run_id:
                parser.error("finish requires --run-id")
            print(finish(suite, args.run_id, not args.no_publish, args.restart_airflow))
        elif args.command == "retire":
            print(json.dumps(suite.retire(args.scenario), indent=2))
        elif args.command == "restore-chaos":
            from commerce.acceptance import restore_chaos
            restore_chaos(suite.private / "chaos-backup.json")
            print("Previous chaos configuration restored; acceptance chaos lease released.")
    except Blocked as exc:
        print("BLOCKED:", exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
