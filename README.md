# E-commerce data platform

A GCP implementation of the Data Engineer L3 assessment: synthetic upstream systems,
recoverable ingestion, Spark processing, BigQuery reporting, Airflow orchestration and privacy controls.

**Validation status:** the local suite has been exercised, Python/Spark checks passed in
GitHub Actions, and Terraform provider validation passed locally. GCP deployment and the
live cloud acceptance scenarios still need a billing-enabled project and credentials.
See [evidence](evidence/README.md).
Cloud evidence and actual GCP spend are not fabricated.

## Architecture

```mermaid
flowchart LR
  SC[Cloud Scheduler] --> OA[Orders update job]
  SC --> FG[File generator]
  OA --> S[(GCS source ledger)]
  S --> API[Cloud Run orders-api]
  API --> E[Cloud Run extractor]
  FG --> L[(GCS landing)]
  L --> R[(GCS raw + verified manifests)]
  E --> R
  R --> SP[Dataproc Serverless PySpark]
  SP --> Q[(Quarantine: hashes + reason codes)]
  SP --> P[(Partitioned Parquet)]
  P --> ST[BigQuery staging]
  ST --> C[Curated facts + SCD2 dimensions]
  C --> M[Authorized reporting views]
  R --> VW[Isolated vault writer]
  VW --> V[(Restricted PII vault)]
  V --> PI[IAM support lookup + audit]
  C --> O[(Ops metadata)]
  O --> SA[Status API]
  AF[Airflow on Compute Engine] -. orchestrates .-> E
  AF -. readiness and scheduling .-> SP
  AF -. publication .-> ST
```

The source ledger is persistent GCS data, rather than an in-memory API database.
Each paginated request sequence is pinned to an immutable source snapshot.
Firestore transactions coordinate API rate limits and publication leases across instances.

## Run locally

Python 3.11+ is enough for the reference demonstration and core tests. The cloud/Spark
pipeline is separate; the local demonstration uses the same core contracts and recovery primitives.

```powershell
py -m commerce local-demo
py -m unittest discover -s tests -v
```

The demo generates 1,000 orders across two days, writes source files, extracts and ingests
them, joins and reconciles records, creates tokens and publishes local JSON outputs under
`.local/`. Its smaller customer/product populations are intentional. Cloud defaults are
1,000,000 orders, 200,000 customers and 5,000 products.

For pytest and Spark tests, use Python 3.11 and Java 17:

```powershell
py -3.11 -m venv .venv
.venv\Scripts\python -m pip install -e ".[test,spark]"
.venv\Scripts\python -m pytest -q
```

Alternatively: `docker build -f tests/Dockerfile -t commerce-tests .`, then
`docker run --rm commerce-tests`. Spark tests are reported as skipped when PySpark is absent.

## Deploy to your personal GCP trial project

Prerequisites: billing-enabled personal project, Google Cloud SDK including `bq`,
Terraform >=1.6, Python, and configured persona identities (real Google Groups for the
assessment, or the explicit initial user-account option below). The deploying
identity needs permissions to create the resources and configure the billing budget.
Runtime identities do not receive Owner or Editor. Budget alerts do not cap spending.

The three `*_group` settings normally contain existing Google Group addresses. For an
initial deployment using individual Google accounts, explicitly set
`persona_identity_type = "user"` and put the user email addresses in those same fields.
This changes only the persona grants to `user:` and BigQuery `user_by_email`; runtime
service identities and service-to-service permissions are unaffected. A single operator
can bootstrap all roles, but cannot demonstrate analyst/support isolation. For assessment
access-control evidence, use distinct principals and the required support-group setup
(`persona_identity_type = "group"`, the default).

If Cloud Shell's `terraform` command only prints installation instructions, install the
CI-pinned binary in your persistent home directory:

```bash
python3 scripts/install_terraform.py
```

The installer downloads an official HashiCorp release and verifies its published SHA-256
checksum before installing. `scripts/manage.py` discovers this binary automatically and
rejects installation placeholders even when they return exit code zero. You do not need
sudo, apt repository changes, or a shell restart. For direct Terraform commands, use
`$HOME/.local/bin/terraform` or prepend `$HOME/.local/bin` to PATH.

```powershell
gcloud auth login
gcloud auth application-default login
Copy-Item infra/terraform.tfvars.example infra/terraform.tfvars
# Edit terraform.tfvars: project, billing account, notification email, groups and source_epoch.
# Set source_epoch to midnight UTC 60 days before the first live-demo date.
py scripts/manage.py deploy --apply
```

Deployment creates the budget first, bootstraps storage and Artifact Registry, builds both
container images with Cloud Build, uploads the release, and applies the remaining Terraform.
It creates the reporting views with versioned SQL. Omitting `--apply` validates and plans.
An existing Firestore default database must be imported rather than created a second time.
Terraform state contains generated secrets; keep it private and use an encrypted remote
backend with access controls for ongoing use. Never commit state or `terraform.tfvars`.

To deploy a new platform while deferring budget automation:

```bash
python3 scripts/manage.py deploy --skip-budget
python3 scripts/manage.py deploy --apply --skip-budget
```

The budget code is isolated in `infra/budget.tf`. The flag disables its resource, its
project lookup and the Budget API, and is passed to every Terraform plan/apply phase.
Monitoring and pipeline failure alerts remain enabled. Your existing GCP project must
still have billing enabled; skipping a budget does not make the services free.
Alternatively, persist `enable_budget = false` in your private tfvars file for direct
Terraform use. Disabling it on a stack with an existing managed budget plans its removal.

To add the budget later, set `enable_budget = true`, a real `billing_account`, and
`budget_currency` / `budget_amount` in that account's currency (for example INR / 1000).
Run `terraform -chdir=infra plan`, then `terraform -chdir=infra apply` without the skip flag.
Budget tracking excludes credits so alerts can trigger while trial credit covers usage.

Initial source population is explicit and can take longer than infrastructure deployment:

```powershell
py scripts/manage.py seed
py scripts/manage.py backfill --start 2026-10-29 --end 2026-12-27
```

Follow [the runbook](docs/runbook.md) to ingest the initial file history, unpause DAGs,
open Airflow through IAP, and verify identities. Airflow starts paused to prevent scheduled
runs against an unseeded source. There is no public Airflow web port.

## Main components

| Directory | Contents |
|---|---|
| `infra/` | Terraform: APIs, buckets, identities, secrets, Cloud Run, schedules, warehouse tables, monitoring, budget, network and Airflow VM |
| `commerce/` | Shared code and separately deployed service/job entry points |
| `services/` | API contracts and service configuration |
| `spark/` | Cloud PySpark processing entry point |
| `dags/` | Hourly, daily, weekly, late-file, processing and observability DAGs |
| `sql/` | DQ gates, transactional publication and eight required reporting queries, plus operational status |
| `contracts/` | Enforced source contracts; JSON-compatible YAML |
| `tests/` | Core/recovery tests and optional local Spark tests |
| `docs/` | Analysis PDF/source, table catalogue, operating procedures and design limitations |
| `evidence/` | Acceptance checklist and genuine execution results |

Each Cloud Run service is independently deployed with its own identity. Services share one
application image; `SERVICE=orders-api`, `status-api` or `pii-lookup` selects the HTTP entry point.
Jobs use `python -m commerce.jobs COMMAND`. Configuration is external to the source code.

## Guarantees and decisions

- Extraction is at-least-once; deterministic deduplication and guarded MERGE make curated
  effects idempotent. Only a verified `_SUCCESS` manifest makes a raw batch visible.
- Event windows are UTC half-open `[updated_after, updated_before)`, taken from the Airflow
  interval. API snapshot IDs prevent a moving source from corrupting pagination.
- Finance at 06:00 UTC is provisional when input readiness, FX or reconciliation is incomplete.
  Late files and D-1..D-7 corrections are discovered every 15 minutes. Historical changes
  re-evaluate affected finance partitions. A FINAL designation can be revised by a later correction.
- Missing FX remains NULL with an explicit warning and a provisional finance status;
  operational order counts can still refresh. Never treat NULL USD amounts as zero revenue.
- SCD2 tracks observed effective timestamps. An initially unknown dimension is resolved by
  backdating its first actual snapshot to its first use; later changes retain their dates.
- The initial correctness implementation scans available raw history and rewrites only output
  partitions whose content fingerprint changed. AQE handles skew; FX is broadcast. This is
  an explicit cost/performance trade-off, not the intended 100x architecture.
- Analysts receive authorized mart views, not access to underlying curated data or the vault.
  Stable customer tokens use HMAC-SHA256 with a 48-character Secret Manager key.

See [analysis](docs/analysis.md), [table catalogue](docs/table-catalogue.md),
[runbook](docs/runbook.md), and [limitations](docs/limitations.md) for details.

## Cost, teardown and submission

**Actual GCP spend:** not measured; this coding session has not deployed GCP resources.
After running the assessment, export the project's actual billing result and record it here.
Do not describe the $50 alert budget as actual spend. Dataproc batches and the Airflow VM
are the main runtime cost drivers. Disable schedules and stop the VM outside demo hours.

```powershell
py scripts/manage.py teardown --apply
```

This intentionally deletes the platform's buckets, warehouse data, services, schedules and VM.
The GCP project, billing account, Google Groups and independently configured billing exports
are outside its scope. Teardown does not erase billable usage already incurred.

Before submission, run cloud validation, collect evidence for all 12 scenarios, measure
redeployment time, update actual spend, and push this repository to a public Git remote.
No remote has been configured or published by this implementation session.
