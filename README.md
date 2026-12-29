# E-commerce data platform on Google Cloud

A Data Engineer L3 assessment implementation: synthetic upstream microservices,
recoverable API/file ingestion, PySpark enrichment, BigQuery reporting, Airflow
orchestration and privacy controls. Terraform defines the GCP resources.

Repository: [sumit6037/ecommerce-gcp-data-platform](https://github.com/sumit6037/ecommerce-gcp-data-platform).

## Deployment and verification status

The platform has been deployed on GCP.

| Verification | Observed result |
|---|---|
| Infrastructure, container builds, source seed | Completed; all six Airflow DAGs imported without errors |
| Initial order extraction | All 24 hourly windows for 27 December completed |
| Spark `trial-20261227-03` | Completed; publisher execution `commerce-publisher-hvb9k` succeeded |
| Initial warehouse results | 438,660 input records, five quarantined rows, all eight configured SQL DQ checks passed |
| Initial finance state | 16,661 matched orders and five `items_pending`; finance `PROVISIONAL` |
| Clean replacement items, Spark `trial-20261227-04` | Processing and publisher execution `commerce-publisher-hvh4l` succeeded |


## Architecture diagram

```mermaid
flowchart TD
  SCH[Cloud Scheduler] --> GEN[Cloud Run file generator]
  SCH --> ADV[Cloud Run order updater]
  ADV --> SRC[(GCS synthetic source ledger)]
  SRC --> API[Cloud Run orders API]
  API --> EXT[Cloud Run orders extractor]
  GEN --> LAND[(GCS landing and success markers)]
  LAND --> ING[Airflow verified file ingestion]
  ING --> RAW[(GCS raw responses and snapshots)]
  EXT --> RAW
  RAW --> SP[Dataproc Serverless PySpark]
  SP --> Q[(Quarantine hashes and reason codes)]
  SP --> PQ[(GCS versioned partitioned Parquet)]
  PQ --> PUB[Cloud Run publisher]
  PUB --> ST[(BigQuery staging)]
  ST --> DQ[Pre-publication quality gates]
  DQ --> CUR[(Curated facts and SCD2 dimensions)]
  CUR --> MART[Authorized reporting views]
  PUB --> OPS[(BigQuery operations metadata)]
  OPS --> STATUS[Cloud Run status API]
  RAW --> VW[Isolated vault writer]
  VW --> V[(Restricted BigQuery PII vault)]
  V --> PI[IAM support lookup]
  PI --> AUD[(Lookup audit)]
  AF[Airflow VM and Postgres] -. orchestrates .-> EXT
  AF -. readiness and processing .-> SP
  AF -. publication .-> PUB
  FS[Firestore shared rate limits and leases] -. coordinates .-> EXT
  FS -. coordinates .-> PUB
  SEC[Secret Manager and attached identities] -. protects .-> AF
  MON[Cloud Logging and Monitoring] -. observes .-> AF
  MON -. observes .-> PUB
```

The source ledger is persistent, and pagination is pinned to an immutable snapshot.
Manifests, checksums and `_SUCCESS` markers define committed batches; partially written
extractions are excluded downstream. The diagram shows the intended orchestration.
The trial deployment currently submits Spark from Cloud Shell while the Airflow VM
is stopped, as explained below.

## Repository layout

| Path | Contents |
|---|---|
| `infra/` | Terraform: APIs, storage, IAM, secrets, network, Cloud Run, schedules, warehouse, monitoring, budget and VM |
| `commerce/` | Shared source, API, ingestion, coordination, processing, privacy and warehouse code |
| `services/` | API/service contracts, including the Orders OpenAPI specification |
| `spark/` | Dataproc PySpark entry point |
| `dags/`, `airflow/` | Six DAGs and self-hosted Airflow configuration |
| `sql/`, `contracts/` | Schemas, transactional publication, reports, DQ and source contracts |
| `scripts/` | Deploy, package, bootstrap, backfill, replay, delete and teardown helpers |
| `tests/` | Core/recovery, deployment, warehouse identity and local Spark tests |
| `docs/`, `evidence/` | Analysis, runbook, catalogue, limitations and acceptance evidence |

## Setup commands

### Prerequisites and private configuration

Use a personal, billing-enabled GCP project. BigQuery sandbox alone is insufficient.
Install Git, Python 3.11+, Google Cloud CLI with `bq`, and Terraform 1.6+ (installer/CI
pin 1.17.3). Local Spark tests also need Java 17 and PySpark. Cloud Build builds the
deployed images, so local Docker is optional. The deployment identity needs permission
to enable APIs and create the resources and IAM policies under `infra/`; budget setup
also needs billing-account permissions.

The commands below use Bash in Cloud Shell/Linux, from the repository root:

```bash
git clone https://github.com/sumit6037/ecommerce-gcp-data-platform.git
cd ecommerce-gcp-data-platform
export COMMERCE_PROJECT="YOUR_PROJECT_ID"
export COMMERCE_REGION="us-central1"
gcloud config set project "$COMMERCE_PROJECT"
# Workstation authentication; Cloud Shell normally already has an active identity.
gcloud auth login
gcloud auth application-default login
python3 scripts/install_terraform.py
export PATH="$HOME/.local/bin:$PATH"
cp infra/terraform.tfvars.example infra/terraform.tfvars
```

Edit the private tfvars. Use existing Google Groups for the final analyst/support/
engineer isolation demonstration. For an initial individual-account bootstrap,
explicitly set `persona_identity_type = "user"` and put actual account emails in the
same `*_group` settings. One operator holding all roles does not prove separation.

```hcl
project_id         = "YOUR_PROJECT_ID"
billing_account    = "YOUR_BILLING_ACCOUNT_ID"
notification_email = "operator@example.com"
analyst_group      = "analysts@your-domain.example"
support_group      = "support@your-domain.example"
engineer_group     = "engineers@your-domain.example"
source_epoch       = "2026-10-29T00:00:00Z"
region             = "us-central1"
enable_budget      = true
budget_currency    = "INR"
budget_amount      = 1000
```

The illustrated epoch generates 60 inclusive dates, 29 October–27 December 2026.
Adjust epoch and all example date arguments for a different dataset. Match budget
currency to the billing account. Never commit tfvars, `.env`, Terraform state, access
tokens or secret values. State contains generated secrets; protect it and configure
an encrypted, access-controlled remote backend for ongoing use. Import an existing
Firestore default database instead of trying to create a second default database.

### Infrastructure deployment

```bash
python3 scripts/manage.py deploy          # Validate and review plan
python3 scripts/manage.py deploy --apply  # Build and deploy
```

With budgets enabled, deployment creates the budget before compute, bootstraps storage
and Artifact Registry, builds both images, uploads artifacts, applies Terraform and
creates the versioned report views. This is one-command infrastructure deployment
after configuration; source seeding and initial historical ingestion are separate.
Sub-20-minute infrastructure recovery has not yet been measured.

The existing deployment explicitly deferred budget automation using:

```bash
python3 scripts/manage.py deploy --apply --skip-budget
```

Persist `enable_budget = false` for direct Terraform commands while deferred. Billing
must stay enabled. This is an outstanding assessment requirement, not a compliant
replacement for budget alerts. To complete it, set `enable_budget = true`, the actual
billing account and matching currency/amount, then plan/apply without the skip flag.
Budget alerts are notifications, not spending caps. Disabling an existing managed
budget plans its removal.


### Standard backfill with sufficient quota

```bash
python3 scripts/manage.py backfill --start 2026-10-29 --end 2026-12-27
```

The helper runs hourly extraction with up to four active runs, then unpauses
`commerce_process` and queues a processing/publication run. Check its task states;
extraction completion does not mean Spark or publication finished. Start with a
one-day smoke test before a large backfill.

### Airflow access

The six DAGs are `commerce_orders`, `commerce_daily_files`, `commerce_weekly_products`,
`commerce_late_files`, `commerce_process` and `commerce_observability`. They start paused;
processing is readiness-triggered rather than clock-scheduled.

```bash
gcloud compute ssh commerce-airflow \
  --project="$COMMERCE_PROJECT" --zone="${COMMERCE_REGION}-a" \
  --tunnel-through-iap -- -L 8080:localhost:8080
```

Use `http://localhost:8080` through the tunnel (or Cloud Shell web preview). There is
no public Airflow web port. The admin password is in Secret Manager under
`commerce-airflow-password`; do not include it in logs or evidence.

## Table catalogue

Owner: `commerce-engineering`. Curated/mart/operational data are `internal`; vault
contact fields are `restricted-pii`. Terraform configures managed column/table
descriptions and table/dataset labels. See [schema](sql/schema.sql),
[source contracts](contracts/) and [detailed catalogue](docs/table-catalogue.md).

| Table | Grain | Partition | Cluster | Load pattern |
|---|---|---|---|---|
| `curated.orders` | Current row per order | `order_date` | `customer_token, order_status` | Guarded MERGE on order ID; derived fields refresh on reprocessing |
| `curated.items` | Current row per order/item | `order_date` | `order_id, product_id` | Guarded MERGE on composite key |
| `curated.customer_observations` | Token/effective timestamp | `DATE(updated_at)` | `customer_token` | MERGE retaining observations |
| `curated.product_observations` | Product/effective timestamp | `DATE(updated_at)` | `product_id` | MERGE retaining observations |
| `curated.dim_customer` | Token/validity interval | `DATE(valid_from)` | `customer_token` | Transactional SCD2 interval rebuild |
| `curated.dim_product` | Product/validity interval | `DATE(valid_from)` | `product_id` | Transactional SCD2 interval rebuild |
| `vault.customer_contacts` | Current contacts per token | None | `customer_token` | Isolated vault-writer MERGE |
| `ops.runs` | Processing run | `run_date` | `state` | MERGE state transitions and metrics |
| `ops.partition_status` | Product/business date | `partition_date` | `dataset` | MERGE atomically with curated publication |
| `ops.dq_results` | Run/check execution | `DATE(checked_at)` | `run_id` | Append |
| `ops.source_readiness` | Source/date/revision | `source_date` | `source` | Idempotent MERGE |
| `ops.lookup_audit` | Support lookup attempt | `DATE(looked_up_at)` | `who` | Append unique event ID |
| `ops.tombstones` | Deleted customer token | None | `customer_token` | Idempotent MERGE |
| `ops.deletion_evidence` | Deletion request | `DATE(requested_at)` | `customer_token` | Append evidence |
| `staging.<table>_<suffix>` | Processed snapshot per run | None | None | Parquet `WRITE_TRUNCATE`; 24-hour table expiry |

The four staging families are orders, items, customer observations and product
observations. Named run IDs use safe hashed staging suffixes; hexadecimal Airflow
identities retain their suffix. Business-date partitions allow an old refund to
update its original finance date. Clustering supports customer/order/product filters.
MERGE avoids blind append duplication; timestamp guards protect newer source updates.

The eight required marts and operational view are recreated from [versioned SQL](sql/marts/)
during publication. Views have no independent physical partitions or clustering.

| View | Output grain / meaning |
|---|---|
| `marts.daily_sales` | Date/point-in-time region; completed-order count and USD revenue |
| `marts.frequent_customers` | Token with more than five orders in 30 days ending on run date |
| `marts.daily_growth` | Calendar date; revenue, prior-day revenue and growth, including zero-order days |
| `marts.top_products` | Month/product in top ten revenue ranks, including ties |
| `marts.reconciliation_exceptions` | Unreconciled order or orphan-item order group outside grace window |
| `marts.monthly_region_comparison` | Month/region; historical versus current-region revenue |
| `marts.repeat_purchase_rate` | Date/point-in-time segment; rolling 30-day repeat-customer rate |
| `marts.marketing_audience` | Current, non-inferred, consented token; no raw contact fields |
| `marts.operational_order_status` | Date/point-in-time region/status; counts, completed revenue and watermark |

## Design decisions and trade-offs

| Decision | Reason and trade-off |
|---|---|
| Cloud Run with shared application image | Separate deployed identities/scaling with shared code; each job/service still needs image promotion |
| Airflow VM and Postgres instead of Composer | Lower assessment baseline cost; single point of failure and manual patching/backup responsibilities |
| Dataproc Serverless | No persistent Spark cluster; startup latency and minimum CPU allocation constrain trial projects |
| Immutable manifests and UTC logical windows | Reproducible replay and partial-run isolation; additional object operations/storage |
| Firestore rate slots and leases | Shared limits and publication coordination; fixed TTLs require bounded jobs |
| Explicit schemas, decimal arithmetic, deterministic deduplication | Validate values and handle out-of-order updates predictably; contracts need deliberate evolution |
| Broadcast FX/product reference intervals; customer shuffle with AQE | Reduce small-table shuffles and mitigate hot-key skew; larger references need measured join changes |
| Versioned Parquet and partition fingerprints | Reuse unchanged output partitions; whole raw history is still scanned and fingerprints are probabilistic |
| At most 250,000 records per Parquet file | Bound records/file without one file per API page; benchmark byte sizes and tune partitions |
| Staged SQL DQ and transactional curated/status publication | Commit curated data and status together; report views rebuild afterward, so the whole publisher is not one transaction |
| SCD2 observation history | Preserve changing attributes; full interval rebuilds cost more than changed-key maintenance |
| HMAC tokens, restricted vault and authorized mart views | Stable analytical joins without raw PII; separate-persona deny tests and coordinated re-key migration remain essential |

## Assumptions and business semantics

- All logical windows/business dates are UTC. Extraction windows are half-open
  `[updated_after, updated_before)` and come from Airflow intervals, not wall-clock time.
- All source data and FX rates are synthetic. Completed orders contribute revenue;
  refunded/cancelled orders cease contributing to completed-order revenue. This
  restates the original date rather than producing a separate refund ledger.
- FX uses the order creation date. Missing rates leave USD amounts NULL and keep
  finance provisional; NULL revenue must not be silently interpreted as zero.
- Reconciliation tolerates an absolute source-currency difference of 0.01. The
  reconciliation report excludes records still inside an eight-hour arrival grace window.
- Unknown dimensions are inferred. The first actual observed version is backdated
  to the synthetic `1900-01-01` baseline to resolve earlier uses; later changes retain
  observed timestamps. Attributes before the first observation cannot be known exactly.
- Finance at 06:00 can be provisional if readiness, reconciliation, FX or reference
  completeness is insufficient. Later corrections can revise previously final dates.
  Operational partition status is currently always `PROVISIONAL`.
- Rolling windows use the latest publishing/successful run date. Growth is NULL for
  a zero prior-day denominator. `DENSE_RANK` ties can return more than ten products.
  Repeat rate is customers with at least two completed orders divided by those with
  at least one in the rolling 30-day window.
- Curated/mart data contains keyed HMAC customer tokens. Runtime identities use
  attached credentials; no service-account keys are required. TLS and Google-managed
  encryption are used; CMEK is not enabled.


## Live acceptance scenarios

The twelve section-9 scenarios have an operator-assisted runner:

```bash
python3 scripts/scenarios.py list
```

Follow [docs/scenarios.md](docs/scenarios.md) for setup, fixture preparation,
checkpoint processing, assertions and evidence capture. Results are recorded in
`evidence/cloud/SESSION/`; credentials and private checkpoint state are excluded
from Git. See [evidence/README.md](evidence/README.md) for acceptance status.
Implemented checks are not cloud pass claims: actual alert delivery, automatic
cutoff/late-file recovery and post-deletion replay still require live evidence.

For the submission's scenario-by-scenario expected outcomes and known blockers,
see [Scenario outcome assessment](docs/scenario-outcome-assessment.md). It separates
the recorded scenario 1 cloud pass from predictions for unverified scenarios.

## Changes at 100x scale

At approximately 100 million orders and proportionally larger snapshots:

| Area | Planned change |
|---|---|
| Incremental reads | Index committed manifests/watermarks and affected order/date partitions; use bounded correction windows instead of full scans |
| Storage | Evaluate transactional open table formats and compaction; target measured 128–256 MiB Parquet files |
| Spark skew/joins | Measure hot-key shuffle/spill; compare salting, preaggregation and AQE; stop broadcasting references beyond safe measured size |
| Snapshots/SCD2 | Detect changed attributes, compact tokenized observations, update only changed keys and stream vault loads in bounded batches |
| BigQuery | Prune affected partitions, materialize expensive rolling aggregates where justified, benchmark on-demand versus reservations |
| Orchestration | Managed or HA orchestration, backed-up metadata, admission control, renewable leases and fencing |
| Serving/SLOs | Separate low-latency operational updates from finance recomputation; load-test APIs and shared coordination |
| Governance/recovery | Automated lineage checks, retention-aware replay, multi-pass deletion, key migration and independent reconciliation totals |
| Releases/cost | Immutable image digests, isolated environments, query-byte budgets and billing-export cost attribution |

## Local execution and validation

```bash
python3 -m commerce local-demo
python3 -m unittest discover -s tests -v
```

The reference demo uses 1,000 orders across two days and writes under `.local/`.
It is not a substitute for deployed Spark execution or IAM proof. For Spark tests,
use Python 3.11 and Java 17:

```bash
python3.11 -m venv .venv
. .venv/bin/activate
python -m pip install -e '.[test,spark]'
python -m pytest -q
```

On Windows use `py`/`py -3.11` and `.venv\Scripts\Activate.ps1`. Alternatively use
`tests/Dockerfile`. Spark tests skip when PySpark is absent; skips are not passing
Spark evidence. GitHub Actions runs Python/Spark and Terraform checks: inspect the
latest workflow for the submitted commit rather than assuming all commits passed.


## Teardown and submission

```bash
python3 scripts/manage.py teardown         # Interactive destroy review
python3 scripts/manage.py teardown --apply # Destructive removal of managed resources/data
```

This removes Terraform-managed platform buckets, datasets/data, services, jobs,
schedules, identities, alerts and VM resources. The project, billing account, external
Google Groups, independently configured exports and service-created default staging
buckets are outside its scope; inspect them separately. Prior usage charges remain.
Keep the environment running or recoverable for the live session before teardown.

Submit the public repository with clear commits, analysis document, architecture,
catalogue, setup/runbook/contracts, current spend evidence and reproducible evidence
for all twelve scenarios. Measure the under-20-minute live recovery requirement.
The candidate must be able to explain, defend and change the implementation, including
the trial quota workaround and outstanding limitations.
