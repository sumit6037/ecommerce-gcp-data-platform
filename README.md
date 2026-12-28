# E-commerce data platform on Google Cloud

A Data Engineer L3 assessment implementation: synthetic upstream microservices,
recoverable API/file ingestion, PySpark enrichment, BigQuery reporting, Airflow
orchestration and privacy controls. Terraform defines the GCP resources.

Repository: [sumit6037/ecommerce-gcp-data-platform](https://github.com/sumit6037/ecommerce-gcp-data-platform).
Demonstration project: `project-4279e20f-e315-455e-a43`; region: `us-central1`.
All business data and personal contact details are synthetic.

## Deployment and verification status

The platform has been deployed on GCP. These observations were recorded during the
28 December 2026 deployment session; they do not establish that all acceptance scenarios passed.

| Verification | Observed result |
|---|---|
| Infrastructure, container builds, source seed | Completed; all six Airflow DAGs imported without errors |
| Initial order extraction | All 24 hourly windows for 27 December completed |
| Spark `trial-20261227-03` | Completed; publisher execution `commerce-publisher-hvb9k` succeeded |
| Initial warehouse results | 438,660 input records, five quarantined rows, all eight configured SQL DQ checks passed |
| Initial finance state | 16,661 matched orders and five `items_pending`; finance `PROVISIONAL` |
| Clean replacement items, Spark `trial-20261227-04` | Processing and publisher execution `commerce-publisher-hvh4l` succeeded |
| Reconciled 27 December results | 16,666 matched orders, zero missing FX, zero inferred product references; finance `FINAL`, `dq_passed=true` |
| Remaining 29 October–26 December history | Operator reports extraction, Spark and publication completed; full-history counts and report outputs still require recorded verification |

Input record count is not distinct order count. Successful publication does not prove
continuous freshness, IAM isolation, idempotency or all twelve failure scenarios.
Capture real logs/query results under [evidence](evidence/README.md) before submission.
Older evidence/design documents contain pre-deployment status notes; the dated
observations above describe the subsequent deployment session.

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

### Seed and ingest initial files

```bash
python3 scripts/manage.py seed
```

Defaults generate 1,000,000 orders over 60 days, at least 200,000 synthetic customers
and at least 5,000 products. Retries do not require reseeding.

First ingest the latest snapshot and load the vault, then ingest older snapshots.
The current vault loader collects all available customer observations in memory;
do not run it over all snapshots without the bounded-memory improvement noted below.

```bash
gcloud compute ssh commerce-airflow \
  --project="$COMMERCE_PROJECT" --zone="${COMMERCE_REGION}-a" --tunnel-through-iap \
  --command="cd /opt/commerce && sudo docker compose -f airflow/compose.yaml exec -T scheduler python -m scripts.bootstrap_history --start 2026-12-27 --end 2026-12-27"

gcloud run jobs execute commerce-vault \
  --project="$COMMERCE_PROJECT" --region="$COMMERCE_REGION" --wait \
  --args=vault,--date,2026-12-27

gcloud compute ssh commerce-airflow \
  --project="$COMMERCE_PROJECT" --zone="${COMMERCE_REGION}-a" --tunnel-through-iap \
  --command="cd /opt/commerce && sudo docker compose -f airflow/compose.yaml exec -T scheduler python -m scripts.bootstrap_history --start 2026-10-29 --end 2026-12-26"
```

Cloud Shell's clone and `/opt/commerce` on the VM are separate filesystems. Airflow
Docker Compose commands run on the VM. Bootstrap ingests only committed file drops
and can be repeated after interruption. Seeded malformed item rows can leave finance
provisional even when the general DQ gate passes; see [runbook](docs/runbook.md).

### Standard backfill with sufficient quota

```bash
python3 scripts/manage.py backfill --start 2026-10-29 --end 2026-12-27
```

The helper runs hourly extraction with up to four active runs, then unpauses
`commerce_process` and queues a processing/publication run. Check its task states;
extraction completion does not mean Spark or publication finished. Start with a
one-day smoke test before a large backfill.

### Trial CPU quota workflow used in this deployment

The observed global CPU limit was 12, with two consumed by the Airflow VM. Spark needs
12 available CPUs: a four-CPU driver and two four-CPU executors. Free Trial quota
increases were blocked. The demonstrated workaround runs Airflow and Spark sequentially.
It interrupts scheduling and does not establish continuous hourly freshness.

Keep Airflow running during extraction:

```bash
python3 scripts/manage.py backfill \
  --start 2026-10-29 --end 2026-12-27 --extract-only
```

After `Order extraction completed`, upload current artifacts so the VM's startup
script will restore the current release. Select a new lowercase run ID for each
Spark attempt; use that exact ID for the corresponding publication.

```bash
python3 scripts/manage.py package
gcloud storage cp .local/package/platform.zip .local/package/contracts.zip \
  .local/package/release.zip "gs://${COMMERCE_PROJECT}-commerce-artifacts/"
gcloud storage cp spark/job.py "gs://${COMMERCE_PROJECT}-commerce-artifacts/spark/job.py"
export COMMERCE_RUN="history-20261227-01"
gcloud compute instances stop commerce-airflow \
  --project="$COMMERCE_PROJECT" --zone="${COMMERCE_REGION}-a"

gcloud dataproc batches submit pyspark \
  "gs://${COMMERCE_PROJECT}-commerce-artifacts/spark/job.py" \
  --project="$COMMERCE_PROJECT" --region="$COMMERCE_REGION" \
  --batch="$COMMERCE_RUN" --version=2.2 \
  --container-image="${COMMERCE_REGION}-docker.pkg.dev/${COMMERCE_PROJECT}/commerce/spark:v1" \
  --service-account="commerce-spark@${COMMERCE_PROJECT}.iam.gserviceaccount.com" \
  --subnet="projects/${COMMERCE_PROJECT}/regions/${COMMERCE_REGION}/subnetworks/commerce" \
  --py-files="gs://${COMMERCE_PROJECT}-commerce-artifacts/platform.zip" \
  --archives="gs://${COMMERCE_PROJECT}-commerce-artifacts/contracts.zip#contracts" \
  --properties="spark.driver.cores=4,spark.executor.cores=4,spark.executor.instances=2,spark.dynamicAllocation.enabled=false,spark.dataproc.driverEnv.PYSPARK_PYTHON=/usr/local/bin/python3,spark.executorEnv.PYSPARK_PYTHON=/usr/local/bin/python3,spark.dataproc.lineage.enabled=true" \
  -- \
  --run-id "$COMMERCE_RUN" --run-date 2026-12-27 \
  --raw-bucket "${COMMERCE_PROJECT}-commerce-raw" \
  --processed-bucket "${COMMERCE_PROJECT}-commerce-processed" \
  --quarantine-bucket "${COMMERCE_PROJECT}-commerce-quarantine" \
  --token-key-secret "projects/${COMMERCE_PROJECT}/secrets/commerce-token-key/versions/latest"
```

Wait for a terminal batch state, then restart Airflow after success or failure.
Publish only if Spark succeeded:

```bash
gcloud compute instances start commerce-airflow \
  --project="$COMMERCE_PROJECT" --zone="${COMMERCE_REGION}-a"
# Only for a successful Spark batch:
gcloud run jobs execute commerce-publisher \
  --project="$COMMERCE_PROJECT" --region="$COMMERCE_REGION" --wait \
  --args="publish,--run-id,${COMMERCE_RUN},--date,2026-12-27"
```

A full-history raw replay repeats this direct Spark/publication workflow with a new
run ID, without requesting the API again. Do not use the normal Airflow `replay`
helper while relying on the quota workaround: it queues Spark with the VM running.
Keep recurring processing schedules paused until quota and freshness are resolved.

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

## Known limitations and remaining acceptance work

1. **Continuous freshness on the trial is unresolved.** Stopping Airflow for Spark
   enables historical loading but does not satisfy the 24x7 one-hour operations SLO.
   The standard DAG does not disable dynamic allocation; the manual command does.
2. **Configurable processing lookback is missing.** Spark scans all available raw
   history and rewrites changed output partitions. Indexed reads and a configurable
   correction/lookback policy are needed to meet that requirement efficiently.
3. **Vault archival needs bounded memory.** The current loader materializes all
   customer observations. Archive full tokenized non-PII history safely before raw
   snapshots expire; the demonstrated latest-day vault load alone does not preserve
   all historical observations. Raw retention follows object age, not path dates.
4. **The pre-publication DQ gate needs extension.** Eight checks cover uniqueness,
   required fields, ranges, freshness, volume and deleted customers. Reconciliation
   controls finance status, but explicit referential-integrity/reconciliation gates
   and their failure tests remain work relative to the PDF.
5. **Live scenario evidence is incomplete.** Full-history report validation, parallel
   baseline comparison, idempotency/concurrency, API chaos, schema drift, separate
   personas, consent, deletion and alert delivery still require recorded proof.
6. **Source simulation has boundaries.** Full lifecycle changes through the required
   30-day range and an on-demand missing-FX control need completion/verification.
   API chaos sequences are process-local across replicas.
7. **Deletion and retention need operational care.** Pause ingestion/sources and run a
   verification sweep; automated handling of in-flight uploads needs hardening.
   BigQuery time travel is 48 hours, with additional provider fail-safe retention.
   HMAC key rotation needs token migration, not just a new secret version.
8. **Production durability/performance is limited.** Airflow metadata backup/HA,
   renewable leases, stronger fingerprints and broader benchmarks remain work.
9. **Budget and recovery evidence are outstanding.** Budget automation was deferred;
   current actual billing totals and sub-20-minute recovery timing are not verified.
10. **Lineage needs verification.** Run IDs are carried through data and native Spark
    lineage is enabled. Successful batches also logged OpenLineage event errors;
    verify catalog edges and mart-to-source traces before claiming full coverage.

See [runbook](docs/runbook.md), [analysis source](docs/analysis.md),
[analysis PDF](docs/analysis.pdf) and [additional limitations](docs/limitations.md).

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

## Actual GCP spend

The last shared credit screenshot during the 28 December 2026 deployment session
provides this historical observation:

| Item | Amount |
|---|---:|
| Original trial credit | INR 27,732.38 |
| Remaining credit in last shared screenshot | INR 27,695.40 |
| Difference: trial credit consumed at that observation | **INR 36.98** |
| Current project gross cost / net payable | **Not yet verified from a billing report** |

INR 36.98 is a credit-balance difference, not a verified project cost breakdown or
final spend. Later Spark batches, builds and full-history loading happened after that
screenshot. No current total or cash charge is inferred. The example INR 1,000 and
default USD 50 budgets are alert thresholds, not actual spend.

Before submission, update this section with a project-filtered billing report/export:
usage date range, retrieval timestamp, currency, cost before credits, applied credits
and net total. Save a redacted capture in `evidence/`. Do not publish payment details,
billing account identifiers or credentials.

Main cost drivers are Dataproc, the Airflow VM/disk, GCS storage/operations, BigQuery,
Cloud Run and Cloud Build. Stop unnecessary schedules/VM runtime outside demos.
Persistent disks and storage can still incur charges while the VM is stopped.
Keep required budget alerts and monitoring configured.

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
