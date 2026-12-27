# Assessment analysis and implementation design

## Business problem

Operations needs current order status; finance needs reconciled daily revenue; analysts
need stable customer identities without personal information. Support needs narrowly
authorized contact lookups, and privacy operations needs auditable erasure.

The difficult requirement is convergence: orders and items arrive independently, old
orders change, reference data arrives late, and daily files can be corrected. Retries
alone do not solve these problems. Publication boundaries, deterministic record selection,
historical dimensions and explicit provisional status are central to the design.

## Source implementation

One million synthetic orders span 60 days. A deterministic generator distributes orders
over currencies and status values, puts about 5 percent on one marketplace customer,
and deliberately references customers and products before their snapshots arrive.
The source ledger is durable in GCS. An hourly background job creates new orders and
updates historical orders to refunded. The source API persists a paginated snapshot so
changes during pagination cannot produce gaps. Authentication, shared rate limiting,
rate-limit errors, server failures, slow responses and duplicate pages are separate concerns.

Customer and product snapshots have independent daily and weekly schedules. Generated
personal data uses the reserved example.invalid domain. Item corrections alter quantities,
and optional loyalty_tier and renamed price fields exercise schema evolution.

## Ingestion and recovery

The extractor uses the Airflow logical interval and sends a stable extraction identity
as its request ID. Raw responses are content-addressed. Partial attempts have no success
marker, and are excluded downstream. A rerun reuses the source snapshot and publishes
one manifest only after every page succeeds. A committed rerun performs no API calls.
The client and server use shared Firestore rate-limit slots so multiple backfills share
the same request budget. Non-retryable errors such as HTTP 401 fail immediately.

Checksums protect file content and manifests. Landing files enter raw only after the
generator's marker exists and all checksums match. The late-file DAG also discovers
new revisions for the previous seven days, rather than assuming clock alignment.

## Processing and modelling

Spark reads explicit schemas, validates values, quarantines only non-PII record hashes
and reason codes, selects the latest version deterministically, calculates decimal money,
and joins FX. The hot customer key is handled using adaptive skew joins; small FX data is
broadcast. Customer observations retain historical timestamps for warehouse SCD2.

Processed data is partitioned Parquet. Partition fingerprints include stable data and
source lineage, not the processing clock. Unchanged partitions reuse the existing URI.
Changed partitions receive a new version. A successful processing manifest identifies
the complete set to load. BigQuery staging is isolated by processing run ID.

BigQuery quality checks run before the publication transaction. Curated facts use guarded
MERGE, with latest timestamps and deterministic tie-breaking. Customer and product
observations are retained and compressed into SCD2 intervals when tracked attributes
change. Unknown members are inferred and subsequently resolved. Curated updates and
partition-status changes commit together. Reporting views reflect the committed state.

## Financial interpretation

Completed orders contribute positive revenue. Refunded and cancelled orders no longer
contribute to completed-order revenue; this is a restatement model, not a refund ledger.
Rates are synthetic daily rates to USD on the order creation date. A missing rate leaves
the USD amount unknown and keeps the finance partition provisional.

At 06:00 UTC, publication can be provisional if an items file is late. FINAL requires
readiness records for items, customers and FX and satisfactory order/item reconciliation.
A later source correction can revise a previously final date. Consumers must read the
status API rather than assuming that old dates can never change.

Revenue by historical region joins the order timestamp to a dimension interval. Revenue
by current region joins the same order to the current customer version. Repeat-purchase
rate is customers with at least two completed orders divided by customers with at least
one completed order in the 30-day window. Ranking uses DENSE_RANK, so tied top-ten
ranks can produce more than ten products. Growth is NULL when the previous day's
revenue is zero; the calendar includes days without orders.

## Security and privacy

Every runtime component has a separate attached service account. Secrets are read from
Secret Manager, and no service-account key files are used. Curated facts and dimensions
use keyed HMAC customer tokens. Authorized mart views provide the analyst boundary;
analysts cannot query the underlying vault. Support lookup is a separately authorized
Cloud Run service, verifies a signed identity token, and must persist an audit event
before returning personal details. Pipeline identities are not granted invocation.

Erasure records a tombstone, removes or unlinks the customer across object data and
warehouse layers, repairs raw manifests, invalidates partition fingerprints, and produces
evidence. Synthetic source regeneration observes tombstones. GCS versioning and soft
delete are disabled; BigQuery time travel is set to 48 hours. BigQuery fail-safe storage
may retain data for a further seven days and is not directly queryable by project users.
Operational deletion evidence retains a token rather than contact information.

## Deployment and cost

Terraform creates platform resources including the budget, identities, policies, containers,
schedules, datasets, tables, network, Airflow VM, dashboard and alerts. Cloud Build builds
application and Spark dependency images. Airflow uses a small VM and Postgres instead
of Composer to reduce the minimum cost for a short assessment. This carries additional
patching, backup and availability work that a managed orchestrator would reduce.

The deployment command establishes a budget before compute resources. A cold source
seed and the first backfill are separate from infrastructure recreation. Redeployment
time and actual billing totals must be measured in the candidate's project; neither has
been measured in the local implementation environment.

## At 100 times the data volume

Replace whole-history raw scans with a partition manifest index and transactional
incremental state (for example an open table format with an explicit change feed).
Maintain an affected-order index linking source updates to creation-date partitions.
Build SCD2 only for changed keys and separate low-latency operational updates from the
daily finance recomputation. Use managed orchestration, dedicated warehouse slot and
query budgets where justified, and stronger workload isolation. Benchmark salting versus
AQE on the marketplace key, target 128-256 MiB Parquet files, and tune partitions using
measured bytes and shuffle spill. Add managed lineage, recovery drills, independent
reconciliation totals, release promotion, and retention-aware token-key migration.

## Verification and limitations

Local recovery and end-to-end tests exercise the shared code. Separate local Spark tests
are included and require Java 17 and PySpark. Cloud deployment, BigQuery SQL execution,
group-based access, live alerts and the twelve live scenarios require verification on GCP.
See docs/limitations.md and evidence/README.md for the current evidence boundary.
