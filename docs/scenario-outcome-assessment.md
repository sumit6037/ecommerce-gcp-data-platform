# Assessment of the twelve acceptance scenarios

Prepared on 29 December 2026 for submission. This document distinguishes observed
cloud results from expected behavior inferred from the implementation. No new
tests, scenario executions or cloud mutations were performed to prepare it.

Source reviewed: the implementation at `0df2f51`, plus the scenario 1 evidence
committed in `cd880e8`. The [live runbook](scenarios.md) describes how to reproduce
the scenarios; [the evidence index](../evidence/README.md) tracks their status.
An expected outcome is a technical assessment, not a passing test result.

## Evidence available at submission

- **Scenario 1:** a committed live report records successful crash recovery and
  comparison with a clean extraction. Its earlier verification error is retained.
- **Scenario 2:** the user started the one-hour chaos probe and supplied retry
  warnings showing 429 and 503 responses. A completed report has not been supplied.
- **Historical baseline:** user-supplied Cloud Shell query output records
  1,000,000 orders, 1,000,000 distinct order IDs, 60 dates from 29 October through
  27 December 2026, all orders reconciled, and all 60 finance partitions FINAL
  with zero failed finance-quality partitions. These queries were not rerun for
  this assessment. Baseline success does not establish the remaining scenarios.
- The complete cloud outcomes for scenarios 3–12 remain unverified. Existing
  local test results are separate evidence and are not substituted for them.

## Outcome overview

| # | Assessment at submission | Expected outcome and qualification |
|---|---|---|
| 1 | **Observed cloud pass** | Recovery and clean extraction have identical distinct-order counts and content checksums. |
| 2 | **Started; final result unavailable** | Requests should recover or exhaust a bounded retry budget. The complete hour, aggregate request rate, extraction failure isolation and any required alert remain unconfirmed. |
| 3 | **Expected data equivalence; unverified** | Four-way hourly extraction should match daily business contents for fourteen unchanged source days. Exact throughput and downstream equivalence need execution. |
| 4 | **Expected correction; unverified** | A newer refund event should update the historical fact, remove its completed revenue and refresh that date's status. |
| 5 | **Blocked for the current automatic trial workflow** | The code provides readiness/discovery mechanisms, but Airflow and the configured Spark batch cannot run concurrently within the observed CPU quota. Manual recovery does not prove this scenario. |
| 6 | **Expected inference and resolution; unverified** | Missing dimensions should become inferred members and resolve after actual observations arrive. Both states must be observed. |
| 7 | **Expected correct temporal attribution; unverified** | Historical revenue should follow the region at order time; current-region revenue should use the customer's current region. |
| 8 | **Expected acceptance/rejection gates; alert unverified** | 0.05% bad rows should quarantine and continue; 5% should block new curated publication under the default 1% per-source-run threshold. |
| 9 | **Expected schema handling; alert unverified** | The supported optional loyalty column should flow through; a missing required price column should raise a precise schema error. |
| 10 | **Expected write exclusion while lease is valid; unverified** | An overlapping publisher should be rejected while another holds the publication lease. A later execution may legitimately succeed after the first finishes. |
| 11 | **Known integration blocker** | Analyst denial is expected with the isolated test persona, but support lookup has an audience mismatch between the service configuration and runner. An end-to-end pass is not predicted as currently configured. |
| 12 | **Removal mechanisms implemented; cloud outcome unverified** | With writers paused, erasure should remove active subject data and record evidence. Runtime, replay protection and retention behavior cannot be established without execution. |

## 1. Interrupted extraction and recovery

**Observed outcome:** the scenario 1
[passing report](../evidence/cloud/acceptance-b/scenario-01/20261229T165212037600Z-run.json)
records 75 pages and 16,667 distinct orders in both the recovered and clean runs.
Their normalized content checksums match. The page-50 failure was corroborated by
a Cloud Run failure log, followed by a later GCS completion-marker creation time.
The [earlier verification error](../evidence/cloud/acceptance-b/scenario-01/20261229T163217704868Z-run.json)
is retained alongside it.

The implementation stores content-addressed page objects and publishes a manifest
and `_SUCCESS` only after all pages complete. Partial objects are excluded from
normal downstream discovery. The evidence runner verified each page checksum and
compared deduplicated business contents, rather than comparing pagination tokens.

Relevant implementation: [extractor](../commerce/extractor.py),
[storage publication](../commerce/storage.py), and
[resumable evidence verification](../commerce/acceptance_cloud.py).

## 2. One hour of API chaos

**Expected outcome:** retryable 429/5xx responses cause exponential-backoff retries
with jitter, honoring `Retry-After`. A request either succeeds or exhausts its
configured attempt budget. Non-retryable HTTP errors are propagated. The shared
Firestore coordinator is intended to keep parallel clients within five permitted
requests per fixed wall-clock second.

**What is observed:** supplied console warnings show injected 429 and 503
responses and retry attempts. They do not establish one elapsed hour, a maximum
aggregate request rate, successful extraction, or clean failure with notification.

**What remains unknown:** exact observed error proportions, retry exhaustion
counts, boundary behavior of the fixed-window limiter and alert delivery. The
current scenario runner probes live API requests; it does not itself commit an
extraction manifest. If retries are exhausted, a separate failed-extraction and
alert trace is needed for the PDF's allowed failure outcome.

Relevant implementation: [retry policy](../commerce/extractor.py),
[shared coordination](../commerce/coordination.py),
[API chaos](../commerce/api.py), and [monitoring](../infra/monitoring.tf).

## 3. Parallel fourteen-day backfill

**Expected outcome:** daily baseline extraction and the union of four-way parallel
hourly extractions produce the same distinct order IDs and normalized contents,
provided the upstream source is stable during the comparison. Logical windows
are half-open and each extraction revision has a distinct run prefix. Completed
runs have checksum-verified manifests, and limiter slots are shared in Firestore.

The full sixty-day order load already provides supporting baseline evidence, but
it is not a recorded fourteen-day sequential-versus-parallel comparison. Business
totals should agree; lineage run IDs can differ between extraction revisions.
Exact request rates, overlap behavior and downstream report equivalence remain
unverified. No throughput or elapsed-time result is asserted here.

Relevant implementation: [scenario 3](../commerce/acceptance.py),
[extractor](../commerce/extractor.py), and [curated MERGE](../sql/publish.sql).

## 4. Refund an order created twenty days earlier

**Expected outcome:** the extractor reads the event by its newer `updated_at`, even
though its creation date is old. Spark preserves the original order date and
deduplicates to the newer state. BigQuery merges that state, completed-sales views
exclude the refunded order, the operational status view shows the refund, and
partition status is recomputed for the historical date.

For the runner's controlled $100 completed order, the expected historical
completed-revenue change is minus $100. This is a fixture expectation, not an
observed query result. Finance is FINAL only if all other completeness and
reconciliation conditions still hold. Current full-history scanning supports
historical recomputation while the necessary raw material remains available;
retention and processing latency remain operational limits.

Relevant implementation: [source updates](../commerce/sources.py),
[Spark processing](../spark/job.py), [publication](../sql/publish.sql),
[daily sales](../sql/marts/01_daily_sales.sql), and
[operational reporting](../sql/marts/09_operational_status.sql).

## 5. Five-hour-late items and a D-4 correction

**Intended outcome:** an incomplete business partition is published provisionally
at its cutoff. The release job later publishes the late marker; the discovery DAG
detects newly committed inputs, including corrections within its lookback, and
triggers recomputation. A complete, reconciled partition becomes FINAL. A D-4
correction updates its affected totals and re-evaluates its status; an inconsistent
correction should leave it provisional.

The daily DAG uses a business partition date D whose cron cutoff occurs at
06:00 UTC on D+1. The scenario fixture holds its item marker until 11:00 UTC on
D+1. Actual timestamps and automatic scheduling must establish those transitions.

**Current deployment limitation:** the observed total CPU quota is 12, the Airflow
VM consumes 2, and the configured Serverless Spark batch requests 12. The working
historical-load procedure stops Airflow during Spark. Consequently a strict
automatic cutoff/late-recovery demonstration is expected to be blocked or fail
under this unchanged topology. The successful manual provisional-to-final repair
does not prove a five-hour automatic recovery or a publication-time SLO.

The full-history vault/archive loader also materializes customer observations in
memory, which is a further concern for unattended late-file runs. The PDF permits
an ephemeral Dataproc cluster; such an alternative execution mode is not currently
implemented in the processing DAG.

Relevant implementation: [readiness/discovery DAGs](../dags/commerce_dags.py),
[pending-marker release](../commerce/sources.py), and [status logic](../sql/publish.sql).

## 6. Unknown customer and product

**Expected outcome:** facts can arrive before the actual dimension observations.
Missing attributes are represented as UNKNOWN and the warehouse creates inferred
dimension members. When snapshots/catalog records arrive, the dimension rebuild
uses the earliest actual observation to resolve the baseline and later observations
to establish subsequent changes. Reprocessing updates fact enrichment.

A final resolved state alone does not prove the unknown state existed. The suite
therefore requires an inferred checkpoint before allowing the resolving fixtures.
Correctness is expected from the implemented joins and SCD2 logic, but the complete
before/after cloud sequence has not been demonstrated in the available evidence.

Relevant implementation: [Spark joins](../spark/job.py),
[SCD2/inferred members](../sql/publish.sql), and [scenario 6](../commerce/acceptance.py).

## 7. Mid-month customer-region change

**Expected outcome:** report 6 attributes each completed order's historical revenue
through the dimension version effective at creation time. Its current-region
calculation joins the same orders to the current customer version.

The runner's illustrative expectation is: a customer changing US to GB on the
16th with $100 before and $200 after the change contributes $100 to historical US,
$200 to historical GB, and $300 to current-region GB. Those are controlled fixture
amounts, not measured results. Unrelated source changes must be held stable when
comparing report totals with the captured baseline.

Relevant implementation: [SCD2 validity intervals](../sql/publish.sql) and
[monthly region comparison](../sql/marts/06_region_history.sql).

## 8. Low and high malformed-row fractions

**Expected outcome:** validation quarantines invalid rows with hashes, source-run
IDs and reason codes. The default bad-fraction threshold is 1% per source run.
A controlled 0.05% batch should continue with its valid rows; a controlled 5% batch
should raise `DQ_GATE_FAILED` and prevent a new successful processing/publication
commit. Previously valid warehouse data should remain available. Quarantine
objects may be written even when business publication is blocked.

Existing cloud logs and queries establish quarantine/recovery behavior on the
historical dataset. They do not establish the exact controlled low/high pair or
the high-rate alert outcome. Spark CSV parsing and the per-source denominator
must determine the actual observed fractions.

**Alert limitation:** the DQ metric matches `jsonPayload.message`, whereas an
uncaught Spark error can be emitted as a text traceback. A generic failed-run
alert may cover it, but a precise DQ notification cannot be assumed from the
presence of the policy alone.

Relevant implementation: [Spark gates](../spark/job.py),
[item validation](../commerce/spark_transforms.py), [contracts](../contracts/items.yaml),
and [alert filters](../infra/monitoring.tf).

## 9. Additive and breaking schema changes

**Expected outcome:** the supported optional `loyalty_tier` customer field is
accepted by the contract and preserved in observations/current customer attributes.
Renaming required `unit_price` to `price` should be rejected with
`SCHEMA_BREAK source=items missing_columns=unit_price`, before a new curated
publication is committed.

This assessment covers the specifically modeled loyalty field, not arbitrary
unmodeled columns automatically appearing in every downstream table. A precise
exception is implemented, but precise notification delivery remains unverified
for the same log-format reason described in scenario 8. Intentionally rejected
fixtures must be retired after their failure evidence is captured so they do not
block every subsequent replay.

Relevant implementation: [contract enforcement](../commerce/core.py),
[customer contract](../contracts/customers.yaml), [items contract](../contracts/items.yaml),
and [Spark schema checks](../spark/job.py).

## 10. Concurrent runs for the same date

**Expected outcome:** the processing DAG's `max_active_runs=1` serializes its runs.
Direct publisher executions additionally compete for a shared Firestore lease;
an overlapping contender should receive `Busy` and leave committed data intact.
The publisher uses a BigQuery transaction for curated/status changes.

The runner holds the first execution's lease to create a real overlap and checks
both execution outcomes and aggregate contents of all six curated tables. If the
second execution starts after the first releases its lease, both may succeed
serially without corruption; that timing does not demonstrate the intended
contention. Lease TTLs are fixed and do not provide renewable/fenced protection
for arbitrarily long or expired writers. No concurrent cloud outcome is asserted.

Relevant implementation: [processing DAG](../dags/commerce_dags.py),
[publication lease](../commerce/jobs.py), [coordinator](../commerce/coordination.py),
and [warehouse transaction](../sql/publish.sql).

## 11. Analyst denial, support lookup and audit

**Expected access isolation after setup:** the optional test analyst receives mart
reader access and query-job creation, with authorized views exposing the required
non-PII data. The separate support account receives invocation of the lookup
service. Neither test account is granted owner/editor or vault reader access.
This supports an expected analyst-vault denial, provided no inherited grants
broaden its permissions. The initial single-Gmail setup cannot prove this isolation.

**Known support-lookup blocker found by source inspection:**

- `infra/run.tf` sets application `SERVICE_AUDIENCE` to
  `https://commerce-pii.PROJECT_ID.internal`.
- `commerce/acceptance_cloud.py` requests a support ID token whose audience is the
  actual Cloud Run service URL.
- `commerce/api.py` verifies the ID token against `SERVICE_AUDIENCE`.

Those values differ. Even with correct invoker IAM, the application is expected
to reject the runner's support token. Therefore the current end-to-end scenario
should **not** be predicted to pass. The platform and application audience
configuration need alignment, followed by actual denial/success/audit verification.
No audience or IAM change was deployed as part of this documentation-only review.

Relevant implementation: [optional test personas](../infra/acceptance.tf),
[service configuration](../infra/run.tf), [lookup validation](../commerce/api.py),
and [persona checks](../commerce/acceptance_cloud.py).

## 12. Customer erasure

**Expected outcome under a quiescent deployment:** the eraser establishes
tombstones, finds associated order IDs, removes matching rows from source,
landing, raw and processed objects, repairs affected manifest checksums,
invalidates processed indexes, deletes curated/vault/staging rows and records a
deletion request. Quarantine contains record hashes rather than raw contact
payloads. The runner checks subject absence across the active layers and verifies
the deletion evidence record.

**What cannot be deduced as passed:** completion within 72 hours on the full
dataset, absence after replay, and complete handling of concurrent/in-flight data.
The runner requires paused writers; the implementation is not an automatic
multi-pass reconciliation service. The large scan/rewrite workload also makes
runtime and resource consumption unverified. The Terraform configuration disables
GCS object versioning/soft delete and sets BigQuery time travel to 48 hours;
an immediate absence query does not prove irreversible deletion across all
provider-managed retention. Tombstones and audit evidence are deliberately retained.

Relevant implementation: [erasure](../commerce/privacy.py),
[live verification](../commerce/acceptance.py), [storage configuration](../infra/main.tf),
and [BigQuery retention](../infra/bigquery.tf).

## Submission statement

The repository contains a deployed historical pipeline, a recorded scenario 1
cloud pass, controls and operator-assisted workflows for all twelve scenarios,
and the limitations above. Remaining scenario outcomes are predictions or pending
observations. This document is not presented as the complete section-9 evidence
requested by the assessment; missing live demonstrations and known blockers remain
disclosed for reviewer discussion.
