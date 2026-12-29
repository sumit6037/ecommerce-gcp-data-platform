# Live acceptance scenarios

This is an operator-assisted suite for section 9 of the assessment. There is no
`run-all` command: several tests intentionally block publication, one takes a real
hour, one must span a real UTC cutoff, and deletion changes every data layer.
Finish and record each checkpoint before advancing. All fixtures are synthetic.
Use a dedicated assessment deployment, never a production project.

The implementation and local regression tests are not evidence of cloud success.
The runner writes timestamped observations under `evidence/cloud/SESSION/`.
Private checkpoints stay under ignored `evidence/private/SESSION/`. Only commit
reviewed public reports and sanitized supplementary evidence.

## Install and deploy the runner

In Cloud Shell, from the repository root:

```bash
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install -e .
gcloud auth application-default login
export PROJECT=project-4279e20f-e315-455e-a43
gcloud auth application-default set-quota-project "$PROJECT"
export SESSION=acceptance-a
export DAY=2026-12-27
python3 scripts/scenarios.py list
```

Use the real project ID and a new session name for a new suite. Keep a session's
day consistent within each scenario. Keep the private checkpoint directory across
Cloud Shell reconnects. The runner uses short-lived ADC/attached credentials; it
does not create service-account keys. The operator needs permission to run the
existing jobs, submit Spark, use the Spark service account, read source/raw data,
manage synthetic fixtures, and execute the verification queries.

Build the updated platform image and update the publisher once. This deploys the
bounded publication-lease hold option used only by scenario 10:

```bash
export IMAGE="us-central1-docker.pkg.dev/${PROJECT}/commerce/platform:v1"
gcloud builds submit . --project="$PROJECT" --region=us-central1 \
  --config=cloudbuild.publisher.yaml --substitutions="_IMAGE=${IMAGE}" \
  --service-account="projects/${PROJECT}/serviceAccounts/commerce-build@${PROJECT}.iam.gserviceaccount.com" \
  --gcs-source-staging-dir="gs://${PROJECT}-commerce-artifacts/build-source"
gcloud run jobs update commerce-publisher --project="$PROJECT" --region=us-central1 --image="$IMAGE"
gcloud run jobs update commerce-eraser --project="$PROJECT" --region=us-central1 --image="$IMAGE"
gcloud run jobs update commerce-extractor --project="$PROJECT" --region=us-central1 --image="$IMAGE"
python3 scripts/manage.py package
gcloud storage cp .local/package/platform.zip .local/package/release.zip "gs://${PROJECT}-commerce-artifacts/"
gcloud storage cp spark/job.py "gs://${PROJECT}-commerce-artifacts/spark/job.py"
```

The private scenarios modify source inputs and may add identifiable `SCN-...`
synthetic orders to the curated tables. Baseline million-order evidence should be
captured before running them. Keep ordinary source-generation schedules paused
while comparing before/after totals; restore their previous state afterwards.
Do not disable alerts. Scenario 5 instead requires the actual scheduled workflows.

Convenience function, for the current shell only:

```bash
scn() {
  python3 scripts/scenarios.py run "$@" \
    --project="$PROJECT" --session="$SESSION" --day="$DAY"
}
```

## Processing a checkpoint

Whenever a scenario says **process/publish**, choose a new batch ID, for example
`scn-acceptance-a-06-inferred`. Submit using:

```bash
export RUN=scn-acceptance-a-06-inferred
python3 scripts/scenarios.py process --project="$PROJECT" --session="$SESSION" \
  --day="$DAY" --run-id="$RUN" --stop-airflow
```

On this trial deployment, `--stop-airflow` is required to free CPU quota. On a
project with sufficient quota, omit it. Submission is asynchronous; a disconnected
terminal does not cancel a batch. Do not resubmit a batch ID.

```bash
gcloud dataproc batches describe "$RUN" --project="$PROJECT" --region=us-central1 \
  --format='yaml(state,stateMessage)'
```

When the batch is terminal:

```bash
python3 scripts/scenarios.py finish --project="$PROJECT" --session="$SESSION" \
  --day="$DAY" --run-id="$RUN" --restart-airflow
```

This refuses active batches, restarts Airflow, and publishes only a successful
Spark batch. For an expected failure, use `--no-publish`. `finish` can be retried
after a disconnect; publishing an already completed run is a replay, so inspect
the Cloud Run execution status before intentionally repeating it.

### Trial-account boundary

The stop-Airflow workflow supports data/recovery tests. It does not demonstrate
automatic hourly freshness or automatic late-file recovery at 06:00 UTC. Scenario
5 must be run on a topology with enough concurrent quota or a separately
implemented serverless orchestration path. Do not present a manually invoked
Spark run as scheduled recovery. A real one-hour chaos run cannot be abbreviated.

## 1. Interrupt extraction at page 50 of 75

Use a seeded day with approximately 16,667 source orders and no prior run using
this session's crash-test revision:

```bash
scn 1 --phase run
```

The runner uses the deployed Cloud Run extractor job with 225 rows/page, requires
exactly 75 pages, fails that job after page 50, checks exactly 50 partial objects
and no `_SUCCESS`, resumes the same logical
extraction, and compares distinct IDs and a normalized content checksum with a
clean extraction. Pagination tokens and duplicate boundary rows are excluded
from the semantic comparison. No raw order/customer payload is committed as
public evidence. If the source day is not a 75-page day, the test fails rather
than claiming the required scenario ran.

If Cloud Shell times out while downloading verification pages, resume the same
session instead of repeating the crash/recovery jobs:

```bash
scn 1 --phase run --resume --download-transport=gcloud
```

Committed manifests are reused. Pages are downloaded once and checksum-verified
while computing the semantic summary; raw responses remain in memory. Verified
aggregate summaries are checkpointed against their manifest checksum so a later
clean-run download failure can resume without rereading the recovered run.
The optional gcloud transport uses `gcloud storage cat` rather than the Python
SDK download connection. It does not skip checksum verification.

For sessions started before partial-state persistence was added, resume requires
an actual page-50 Cloud Run failure log and a completion marker whose GCS creation
timestamp is later than that failure. If those observations cannot be recovered,
the runner returns BLOCKED instead of inventing a passing partial-run check.

## 2. API chaos for one real hour

```bash
scn 2 --phase run --duration 3600
```

This sets the live source control to 30% injected 429 and 10% injected 503,
exercises the real retry function against HTTP for one elapsed hour, and records
status counts, exhausted retry budgets and maximum granted client requests per
wall-clock second. The shared Firestore limiter remains in use. Error proportions
are stochastic observations; the configured rates are not promised as exact
sample percentages. The previous chaos configuration is restored on normal exit
and Python exceptions, including Ctrl+C. A killed Cloud Shell VM cannot execute
`finally`: record/restore `source/control/chaos.json` before/after the run if the
terminal is forcibly destroyed. The runner saves the previous configuration in
its ignored private checkpoint and takes a shared acceptance-chaos lease. After a
forcibly terminated run, restore it before starting another chaos/backfill test:

```bash
python3 scripts/scenarios.py restore-chaos --project="$PROJECT" --session="$SESSION" --day="$DAY"
```

Do not invoke restoration while the original test process is still running.

Attach API and extractor Cloud Logging excerpts for this hour, the deployment's
shared limiter behavior, and the relevant Monitoring notification if retries are
exhausted. The checkpoint checks that request attempts stay bounded at seven, whether a
request succeeds or exhausts its budget. The PDF permits a clean failed
extraction with a real alert; a request probe alone is not proof that an
extraction failure stayed unpublished and sent that alert.

## 3. Parallel 14-day backfill

Choose `DAY=2026-10-29` so all fourteen days are populated, then:

```bash
scn 3 --phase run
```

For each date the suite extracts a daily baseline and 24 hourly windows with four
workers, compares normalized distinct counts/checksums, verifies nonempty source
days, and measures aggregate limiter grants. Separate logical run prefixes and
checksum-verified manifests prevent overlapping raw writes. Attach actual
extractor/rate-limit logs. Also process the resulting history once and attach
curated/report comparisons against the pre-test baseline; raw equivalence alone
does not establish all downstream behavior. Restore `DAY` afterwards.

## 4. Refund a twenty-day-old order

```bash
scn 4 --phase prepare
# process/publish as RUN=scn-acceptance-a-04-before
scn 4 --phase refund --run-id="$RUN"
# process/publish as a NEW RUN=scn-acceptance-a-04-after
scn 4 --phase verify --run-id="$RUN"
```

This creates a completed synthetic order twenty days before `DAY`, captures its
historical revenue baseline, then publishes a source refund event at `DAY`. The
final checks require refunded curated status, a $100 decrease in the historical
daily-sales report and recomputed status rows for that historical date. Freeze
unrelated source changes while measuring the revenue delta.

## 5. Five-hour-late items and D-4 correction

Choose a business partition date `DAY` and stage before **06:00 UTC on DAY+1**:

```bash
scn 5 --phase prepare
```

The suite creates an order plus a pending items manifest whose marker cannot be
released until `DAY+1 11:00 UTC`, and stages a separate D-4 baseline. The actual
scheduled workflow must publish the tested logical partition at 06:00. Confirm
Airflow's logical date and readiness date alignment before scheduling this test.
The current daily DAG uses `ds`: its 06:00 run has the preceding business day as
the logical partition. The runner follows that convention explicitly.

At cutoff, capture:

```bash
scn 5 --phase cutoff
```

This requires a provisional publication within five minutes of the real cutoff,
records D-4's refresh and publishes a corrected D-4 items file **to landing only**.
It deliberately doubles that source fixture's item total; the expected D-4
outcome is a rebuilt mismatch/provisional partition, not a silently FINAL day.

Keep the release scheduler and automatic late-file discovery running. After the
real five-hour delay and automatic processing:

```bash
scn 5 --phase verify
```

The verifier does not release, ingest or process the file itself. It requires the
late raw marker, FINAL status for D, a newly refreshed D-4 status, and D-4's new
item total/reconciliation. Attach scheduler/DAG timestamps to prove automation.
This is blocked on the current concurrent-CPU-limited trial topology. Store that
limitation as BLOCKED; never shorten the clock or manually trigger a run and
label it scheduled behavior.

## 6. Unknown customer and product, then resolution

```bash
scn 6 --phase prepare
# process/publish as a new RUN
scn 6 --phase inferred --run-id="$RUN"
scn 6 --phase resolve
# process/publish as another new RUN
scn 6 --phase verify --run-id="$RUN"
```

Both dimensions must first be inferred, then resolved. The resolve phase is
blocked unless the inferred checkpoint was captured. Fixture identities are
unique to this session so existing real snapshots cannot accidentally satisfy
the test.

## 7. Region changes mid-month (report 6)

```bash
scn 7 --phase prepare
# process/publish with run date on/after the 17th, using a new RUN
scn 7 --phase verify --run-id="$RUN"
```

A new synthetic customer changes US to GB on the 16th, with $100/$200 orders
before/after the change. The verifier compares report 6 with its captured
baseline: historical attribution must increase US by $100 and GB by $200;
current-region attribution must increase GB by $300 and US by $0. Unrelated
changes to the same monthly report invalidate the comparison and must not be
ignored.

## 8. Low malformed rate succeeds; high rate fails

```bash
scn 8 --phase prepare
# process/publish as a new RUN
scn 8 --phase accepted --run-id="$RUN"
scn 8 --phase reject
# process under a new RUN; EXPECT FAILURE; finish with --no-publish
scn 8 --phase verify --run-id="$RUN" --batch-id="$RUN"
python3 scripts/scenarios.py retire 8 --project="$PROJECT" --session="$SESSION" --day="$DAY"
```

The controlled batch has exactly five malformed rows out of 10,000, then 500 out
of 10,000. The accepted checkpoint counts only quarantine rows from its own
source-run ID. Rejection checks require FAILED Spark, the precise DQ message, no
processed success marker and unchanged contents across all six curated tables. Attach the actual
DQ failure/quarantine alert notification. Retirement is blocked until rejection
has been verified. It withdraws only this session's rejected markers from raw
and landing and archives them in the same buckets, retaining payloads and checksums
without reingesting the rejected batch on the next discovery scan.

## 9. Additive and breaking schema drift

```bash
scn 9 --phase prepare
# process/publish as a new RUN
scn 9 --phase accepted --run-id="$RUN"
scn 9 --phase reject
# process under a new RUN; EXPECT FAILURE; finish with --no-publish
scn 9 --phase verify --run-id="$RUN" --batch-id="$RUN"
python3 scripts/scenarios.py retire 9 --project="$PROJECT" --session="$SESSION" --day="$DAY"
```

The additive snapshot must deliver `loyalty_tier=gold` into the current customer
dimension. The breaking fixture renames `unit_price` to `price`. Verification
requires `SCHEMA_BREAK source=items missing_columns=unit_price` in the actual
batch log, no processed marker and unchanged contents across all six curated tables. Attach the precise
alert notification before retiring the rejected input.

## 10. Two same-date publication runs

Use an existing successfully published `RUN` whose run date equals `DAY`:

```bash
scn 10 --phase run --run-id="$RUN"
```

The first Cloud Run execution holds the actual warehouse publication lease for
180 seconds. After it acquires the lease, a second execution of the same run is
submitted. The first must succeed, the competitor must fail, and committed contents across all six curated
tables must remain unchanged. Preserve both execution IDs and add the
`Busy` rejection log. This deliberately exercises same-run publication as required
by scenario 10; the separate broad idempotency exercise can remain deferred.

## 11. Analyst denial and audited support lookup

The optional Terraform setup creates the two test identities without changing the
existing user/group persona configuration. Add these to private tfvars and review
the plan before applying (keep `enable_budget = false` if the budget is deferred):

```hcl
enable_acceptance_personas = true
acceptance_operator_email = "YOUR_GOOGLE_USER_EMAIL"
```

```bash
terraform -chdir=infra plan -var="enable_budget=false"
terraform -chdir=infra apply -var="enable_budget=false"
```

This creates `commerce-test-analyst@PROJECT.iam.gserviceaccount.com` and
`commerce-test-support@PROJECT.iam.gserviceaccount.com`, grants only the analyst's
marts reader/job creator access, the support account's lookup invocation and the
named operator's impersonation permission on those two accounts. It also enables
the IAM Credentials API. No owner/editor or vault access is granted to either.

Alternatively supply two genuinely distinct service accounts configured as the analyst and
support personas. Neither can be a project owner/editor or inherit broad access.
The analyst needs marts-only dataset access and BigQuery job creation; the
support principal needs invocation of `commerce-pii-lookup`. The operator needs
`roles/iam.serviceAccountTokenCreator` on those two accounts; enable
`iamcredentials.googleapis.com`. No key files are used.

```bash
scn 11 --phase run --analyst-sa="commerce-test-analyst@${PROJECT}.iam.gserviceaccount.com" \
  --support-sa="commerce-test-support@${PROJECT}.iam.gserviceaccount.com" --customer-id=CUST-10
```

The suite impersonates the analyst to query marts and attempt a vault query, then
uses a short-lived audience-bound support ID token for lookup and verifies an
audit entry after the request. Contact payloads and tokens are never emitted to
public evidence. One Gmail assigned to every persona cannot pass this test.

## 12. Customer deletion across layers

Run last, after retiring deliberately broken fixtures:

```bash
scn 12 --phase prepare
# process/publish as a new RUN
```

The prepare phase creates a session-specific synthetic subject and a synthetic
vault contact. Pause source Cloud Scheduler jobs, Airflow source/discovery DAGs,
and wait for in-flight jobs to finish. For the six source schedules:

```bash
for name in advance release items customers products fx; do
  gcloud scheduler jobs pause "commerce-$name" --project="$PROJECT" --location=us-central1
done
```

Record which schedules were enabled so you can restore only those afterwards.
Pause `commerce_orders`, `commerce_daily_files`, `commerce_weekly_products`,
`commerce_late_files` and `commerce_process` in Airflow and wait for their queued
and running DAG runs to finish. The runner checks these states and in-flight Cloud
Run executions before calling the eraser; it will return BLOCKED if writers remain.
Then run:

```bash
scn 12 --phase run --run-id="$RUN"
```

This executes the deployed `commerce-eraser` Cloud Run job using its attached
runtime identity, scans JSON/CSV/Parquet in source,
landing, raw, processed and quarantine for remaining subject IDs/tokens/order IDs,
queries curated facts/dimensions, staging tables and vault, verifies an evidence record and checks
elapsed time against 72 hours. Then replay and
repeat the absence checks before declaring the scenario complete. Retained
tombstones/audit evidence are intentional regeneration controls. BigQuery time
travel can retain old data up to 48 hours; the evidence must state this window.

The sweep is expensive on the full history. Do not rerun the unbounded vault
loader to provision this single synthetic subject; the prepare phase writes only
its own contact. Restore the prior schedule states after the final sweep.

## Evidence and review

If a checkpoint returns `ERROR` with only an exception type, run the read-only
diagnostic probes before retrying a scenario:

```bash
python3 scripts/scenarios.py doctor --project="$PROJECT" --session="$SESSION" --day="$DAY"
```

This refreshes ADC and reads the source-catalog metadata and one Firestore lease
document with bounded timeouts and RPC retries disabled. It does not create a
lease, change chaos, submit a job or alter fixtures. The public result identifies
the failing probe. Full exception chains from probes and scenario failures are
saved in owner-readable files under ignored `evidence/private/SESSION/`. Review
those locally; never commit them or paste credentials/contact payloads from them.
The public report contains only exception types and private-file pointers.

```bash
python3 scripts/scenarios.py report --session="$SESSION"
git status --short
```

Every checkpoint records start/end UTC timestamps, project, scenario, phase and
actual checks. `PASSED` is a checkpoint result, not an assertion that all PDF
requirements were proven. The summary leaves scenarios needing scheduler logs,
alert delivery, downstream equivalence or retention/replay review explicitly
marked `CHECKPOINTS_PASSED_REVIEW_REQUIRED`. Missing phases remain INCOMPLETE;
missing identities, timing prerequisites and unavailable runs are BLOCKED.

Review public files before committing `evidence/cloud/SESSION/`. Do not commit
`evidence/private/`, CLI credentials, raw lookup responses or Terraform state.
