# Operations runbook

Run commands from the repository root. Use the project and region in your private
`infra/terraform.tfvars`. The Python management script works on Windows and Linux.

If Terraform only prints installation instructions in Cloud Shell, run
`python3 scripts/install_terraform.py`, then repeat the original management command.
The binary persists under `~/.local/bin` and is discovered without changing PATH.

## First deployment and initial data

1. Authenticate gcloud and Application Default Credentials with your personal project.
2. Fill in the example tfvars, including real Google Groups and an epoch 60 days before
   your intended demo date. Review `py scripts/manage.py deploy` and apply using
   `py scripts/manage.py deploy --apply`.
3. Run `py scripts/manage.py seed`. It generates the million-order ledger and file history.
4. Connect to Airflow through IAP (substitute your project and zone):

```text
gcloud compute ssh commerce-airflow --project PROJECT --zone us-central1-a --tunnel-through-iap -- -L 8080:localhost:8080
```

5. On the VM, `cd /opt/commerce`. Load initial file history before processing the backfill:

```text
sudo docker compose -f airflow/compose.yaml exec scheduler python -m scripts.bootstrap_history --start YYYY-MM-DD --end YYYY-MM-DD
```

6. Execute the vault job once: `gcloud run jobs execute commerce-vault --region REGION
   --project PROJECT --wait --args=vault,--date,YYYY-MM-DD`.
7. Backfill one seeded date first using the management command below. It extracts all
   24 hourly windows, unpauses `commerce_process`, and queues one processing run.
   Wait for that run's Spark and BigQuery tasks to succeed, then backfill the remaining
   seeded range. Check the Cloud Monitoring dashboard, `ops.runs`, `ops.dq_results`
   and partition statuses. The orders DAG can remain paused during CLI backfill.
8. Unpause `commerce_orders`, `commerce_daily_files`, `commerce_weekly_products`,
   `commerce_late_files`, `commerce_observability` and `commerce_process` in the UI. `commerce_process` is
   triggered by upstream readiness, not a clock schedule.

The admin password is in Secret Manager (`commerce-airflow-password`), not the repository.
VM startup logs are available in the serial console. Initial seeding and backfills are
not claimed to complete in 20 minutes; measure the assessment's recovery/redeployment
requirement against an already populated project and record the observed timing.

### Defer the optional budget

On a new deployment, use `python3 scripts/manage.py deploy --skip-budget` to preview,
then `python3 scripts/manage.py deploy --apply --skip-budget` to deploy. This defers only
the billing-budget resources; the billing link on the project must stay active. Source
and pipeline monitoring continue to be deployed. `billing_account` can be omitted when
the budget is disabled. Keep using the flag, or persist `enable_budget = false`, until
you are ready to configure a budget.

To enable it later, set `enable_budget = true`, the account ID and the budget's currency
and whole-unit amount in tfvars, then run a normal Terraform plan/apply. Review the
plan: changing an already-enabled budget to disabled removes that budget resource.

## Rerun and backfill

```powershell
py scripts/manage.py backfill --start 2026-12-01 --end 2026-12-14
py scripts/manage.py replay --start 2026-10-29 --end 2026-12-27
```

Backfill runs hourly extraction windows with at most four active runs. Rate limiting
remains shared. Replay triggers processing of available committed raw history without
requesting the upstream API again. The end date supplies the analytics run date; raw
replay currently reconstructs all available history, a safe superset of the date range.
To rerun a single date, use the same start and end. Never manually add a `_SUCCESS` file.

For a trial project whose CPU quota cannot run Airflow and Serverless Spark together,
use `python3 scripts/manage.py backfill --start YYYY-MM-DD --end YYYY-MM-DD --extract-only`.
This waits for extraction and does not queue processing. Keep Airflow running during
extraction; stop it only for the separately submitted Spark batch. Restart it after
the batch ends, then publish that batch's run ID through `commerce-publisher`.
Initial file ingestion must cover the same range. Existing December 27 vault contacts
can serve the seeded October 29–December 27 history: the raw customer snapshots supply
the historical observations to Spark. Avoid rerunning the current vault loader after
ingesting all snapshots, since it materializes the entire customer history in memory.

If extraction fails with `run.operations.get` denied, Airflow's job-level execution
grant is working but regional operation polling is missing. Apply the
`google_project_iam_member.airflow_operations` Terraform resource (which also creates
its single-permission custom role), then rerun backfill. The helper retries failed
tasks while retaining successful task results. No image rebuild or VM restart is needed.

## Late, corrected or broken files

At 06:00 UTC the daily DAG checks readiness and triggers a provisional publication even
if an optional file sensor times out. The 15-minute discovery DAG ingests late markers
and revisions from the last seven days, then triggers recomputation. Review status via
`GET /v1/datasets/daily_finance/partitions/YYYY-MM-DD`. A partition becomes FINAL only
after reconciliation and readiness gates pass; later corrections may revise it.

An additive `loyalty_tier` is accepted. A missing required `unit_price` is blocked with
`SCHEMA_BREAK source=items missing_columns=unit_price`. Correct the source or deploy a
reviewed contract/transformation migration, then rerun. Never rename columns silently.

To generate controlled inputs from the deployment environment:

```text
gcloud run jobs execute commerce-items --region REGION --wait --args=generate,--date,2026-12-01,--source,items,--correction
gcloud run jobs execute commerce-customers --region REGION --wait --args=generate,--date,2026-12-02,--source,customers,--drift,additive
gcloud run jobs execute commerce-items --region REGION --wait --args=generate,--date,2026-12-02,--source,items,--drift,breaking
```

Use a new source revision/date for malformed-row experiments; committed source batches
are immutable. Use `--malformed-rate,0.05` for the failure case and `0.0005` for tolerance.
For a controlled delayed arrival, set `ITEMS_DELAY_HOURS=5` on the items generation job.
It writes a pending manifest with no success marker. The release job checks every 15
minutes and publishes the marker when the configured business-day due time plus delay
has passed. Reset the setting after the scenario.

## Quarantine

Quarantine contains source-run IDs, record hashes and reason codes, with no raw personal
payloads. Find the matching raw manifest, fix the source version, ingest the corrected
batch, and replay the date. If the raw retention period has expired, restore a permitted
non-PII source archive or request a corrected source snapshot. Do not weaken the threshold
to publish corrupt data. The 5% failure case must leave curated publication unchanged.

## API chaos and interrupted extraction

Create a JSON object with `rate_429`, `rate_5xx`, `rate_slow`, `duplicates` and `seed`, then
upload it to `gs://PROJECT-commerce-source/control/chaos.json`. For the stress scenario,
set 0.30 and 0.10 and observe for a full hour. Remove or replace this control object
afterwards. The hard five-request-per-second limit still applies when chaos is disabled.

Set `KILL_AFTER_PAGE=50` on one extractor execution, use a prepared 75-page source
snapshot, and verify there is no raw success marker. Rerun the same interval with the
injection disabled, then compare distinct order IDs, min/max IDs and a checksum with a
clean extraction. The unit suite covers exactly 75 pages; the seeded cloud hourly window
does not automatically contain 75 pages at the default page size.

## Support and analyst access

Analysts use their own group identity to query `marts`; a direct vault query must be denied.
Only support group members can invoke `pii-lookup`. Obtain an ID token with audience
`https://commerce-pii.PROJECT.internal`. Send the complete signed token in `Authorization`.
If using `X-Serverless-Authorization` for Cloud Run IAM as well, send the same signed token
there; the application verifies the intact Authorization token. Call
`GET /v1/customers/CUST-N` and confirm a row in `ops.lookup_audit` records the individual
identity, token, timestamp and outcome. A failed audit write blocks the lookup response.

## Deletion within 72 hours

Pause source Scheduler jobs and ingestion DAGs for a controlled verification window.
Allow active uploads/jobs to finish; do not delete objects under a running Spark read.

```powershell
py scripts/manage.py delete --customer-id CUST-10
py scripts/manage.py replay --start 2026-10-29 --end 2026-12-27
```

Inspect the evidence under `ops/deletions/` and `ops.deletion_evidence`. Verify the token
is absent from curated facts, observations, dimensions, vault, staging and Parquet; confirm
raw/landing/source records are removed and manifests still validate. Verify no other
customer's data was removed. Resume schedules, run another snapshot and replay, and check
the tombstone prevents regeneration. Repeat the sweep if an in-flight upload appeared.

GCS soft-delete and versioning are disabled. BigQuery time travel retains inaccessible
deleted versions for up to 48 hours; provider-managed fail-safe can retain a further seven
days. Audit and deletion-evidence records retain a token. Document these periods in the
assessment evidence rather than claiming immediate destruction of provider backups.

## Rotate credentials and keys

For the upstream API bearer token, add a fresh Secret Manager version using an interactive
secret input/file outside Git. Both API and extractor read `versions/latest`. Drain active
extractions because old pagination-token signatures will no longer validate, then rerun
their windows with a new extraction revision. Disable the old version after verification.

For the tokenization key, do **not** simply switch HMAC bytes: that changes every customer
identifier. Pause processing and marketing exports, retain the old key for reads, prepare
a secured old-token/new-token mapping from permitted source identity data, rewrite all
token-bearing tables and files (including tombstones and audit linkage), validate joins,
then switch the active version and resume. Historical raw PII retention limits whether
that mapping can be constructed. This disruptive migration is not automated. Rewrapping
the same HMAC secret under a new encryption key preserves customer tokens.

## Incident response and cost

An alert must identify DAG, task, logical date, error and log link. Use its run ID to join
Cloud Run, Dataproc, BigQuery and Airflow records. Check `ops.dq_results` before clearing
a failed task. A successful retry must not depend on manually editing curated tables.

If IAM reports that a configured group principal is actually a user, either supply real
Google Groups or explicitly set `persona_identity_type = "user"` for initial setup with
individual Google accounts. Keep the existing Terraform state and rerun the deployment;
there is no need to destroy successful resources. Before the assessment, use distinct
persona identities and the required group-based support access to demonstrate isolation.
Failure and DQ metric alerts use separate OR conditions with explicit resource types for
Cloud Run jobs, Dataproc batches, and Airflow logs from global/Compute Engine resources.

The budget sends alerts at 50%, 90% and 100%; it is not a spending cap. Record actual
billing totals after the live run. Suspend source schedules and stop the Airflow VM
outside the demonstration window. To remove everything created by this Terraform stack:

```powershell
py scripts/manage.py teardown --apply
```
