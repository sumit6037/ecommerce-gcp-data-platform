# Implementation boundaries and required cloud verification

This repository is an implementation to run and validate, not evidence that a GCP live
assessment has passed. No cloud project credentials were supplied during coding, and
gcloud, Docker, Java and Spark were unavailable in the working environment. Terraform
has since been validated using a checksum-verified portable binary; Python/Spark CI passed.

- The user has supplied successful cloud deployment, container-build, DAG-import,
  Spark and BigQuery publication results, including one million distinct orders
  across sixty days. These baseline results do not verify all twelve live scenarios.
  The operator-assisted runner and required supplementary evidence are documented
  in `docs/scenarios.md`; new checkpoints remain pending until executed in GCP.
- The current trial project has twelve CPUs total and a two-CPU Airflow VM. Its
  Serverless Spark workload needs twelve CPUs, so the demonstrated trial workflow
  stops Airflow during processing. Automatic cutoff/late-file recovery and continuous
  hourly freshness are not demonstrated by that workflow. The PDF also permits an
  ephemeral Dataproc cluster, but this repository's current processing DAG uses
  Serverless; a smaller-cluster execution mode would require implementation and testing.
- Core tests and the small local demonstration exercise shared logic. The local reference
  processing code does not emulate every Spark/BigQuery feature or SCD2 reporting query.
- Available raw history is scanned for correctness. Large historical snapshot scans and
  full SCD2 rebuilds are expensive; benchmark before enabling continuous hourly operation.
- Raw PII snapshots have seven-day retention. The vault writer archives tokenized non-PII
  customer observations under raw/customer_history for historical replay. Run the initial
  vault/archive job before allowing raw PII snapshots to expire. Rebuilding contact details
  after retention requires the restricted vault or a new permitted source snapshot.
- A partition's fingerprint uses count/sum/min/max of row hashes. This is practical change
  detection, not a collision-proof proof of content equality; use a Merkle tree or per-file
  immutable manifest when stronger guarantees or higher volumes require it.
- Publication leases have fixed TTLs. Cloud task timeouts must remain shorter than their
  TTL. Long-running production jobs need renewable leases and fencing tokens.
- Deletion should be run while source schedules and ingestion are paused, followed by a
  replay and verification sweep. Tombstones prevent normal regeneration, but external
  in-flight uploads require the sweep. A production erasure workflow needs an automatic
  multi-pass reconciliation process and formal retention/legal-hold handling.
- Quarantine intentionally stores hashes/reasons instead of raw PII. A replay reads the
  referenced raw batch after the source is corrected; this is subject to raw retention.
- The source generator injects malformed numeric fields, missing columns and broken quoting.
  Verify exact quarantine fractions against Spark's permissive CSV parser in the cloud run.
- Per-run source lineage is carried to facts and observations. Aggregate marts can trace
  through their underlying rows; not every aggregate exposes an array of run IDs directly.
  Native Dataplex lineage emission is enabled for Spark and needs cloud verification.
- Infrastructure creates three threshold alert policies. A freshness-metric absence alert,
  independently backed-up Airflow metadata and redundant orchestration are production work.
- Cloud Run chaos uses a deterministic process-local call sequence. Reproducing an exact
  sequence across multiple replicas needs a shared sequence counter or single-replica demo mode.
- Application TLS and Google-managed at-rest encryption are used. CMEK is not enabled.
  Use CMEK for regulated data with appropriate key ownership and availability planning.
- Token-key rotation that changes HMAC bytes requires a coordinated identifier migration;
  adding a new Secret Manager version alone is unsafe. See the runbook.

Record cloud failures and improvements as real commits. Do not label unexecuted scenarios
as passed or include example query output as if it came from a deployed project.
