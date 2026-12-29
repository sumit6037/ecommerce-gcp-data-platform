# Acceptance evidence

The baseline deployment has been exercised in the user's GCP project, including
million-order history publication and quarantine recovery. The twelve exact
acceptance scenarios below are **not yet verified as a complete suite**.

For submission, [the scenario outcome assessment](../docs/scenario-outcome-assessment.md)
provides a source-based expectation for each case, clearly separating observed
results, unverified predictions and known blockers. No additional tests were run
to prepare that document; it is not substituted for missing live evidence.

The runnable operator-assisted suite is [scripts/scenarios.py](../scripts/scenarios.py).
Follow [the scenario runbook](../docs/scenarios.md) for setup, each scenario's phases,
trial-quota limits, rejected-fixture retirement, identity prerequisites and evidence
review. Run `python3 scripts/scenarios.py list` to list all twelve cases.

Live checkpoint JSON is written under `evidence/cloud/SESSION/scenario-NN/`;
private checkpoint state stays under ignored `evidence/private/SESSION/`. The local
test report does not establish cloud IAM, alert delivery or service-level compliance.

| # | Scenario | Evidence to capture | Status |
|---|---|---|---|
| 1 | Kill extraction at page 50/75, rerun | Failed attempt has no marker; committed distinct ID count and checksum equal clean run | Cloud checkpoint PASSED; [report](cloud/acceptance-b/scenario-01/20261229T165212037600Z-run.json) |
| 2 | 30% 429 and 10% 5xx for an hour | Error rates, retry counts, global request rate, successful completion or alert | Started; completed-hour report not yet available |
| 3 | Parallel 14-day backfill | Per-date checksums against sequential baseline; shared rate-limit logs | Cloud pending |
| 4 | Refund a 20-day-old order | Before/after fact, revenue and partition-status queries | Cloud pending |
| 5 | Five-hour-late items and D-4 correction | 06:00 provisional state, late arrival marker, final state, corrected totals | Automatic workflow blocked by current trial CPU topology |
| 6 | Unknown customer/product | Inferred dimension versions followed by resolved versions | Cloud pending |
| 7 | Region changes mid-month | Monthly historical/current region comparison query | Cloud pending |
| 8 | 0.05% then 5% malformed rows | Quarantine count; failure and no publication at high threshold | Cloud pending |
| 9 | Additive/breaking schema drift | loyalty_tier output; alert naming items/unit_price for breaking change | Contract unit test; cloud pending |
| 10 | Concurrent same-date runs | DAG serialization and publication lease; one consistent committed result | Lease unit test; cloud pending |
| 11 | Analyst denied/support allowed | Real principal identities, deny response, successful lookup and audit record | Cloud pending; audience mismatch identified by source review |
| 12 | Erase a customer | Cross-layer verification and deletion-evidence record | Local deletion test; cloud pending |

Never commit bearer tokens, secret values, authorization headers, Terraform state or
unsanitized contact lookup responses. Keep sensitive captures under ignored `evidence/private/`.
Run `py scripts/capture_local_evidence.py` to regenerate the actual local test report.
