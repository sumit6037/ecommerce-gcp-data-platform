# Orders extraction job

`python -m commerce.jobs extract --date 2026-12-01T00:00:00Z`

An explicit logical date is required. Configure `ORDERS_URL`, `RAW_BUCKET`, the API token
Secret Manager resource and attached GCP identity. `PAGE_SIZE` controls the source page size.
`KILL_AFTER_PAGE=50` injects an interruption. Retry attempts are bounded, 401 fails immediately,
429 honours Retry-After, and every parallel execution shares the global request budget.
Only a verified run manifest and success marker expose the raw extraction downstream.
