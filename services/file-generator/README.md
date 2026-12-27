# Synthetic source job

The Cloud Run jobs use `python -m commerce.jobs seed|generate|advance`.
`generate` supports `--date`, `--source`, `--correction`, `--malformed-rate` and `--drift`.
Cloud defaults are one million orders over 60 days, 200,000 customers and 5,000 products.
`SOURCE_DAY_OFFSET=1` makes daily file jobs create the previous business day's file.
The source-clock job `advance` uses the source wall clock; the extractor never does.

Files are stored with content-addressed payloads, a manifest and a checksummed `_SUCCESS`.
Reproducible corrections and schema variants use independent revision directories.
Customer deletion tombstones suppress regeneration of the deleted identity and its items.

`ITEMS_DELAY_HOURS=0..6` delays visibility of an items drop from its 02:00 UTC due time
on the following day. The payload and pending manifest exist first; no `_SUCCESS` exists
until the scheduled `release` job verifies and releases it. Corrections use the same
marker protocol. Raw snapshot PII expires after seven days; the vault writer preserves
tokenized customer history for replay under `raw/customer_history`.
