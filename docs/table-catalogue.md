# Table catalogue

Owner for every table: `commerce-engineering`; classifications and descriptions are
created by Terraform for every managed table and column. Raw contact fields in the vault
are `restricted-pii`; customer tokens and commercial data are `internal`.

| Table | Grain | Partition | Cluster | Load |
|---|---|---|---|---|
| curated.orders | One current row per order | order_date | customer_token, order_status | Guarded MERGE on order_id; derived reconciliation refreshed at equal timestamp |
| curated.items | One current row per order/item | order_date | order_id, product_id | Guarded MERGE on composite key |
| curated.customer_observations | Customer token/source effective timestamp | DATE(updated_at) | customer_token | MERGE; retain observation history |
| curated.product_observations | Product/source effective timestamp | DATE(updated_at) | product_id | MERGE; retain observation history |
| curated.dim_customer | Customer token/attribute validity interval | DATE(valid_from) | customer_token | Rebuild SCD2 intervals in publication transaction |
| curated.dim_product | Product/attribute validity interval | DATE(valid_from) | product_id | Rebuild SCD2 intervals in publication transaction |
| vault.customer_contacts | One current contact record per token | None | customer_token | Isolated vault writer MERGE |
| ops.runs | Processing run | run_date | state | MERGE state transitions |
| ops.partition_status | Data product/date | partition_date | dataset | MERGE with curated transaction |
| ops.dq_results | Run/check | DATE(checked_at) | run_id | Append |
| ops.source_readiness | Source/date/revision | source_date | source | Idempotent MERGE |
| ops.lookup_audit | Support lookup attempt | DATE(looked_up_at) | who | Append unique event_id |
| ops.tombstones | Deleted customer token | None | customer_token | Idempotent MERGE |
| ops.deletion_evidence | Deletion request | DATE(requested_at) | customer_token | Append |
| staging.*_RUN_ID | Snapshot of a processed table for a run | None | None | WRITE_TRUNCATE; dataset default expiration 24 hours |

The eight required marts and operational status are views under `marts`, rebuilt from
versioned SQL by deployment and the publication job. They inherit access only through
authorized views. Their SQL files define grouping grain and source-run attribution.

Partition pruning follows order creation dates for finance, rather than extraction dates:
a refund twenty days later updates the original business date. Clustering supports common
customer, order and product investigations. No single fixed grain is shared across all marts.
