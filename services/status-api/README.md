# Dataset status

Run the shared image with `SERVICE=status-api`. Cloud Run IAM protects invocation.

- `GET /health`
- `GET /v1/datasets/{name}/partitions/{YYYY-MM-DD}` returns status, last refresh, row count,
  DQ result, source watermark and the producing run ID from `ops.partition_status`.
- `GET /v1/datasets/{name}/freshness` returns the actual latest pipeline refresh.

Dataset names: `operational_orders` and `daily_finance`. Unknown partitions return 404.
No status is hard-coded in the service.
