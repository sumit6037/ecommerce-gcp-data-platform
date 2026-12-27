CREATE OR REPLACE VIEW `{project}.marts.reconciliation_exceptions` AS
WITH clock AS (SELECT TIMESTAMP_ADD(TIMESTAMP(MAX(run_date)),INTERVAL 6 HOUR) as_of FROM `{project}.ops.runs` WHERE state IN ('PUBLISHING','SUCCEEDED'))
SELECT order_id,order_date,reconciliation_status,order_total,item_total,source_run_id
FROM `{project}.curated.orders`,clock
WHERE reconciliation_status!='matched' AND TIMESTAMP_ADD(created_at,INTERVAL 8 HOUR)<=as_of
UNION ALL
SELECT i.order_id,MIN(i.order_date),'order_pending',CAST(NULL AS NUMERIC),SUM(i.line_total),MIN(i.source_run_id)
FROM `{project}.curated.items` i LEFT JOIN `{project}.curated.orders` o USING(order_id) CROSS JOIN clock
WHERE o.order_id IS NULL AND TIMESTAMP_ADD(i.updated_at,INTERVAL 8 HOUR)<=as_of GROUP BY i.order_id;
