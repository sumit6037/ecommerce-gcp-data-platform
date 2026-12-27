CREATE OR REPLACE VIEW `{project}.marts.daily_sales` AS
SELECT o.order_date,c.region,COUNT(*) completed_order_count,SUM(o.order_total_usd) revenue_usd,
 ARRAY_AGG(DISTINCT o.source_run_id) source_run_ids
FROM `{project}.curated.orders` o JOIN `{project}.curated.dim_customer` c
ON o.customer_token=c.customer_token AND o.created_at>=c.valid_from AND (o.created_at<c.valid_to OR c.valid_to IS NULL)
WHERE order_status='completed' GROUP BY 1,2;
