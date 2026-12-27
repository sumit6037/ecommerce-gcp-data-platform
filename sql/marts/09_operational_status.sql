CREATE OR REPLACE VIEW `{project}.marts.operational_order_status` AS
SELECT o.order_date,c.region,o.order_status,COUNT(*) order_count,
 SUM(IF(o.order_status='completed',o.order_total_usd,0)) completed_revenue_usd,
 MAX(o.updated_at) source_watermark,ARRAY_AGG(DISTINCT o.source_run_id) source_run_ids
FROM `{project}.curated.orders` o JOIN `{project}.curated.dim_customer` c
ON o.customer_token=c.customer_token AND o.created_at>=c.valid_from AND (o.created_at<c.valid_to OR c.valid_to IS NULL)
GROUP BY 1,2,3;
