CREATE OR REPLACE VIEW `{project}.marts.monthly_region_comparison` AS
WITH historic AS (
 SELECT DATE_TRUNC(o.order_date,MONTH) month,c.region,SUM(o.order_total_usd) historical_region_revenue_usd
 FROM `{project}.curated.orders` o JOIN `{project}.curated.dim_customer` c
 ON o.customer_token=c.customer_token AND o.created_at>=c.valid_from AND (o.created_at<c.valid_to OR c.valid_to IS NULL)
 WHERE order_status='completed' GROUP BY 1,2
), current_region AS (
 SELECT DATE_TRUNC(o.order_date,MONTH) month,c.region,SUM(o.order_total_usd) current_region_revenue_usd
 FROM `{project}.curated.orders` o JOIN `{project}.curated.dim_customer` c USING(customer_token)
 WHERE o.order_status='completed' AND c.is_current GROUP BY 1,2
)
SELECT COALESCE(h.month,c.month) month,COALESCE(h.region,c.region) region,
 COALESCE(h.historical_region_revenue_usd,0) historical_region_revenue_usd,
 COALESCE(c.current_region_revenue_usd,0) current_region_revenue_usd
FROM historic h FULL JOIN current_region c USING(month,region);
