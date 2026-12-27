CREATE OR REPLACE VIEW `{project}.marts.top_products` AS
WITH revenue AS (
 SELECT DATE_TRUNC(o.order_date,MONTH) month,i.product_id,SUM(i.line_total_usd) revenue_usd,
 ARRAY_AGG(DISTINCT i.source_run_id) source_run_ids
 FROM `{project}.curated.items` i JOIN `{project}.curated.orders` o USING(order_id)
 WHERE o.order_status='completed' GROUP BY 1,2
)
SELECT *,DENSE_RANK() OVER(PARTITION BY month ORDER BY revenue_usd DESC) revenue_rank
FROM revenue QUALIFY revenue_rank<=10;
