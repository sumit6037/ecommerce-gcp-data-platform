CREATE OR REPLACE VIEW `{project}.marts.frequent_customers` AS
WITH clock AS (SELECT MAX(run_date) run_date FROM `{project}.ops.runs` WHERE state IN ('PUBLISHING','SUCCEEDED'))
SELECT customer_token,COUNT(*) order_count,ARRAY_AGG(DISTINCT source_run_id) source_run_ids
FROM `{project}.curated.orders`,clock
WHERE order_date BETWEEN DATE_SUB(run_date,INTERVAL 29 DAY) AND run_date
GROUP BY 1 HAVING COUNT(*)>5;
