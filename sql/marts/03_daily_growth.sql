CREATE OR REPLACE VIEW `{project}.marts.daily_growth` AS
WITH calendar AS (
 SELECT day FROM UNNEST(GENERATE_DATE_ARRAY((SELECT MIN(order_date) FROM `{project}.curated.orders`),
 (SELECT MAX(run_date) FROM `{project}.ops.runs` WHERE state IN ('PUBLISHING','SUCCEEDED')))) day
), sales AS (
 SELECT order_date,SUM(IF(order_status='completed',order_total_usd,0)) revenue_usd FROM `{project}.curated.orders` GROUP BY 1
), daily AS (
 SELECT day order_date,COALESCE(revenue_usd,0) revenue_usd FROM calendar LEFT JOIN sales ON day=order_date
), lagged AS (SELECT *,LAG(revenue_usd) OVER(ORDER BY order_date) previous_revenue_usd FROM daily)
SELECT *,SAFE_DIVIDE(revenue_usd-previous_revenue_usd,previous_revenue_usd) growth_rate FROM lagged;
