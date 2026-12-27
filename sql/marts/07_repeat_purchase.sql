CREATE OR REPLACE VIEW `{project}.marts.repeat_purchase_rate` AS
WITH calendar AS (
 SELECT day FROM UNNEST(GENERATE_DATE_ARRAY((SELECT MIN(order_date) FROM `{project}.curated.orders`),
 (SELECT MAX(run_date) FROM `{project}.ops.runs` WHERE state IN ('PUBLISHING','SUCCEEDED')))) day
), customer_counts AS (
 SELECT d.day,c.segment,o.customer_token,COUNT(*) purchases
 FROM calendar d JOIN `{project}.curated.orders` o ON o.order_date BETWEEN DATE_SUB(d.day,INTERVAL 29 DAY) AND d.day
 JOIN `{project}.curated.dim_customer` c ON o.customer_token=c.customer_token AND o.created_at>=c.valid_from
 AND (o.created_at<c.valid_to OR c.valid_to IS NULL)
 WHERE o.order_status='completed' GROUP BY 1,2,3
)
SELECT day,segment,COUNT(*) purchasing_customers,COUNTIF(purchases>=2) repeat_customers,
 SAFE_DIVIDE(COUNTIF(purchases>=2),COUNT(*)) repeat_purchase_rate FROM customer_counts GROUP BY 1,2;
