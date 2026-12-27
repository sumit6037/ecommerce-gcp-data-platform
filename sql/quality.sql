WITH checks AS (
 SELECT 'orders_unique' check_name,COUNT(*)-COUNT(DISTINCT order_id) violations FROM `{stage_orders}`
 UNION ALL SELECT 'items_unique',COUNT(*)-COUNT(DISTINCT CONCAT(order_id,'/',item_id)) FROM `{stage_items}`
 UNION ALL SELECT 'orders_required',COUNTIF(order_id IS NULL OR customer_token IS NULL OR created_at IS NULL OR updated_at IS NULL) FROM `{stage_orders}`
 UNION ALL SELECT 'amount_ranges',COUNTIF(order_total<0 OR order_status NOT IN ('placed','completed','refunded','cancelled')) FROM `{stage_orders}`
 UNION ALL SELECT 'items_ranges',COUNTIF(quantity<=0 OR unit_price<0 OR product_id IS NULL) FROM `{stage_items}`
 UNION ALL SELECT 'freshness',IF(COUNT(*)>0 AND MAX(updated_at)<TIMESTAMP_SUB(TIMESTAMP('{run_date}'),INTERVAL 2 DAY),1,0) FROM `{stage_orders}`
 UNION ALL SELECT 'volume_anomaly',IF((SELECT COUNT(*) FROM `{project}.curated.orders`)>100 AND COUNT(*) < (SELECT COUNT(*)*.5 FROM `{project}.curated.orders`),1,0) FROM `{stage_orders}`
 UNION ALL SELECT 'deleted_customer',COUNT(*) FROM `{stage_orders}` JOIN `{project}.ops.tombstones` USING(customer_token)
)
SELECT check_name,violations=0 passed,violations FROM checks;
