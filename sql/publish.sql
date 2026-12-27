-- All curated DML and consumer status changes form a single BigQuery transaction.
BEGIN TRANSACTION;
MERGE `{project}.curated.orders` t USING `{stage_orders}` s ON t.order_id=s.order_id
WHEN MATCHED AND (s.updated_at>t.updated_at OR (s.updated_at=t.updated_at AND s.record_hash>=t.record_hash)) THEN
 UPDATE SET customer_token=s.customer_token,order_status=s.order_status,order_total=s.order_total,
 currency=s.currency,created_at=s.created_at,updated_at=s.updated_at,source_run_id=s.source_run_id,
 record_hash=s.record_hash,order_date=s.order_date,order_total_usd=s.order_total_usd,
 item_total=s.item_total,reconciliation_status=s.reconciliation_status,inside_grace=s.inside_grace,
 customer_region=s.customer_region,customer_segment=s.customer_segment,customer_inferred=s.customer_inferred
WHEN NOT MATCHED THEN INSERT(order_id,customer_token,order_status,order_total,currency,created_at,updated_at,source_run_id,record_hash,order_date,order_total_usd,item_total,reconciliation_status,inside_grace,customer_region,customer_segment,customer_inferred)
VALUES(s.order_id,s.customer_token,s.order_status,s.order_total,s.currency,s.created_at,s.updated_at,s.source_run_id,s.record_hash,s.order_date,s.order_total_usd,s.item_total,s.reconciliation_status,s.inside_grace,s.customer_region,s.customer_segment,s.customer_inferred);
MERGE `{project}.curated.items` t USING `{stage_items}` s ON t.order_id=s.order_id AND t.item_id=s.item_id
WHEN MATCHED AND (s.updated_at>t.updated_at OR (s.updated_at=t.updated_at AND s.record_hash>=t.record_hash)) THEN
 UPDATE SET product_id=s.product_id,quantity=s.quantity,unit_price=s.unit_price,updated_at=s.updated_at,
 source_run_id=s.source_run_id,record_hash=s.record_hash,line_total=s.line_total,order_date=s.order_date,
 currency=s.currency,customer_token=s.customer_token,line_total_usd=s.line_total_usd,
 product_name=s.product_name,category=s.category,product_inferred=s.product_inferred
WHEN NOT MATCHED THEN INSERT(order_id,item_id,product_id,quantity,unit_price,updated_at,source_run_id,record_hash,line_total,order_date,currency,customer_token,line_total_usd,product_name,category,product_inferred)
VALUES(s.order_id,s.item_id,s.product_id,s.quantity,s.unit_price,s.updated_at,s.source_run_id,s.record_hash,s.line_total,s.order_date,s.currency,s.customer_token,s.line_total_usd,s.product_name,s.category,s.product_inferred);
MERGE `{project}.curated.customer_observations` t USING `{stage_customer_observations}` s
ON t.customer_token=s.customer_token AND t.updated_at=s.updated_at
WHEN MATCHED AND s.record_hash>t.record_hash THEN UPDATE SET region=s.region,segment=s.segment,
 marketing_consent=s.marketing_consent,loyalty_tier=s.loyalty_tier,source_run_id=s.source_run_id,record_hash=s.record_hash
WHEN NOT MATCHED THEN INSERT ROW;
MERGE `{project}.curated.product_observations` t USING `{stage_product_observations}` s
ON t.product_id=s.product_id AND t.updated_at=s.updated_at
WHEN MATCHED AND s.record_hash>t.record_hash THEN UPDATE SET product_name=s.product_name,category=s.category,
 list_price=s.list_price,source_run_id=s.source_run_id,record_hash=s.record_hash
WHEN NOT MATCHED THEN INSERT ROW;

-- Resolve an inferred member using its earliest actual snapshot when one arrives.
-- Its baseline is backdated to first use; later changes retain their observed effective dates.
CREATE TEMP TABLE customer_versions AS
WITH first_use AS (
 SELECT customer_token,MIN(created_at) first_seen FROM `{project}.curated.orders` GROUP BY 1
), observed AS (
 SELECT *,ROW_NUMBER() OVER(PARTITION BY customer_token ORDER BY updated_at) n
 FROM `{project}.curated.customer_observations`
), baseline AS (
 SELECT o.customer_token,o.region,o.segment,o.marketing_consent,o.loyalty_tier,
 IF(n=1,LEAST(o.updated_at,COALESCE(u.first_seen,o.updated_at)),o.updated_at) valid_from,
 FALSE is_inferred,o.source_run_id
 FROM observed o LEFT JOIN first_use u USING(customer_token)
 UNION ALL
 SELECT u.customer_token,'UNKNOWN','UNKNOWN','N',CAST(NULL AS STRING),u.first_seen,TRUE,'inferred'
 FROM first_use u WHERE NOT EXISTS(SELECT 1 FROM observed o WHERE o.customer_token=u.customer_token)
), marked AS (
 SELECT *,TO_JSON_STRING(STRUCT(region,segment,marketing_consent,loyalty_tier,is_inferred)) attributes,
 LAG(TO_JSON_STRING(STRUCT(region,segment,marketing_consent,loyalty_tier,is_inferred)))
 OVER(PARTITION BY customer_token ORDER BY valid_from) previous FROM baseline
), changes AS (SELECT * FROM marked WHERE previous IS NULL OR attributes!=previous)
SELECT customer_token,region,segment,marketing_consent,loyalty_tier,valid_from,
 LEAD(valid_from) OVER(PARTITION BY customer_token ORDER BY valid_from) valid_to,is_inferred,source_run_id FROM changes;
DELETE FROM `{project}.curated.dim_customer` WHERE TRUE;
INSERT INTO `{project}.curated.dim_customer`
SELECT customer_token,region,segment,marketing_consent,loyalty_tier,valid_from,valid_to,valid_to IS NULL,is_inferred,source_run_id
FROM customer_versions;
CREATE TEMP TABLE product_versions AS
WITH first_use AS (SELECT product_id,MIN(updated_at) first_seen FROM `{project}.curated.items` GROUP BY 1),
observed AS (SELECT *,ROW_NUMBER() OVER(PARTITION BY product_id ORDER BY updated_at) n FROM `{project}.curated.product_observations`),
baseline AS (
 SELECT o.product_id,o.product_name,o.category,o.list_price,
 IF(n=1,LEAST(o.updated_at,COALESCE(u.first_seen,o.updated_at)),o.updated_at) valid_from,
 FALSE is_inferred,o.source_run_id FROM observed o LEFT JOIN first_use u USING(product_id)
 UNION ALL SELECT product_id,'UNKNOWN','UNKNOWN',CAST(NULL AS NUMERIC),first_seen,TRUE,'inferred' FROM first_use u
 WHERE NOT EXISTS(SELECT 1 FROM observed o WHERE o.product_id=u.product_id)
), marked AS (
 SELECT *,TO_JSON_STRING(STRUCT(product_name,category,list_price,is_inferred)) attributes,
 LAG(TO_JSON_STRING(STRUCT(product_name,category,list_price,is_inferred))) OVER(PARTITION BY product_id ORDER BY valid_from) previous
 FROM baseline
), changes AS (SELECT * FROM marked WHERE previous IS NULL OR attributes!=previous)
SELECT product_id,product_name,category,list_price,valid_from,
 LEAD(valid_from) OVER(PARTITION BY product_id ORDER BY valid_from) valid_to,is_inferred,source_run_id FROM changes;
DELETE FROM `{project}.curated.dim_product` WHERE TRUE;
INSERT INTO `{project}.curated.dim_product`
SELECT product_id,product_name,category,list_price,valid_from,valid_to,valid_to IS NULL,is_inferred,source_run_id FROM product_versions;

MERGE `{project}.ops.partition_status` t USING (
 SELECT 'daily_finance' dataset,o.order_date partition_date,
 IF(COUNTIF(o.reconciliation_status!='matched' OR c.is_inferred OR o.order_total_usd IS NULL)>0
 OR (SELECT COUNT(DISTINCT source) FROM `{project}.ops.source_readiness` r
     WHERE r.source_date=o.order_date AND source IN ('items','customers','fx'))<3
 OR EXISTS(SELECT 1 FROM `{project}.curated.items` i LEFT JOIN `{project}.curated.orders` x USING(order_id)
     WHERE i.order_date=o.order_date AND (x.order_id IS NULL OR i.product_inferred)), 'PROVISIONAL','FINAL') status,
 CURRENT_TIMESTAMP() last_refresh,COUNT(*) row_count,
 COUNTIF(o.reconciliation_status!='matched' OR o.order_total_usd IS NULL)=0 dq_passed,'{run_id}' run_id,MAX(o.updated_at) source_watermark
 FROM `{project}.curated.orders` o LEFT JOIN `{project}.curated.dim_customer` c
 ON o.customer_token=c.customer_token AND o.created_at>=c.valid_from AND (o.created_at<c.valid_to OR c.valid_to IS NULL)
 GROUP BY o.order_date
) s ON t.dataset=s.dataset AND t.partition_date=s.partition_date
WHEN MATCHED THEN UPDATE SET status=s.status,last_refresh=s.last_refresh,row_count=s.row_count,
 dq_passed=s.dq_passed,run_id=s.run_id,source_watermark=s.source_watermark
WHEN NOT MATCHED THEN INSERT ROW;
MERGE `{project}.ops.partition_status` t USING (
 SELECT 'operational_orders' dataset,order_date partition_date,'PROVISIONAL' status,CURRENT_TIMESTAMP() last_refresh,
 COUNT(*) row_count,TRUE dq_passed,'{run_id}' run_id,MAX(updated_at) source_watermark
 FROM `{project}.curated.orders` GROUP BY order_date
) s ON t.dataset=s.dataset AND t.partition_date=s.partition_date
WHEN MATCHED THEN UPDATE SET status=s.status,last_refresh=s.last_refresh,row_count=s.row_count,dq_passed=s.dq_passed,run_id=s.run_id,source_watermark=s.source_watermark
WHEN NOT MATCHED THEN INSERT ROW;
COMMIT TRANSACTION;
