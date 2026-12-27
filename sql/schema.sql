CREATE TABLE IF NOT EXISTS `{project}.curated.orders` (
  order_id STRING NOT NULL, customer_token STRING, order_status STRING,
  order_total NUMERIC, currency STRING, created_at TIMESTAMP, updated_at TIMESTAMP,
  source_run_id STRING, record_hash STRING, order_date DATE, order_total_usd NUMERIC,
  item_total NUMERIC, reconciliation_status STRING, inside_grace BOOL,
  customer_region STRING,customer_segment STRING,customer_inferred BOOL
) PARTITION BY order_date CLUSTER BY customer_token,order_status;
CREATE TABLE IF NOT EXISTS `{project}.curated.items` (
  order_id STRING NOT NULL,item_id STRING NOT NULL,product_id STRING,quantity INT64,
  unit_price NUMERIC,updated_at TIMESTAMP,source_run_id STRING,record_hash STRING,
  line_total NUMERIC,order_date DATE,currency STRING,customer_token STRING,line_total_usd NUMERIC,
  product_name STRING,category STRING,product_inferred BOOL
) PARTITION BY order_date CLUSTER BY order_id,product_id;
CREATE TABLE IF NOT EXISTS `{project}.curated.customer_observations` (
  customer_token STRING,region STRING,segment STRING,marketing_consent STRING,loyalty_tier STRING,
  updated_at TIMESTAMP,source_run_id STRING,record_hash STRING
) PARTITION BY DATE(updated_at) CLUSTER BY customer_token;
CREATE TABLE IF NOT EXISTS `{project}.curated.product_observations` (
  product_id STRING,product_name STRING,category STRING,list_price NUMERIC,
  updated_at TIMESTAMP,source_run_id STRING,record_hash STRING
) PARTITION BY DATE(updated_at) CLUSTER BY product_id;
CREATE TABLE IF NOT EXISTS `{project}.curated.dim_customer` (
  customer_token STRING,region STRING,segment STRING,marketing_consent STRING,loyalty_tier STRING,
  valid_from TIMESTAMP,valid_to TIMESTAMP,is_current BOOL,is_inferred BOOL,source_run_id STRING
) PARTITION BY DATE(valid_from) CLUSTER BY customer_token;
CREATE TABLE IF NOT EXISTS `{project}.curated.dim_product` (
  product_id STRING,product_name STRING,category STRING,list_price NUMERIC,
  valid_from TIMESTAMP,valid_to TIMESTAMP,is_current BOOL,is_inferred BOOL,source_run_id STRING
) PARTITION BY DATE(valid_from) CLUSTER BY product_id;
CREATE TABLE IF NOT EXISTS `{project}.vault.customer_contacts` (
  customer_token STRING NOT NULL,name STRING,email STRING,phone STRING,address STRING,updated_at TIMESTAMP
) CLUSTER BY customer_token;
CREATE TABLE IF NOT EXISTS `{project}.ops.runs` (
  run_id STRING,run_date DATE,state STRING,started_at TIMESTAMP,completed_at TIMESTAMP,error STRING,
  rows_processed INT64,quarantined_rows INT64
) PARTITION BY run_date CLUSTER BY state;
CREATE TABLE IF NOT EXISTS `{project}.ops.partition_status` (
  dataset STRING,partition_date DATE,status STRING,last_refresh TIMESTAMP,row_count INT64,
  dq_passed BOOL,run_id STRING,source_watermark TIMESTAMP
) PARTITION BY partition_date CLUSTER BY dataset;
CREATE TABLE IF NOT EXISTS `{project}.ops.dq_results` (
  run_id STRING,check_name STRING,passed BOOL,violations INT64,checked_at TIMESTAMP
) PARTITION BY DATE(checked_at) CLUSTER BY run_id;
CREATE TABLE IF NOT EXISTS `{project}.ops.source_readiness` (
  source STRING,source_date DATE,revision STRING,ingested_at TIMESTAMP
) PARTITION BY source_date CLUSTER BY source;
CREATE TABLE IF NOT EXISTS `{project}.ops.lookup_audit` (
  event_id STRING,who STRING,customer_token STRING,looked_up_at TIMESTAMP,outcome STRING
) PARTITION BY DATE(looked_up_at) CLUSTER BY who;
CREATE TABLE IF NOT EXISTS `{project}.ops.deletion_evidence` (
  request_id STRING,customer_token STRING,requested_at TIMESTAMP,completed_at TIMESTAMP,evidence_json STRING
) PARTITION BY DATE(requested_at) CLUSTER BY customer_token;
CREATE TABLE IF NOT EXISTS `{project}.ops.tombstones` (
  customer_token STRING,deleted_at TIMESTAMP,request_id STRING
) CLUSTER BY customer_token;
