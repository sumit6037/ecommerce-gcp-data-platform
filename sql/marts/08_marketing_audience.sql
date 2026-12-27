CREATE OR REPLACE VIEW `{project}.marts.marketing_audience` AS
SELECT customer_token,region,segment,loyalty_tier,source_run_id
FROM `{project}.curated.dim_customer` WHERE is_current AND NOT is_inferred AND marketing_consent='Y';
