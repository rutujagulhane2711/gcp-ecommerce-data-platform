WITH totals AS (
  SELECT DATE_TRUNC(f.order_date, MONTH) AS order_month, f.region_at_order,
    COALESCE(d.region, 'UNKNOWN') AS region_current, f.revenue_usd, f.run_id,
    d.source_run_id AS customer_source_run
  FROM `${project}.curated.fact_orders` f
  LEFT JOIN `${project}.curated.dim_customer` d
    ON f.customer_token = d.customer_token AND d.valid_to IS NULL
  WHERE f.order_status = 'completed'
), aligned AS (
  SELECT order_month, element.region, element.basis, revenue_usd, run_id, customer_source_run
  FROM totals, UNNEST([STRUCT(region_at_order AS region, 'historical' AS basis),
                      STRUCT(region_current AS region, 'current' AS basis)]) AS element
)
SELECT order_month, region,
  IF(COUNTIF(basis = 'historical' AND revenue_usd IS NULL) > 0, NULL,
     SUM(IF(basis = 'historical', revenue_usd, 0))) AS historical_revenue_usd,
  IF(COUNTIF(basis = 'current' AND revenue_usd IS NULL) > 0, NULL,
     SUM(IF(basis = 'current', revenue_usd, 0))) AS current_revenue_usd,
  ARRAY_AGG(DISTINCT run_id) AS source_runs,
  ARRAY_AGG(DISTINCT customer_source_run IGNORE NULLS) AS current_customer_source_runs
FROM aligned GROUP BY order_month, region
