SELECT order_date, region_at_order AS region, order_status, COUNT(*) AS order_count,
  IF(COUNTIF(revenue_usd IS NULL) > 0, NULL, SUM(revenue_usd)) AS revenue_usd,
  ARRAY_AGG(DISTINCT run_id) AS source_runs
FROM `${project}.curated.fact_orders`
WHERE order_status IS NOT NULL
GROUP BY order_date, region, order_status
