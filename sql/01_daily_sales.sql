SELECT f.order_date, f.region_at_order AS region, COUNT(*) AS completed_orders,
  IF(COUNTIF(f.revenue_usd IS NULL) > 0, NULL, SUM(f.revenue_usd)) AS revenue_usd,
  COALESCE(s.status, 'PROVISIONAL') AS status, ARRAY_AGG(DISTINCT f.run_id) AS source_runs
FROM `${project}.curated.fact_orders` f
LEFT JOIN `${project}.ops.partition_status` s
  ON s.dataset = 'daily_sales' AND s.business_date = f.order_date
WHERE f.order_status = 'completed'
GROUP BY order_date, region, status
