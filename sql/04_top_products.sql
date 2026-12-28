WITH totals AS (
  SELECT DATE_TRUNC(order_date, MONTH) AS order_month, product_id, SUM(line_usd) AS revenue_usd,
    ARRAY_AGG(DISTINCT run_id) AS source_runs
  FROM `${project}.curated.fact_items`
  WHERE order_status = 'completed'
  GROUP BY order_month, product_id
  HAVING COUNTIF(line_usd IS NULL) = 0
), ranked AS (
  SELECT *, DENSE_RANK() OVER (PARTITION BY order_month ORDER BY revenue_usd DESC) AS revenue_rank
  FROM totals
)
SELECT * FROM ranked WHERE revenue_rank <= 10
