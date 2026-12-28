WITH bounds AS (
  SELECT (SELECT MIN(order_date) FROM `${project}.curated.fact_orders`) AS first_day,
         (SELECT as_of_date FROM `${project}.curated.model_clock` WHERE clock_id = 'mart') AS last_day
), calendar AS (
  SELECT day AS order_date FROM bounds,
  UNNEST(GENERATE_DATE_ARRAY(first_day, last_day)) AS day
), daily AS (
  SELECT order_date, IF(COUNTIF(revenue_usd IS NULL) > 0, NULL, SUM(revenue_usd)) AS revenue_usd,
    ARRAY_AGG(DISTINCT run_id) AS source_runs
  FROM `${project}.curated.fact_orders`
  WHERE order_status = 'completed'
  GROUP BY order_date
), with_revenue AS (
  SELECT c.order_date, IF(d.order_date IS NULL, 0, d.revenue_usd) AS revenue_usd,
    IFNULL(d.source_runs, ARRAY<STRING>[]) AS source_runs
  FROM calendar c LEFT JOIN daily d USING(order_date)
), lagged AS (
  SELECT *, LAG(revenue_usd) OVER (ORDER BY order_date) AS previous_revenue_usd,
    LAG(source_runs) OVER (ORDER BY order_date) AS previous_source_runs
  FROM with_revenue
)
SELECT *, SAFE_DIVIDE(revenue_usd - previous_revenue_usd, previous_revenue_usd) AS growth_fraction
FROM lagged
