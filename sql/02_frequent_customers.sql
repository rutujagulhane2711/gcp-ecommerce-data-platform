WITH reference AS (
  SELECT as_of_date FROM `${project}.curated.model_clock` WHERE clock_id = 'mart'
)
SELECT customer_token, as_of_date, COUNT(*) AS orders, ARRAY_AGG(DISTINCT run_id) AS source_runs
FROM `${project}.curated.fact_orders` CROSS JOIN reference
WHERE order_status IS NOT NULL
  AND order_date BETWEEN DATE_SUB(as_of_date, INTERVAL 29 DAY) AND as_of_date
GROUP BY customer_token, as_of_date
HAVING COUNT(*) > 5
