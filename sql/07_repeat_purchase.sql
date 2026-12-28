WITH clock AS (
  SELECT as_of_date FROM `${project}.curated.model_clock` WHERE clock_id = 'mart'
), rolling_customer AS (
  SELECT anchor_date, customer_token, COUNT(*) AS orders, ARRAY_AGG(DISTINCT run_id) AS customer_runs
  FROM `${project}.curated.fact_orders` CROSS JOIN clock,
    UNNEST(GENERATE_DATE_ARRAY(order_date, LEAST(DATE_ADD(order_date, INTERVAL 29 DAY), as_of_date))) AS anchor_date
  WHERE order_status = 'completed'
  GROUP BY anchor_date, customer_token
), segmented AS (
  SELECT r.*, COALESCE(d.segment, 'UNKNOWN') AS segment, d.source_run_id AS customer_source_run
  FROM rolling_customer r
  LEFT JOIN `${project}.curated.dim_customer` d
    ON r.customer_token = d.customer_token
    AND TIMESTAMP(DATE_ADD(r.anchor_date, INTERVAL 1 DAY)) - INTERVAL 1 MICROSECOND >= d.valid_from
    AND (d.valid_to IS NULL
      OR TIMESTAMP(DATE_ADD(r.anchor_date, INTERVAL 1 DAY)) - INTERVAL 1 MICROSECOND < d.valid_to)
), rates AS (
  SELECT anchor_date, segment, COUNT(*) AS purchasers, COUNTIF(orders >= 2) AS repeat_purchasers,
    SAFE_DIVIDE(COUNTIF(orders >= 2), COUNT(*)) AS repeat_rate,
    ARRAY_CONCAT_AGG(customer_runs) AS contributing_runs,
    ARRAY_AGG(DISTINCT customer_source_run IGNORE NULLS) AS customer_source_runs
  FROM segmented GROUP BY anchor_date, segment
)
SELECT * EXCEPT(contributing_runs),
  ARRAY(SELECT DISTINCT source_run FROM UNNEST(contributing_runs) AS source_run) AS source_runs
FROM rates
