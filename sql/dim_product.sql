WITH marked AS (
  SELECT *,
    LAG(TO_JSON_STRING(STRUCT(product_name, category, list_price)))
      OVER (PARTITION BY product_id ORDER BY effective_at) AS previous,
    TO_JSON_STRING(STRUCT(product_name, category, list_price)) AS attrs
  FROM `${project}.curated.products`
), changes AS (
  SELECT * EXCEPT(previous, attrs) FROM marked WHERE previous IS DISTINCT FROM attrs
), first_seen AS (
  SELECT product_id, MIN(TIMESTAMP(order_date)) AS first_seen_at, ARRAY_AGG(source_run_id ORDER BY order_date, source_run_id LIMIT 1)[OFFSET(0)] AS inferred_source_run
  FROM `${project}.curated.items` GROUP BY product_id
), periods AS (
  SELECT c.product_id, c.product_name, c.category, c.list_price,
    IF(ROW_NUMBER() OVER (PARTITION BY c.product_id ORDER BY c.effective_at) = 1,
       LEAST(c.effective_at, COALESCE(f.first_seen_at, c.effective_at)), c.effective_at) AS valid_from,
    LEAD(c.effective_at) OVER (PARTITION BY c.product_id ORDER BY c.effective_at) AS valid_to,
    FALSE AS is_inferred, c.source_run_id
  FROM changes c LEFT JOIN first_seen f USING(product_id)
)
SELECT * FROM periods
UNION ALL
SELECT f.product_id, 'Unknown product', 'UNKNOWN', CAST(NULL AS NUMERIC), first_seen_at,
  CAST(NULL AS TIMESTAMP), TRUE, inferred_source_run
FROM first_seen f
LEFT JOIN (SELECT DISTINCT product_id FROM changes) k USING(product_id)
WHERE k.product_id IS NULL
