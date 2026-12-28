WITH marked AS (
  SELECT *,
    LAG(TO_JSON_STRING(STRUCT(region, segment, marketing_consent, loyalty_tier)))
      OVER (PARTITION BY customer_token ORDER BY effective_at) AS previous,
    TO_JSON_STRING(STRUCT(region, segment, marketing_consent, loyalty_tier)) AS attrs
  FROM `${project}.curated.customers`
), changes AS (
  SELECT * EXCEPT(previous, attrs) FROM marked WHERE previous IS DISTINCT FROM attrs
), first_seen AS (
  SELECT customer_token, MIN(created_at) AS first_seen_at, ARRAY_AGG(source_run_id ORDER BY created_at, source_run_id LIMIT 1)[OFFSET(0)] AS inferred_source_run
  FROM `${project}.curated.orders` GROUP BY customer_token
), periods AS (
  SELECT c.customer_token, c.region, c.segment, c.marketing_consent, c.loyalty_tier,
    IF(ROW_NUMBER() OVER (PARTITION BY c.customer_token ORDER BY c.effective_at) = 1,
       LEAST(c.effective_at, COALESCE(f.first_seen_at, c.effective_at)), c.effective_at) AS valid_from,
    LEAD(c.effective_at) OVER (PARTITION BY c.customer_token ORDER BY c.effective_at) AS valid_to,
    FALSE AS is_inferred, c.source_run_id
  FROM changes c LEFT JOIN first_seen f USING(customer_token)
)
SELECT * FROM periods
UNION ALL
SELECT f.customer_token, 'UNKNOWN', 'UNKNOWN', 'N', CAST(NULL AS STRING), first_seen_at,
  CAST(NULL AS TIMESTAMP), TRUE, inferred_source_run
FROM first_seen f
LEFT JOIN (SELECT DISTINCT customer_token FROM changes) k USING(customer_token)
WHERE k.customer_token IS NULL
