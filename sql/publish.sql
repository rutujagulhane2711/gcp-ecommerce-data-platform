-- The publisher renders table references and ordered column lists from the versioned catalogue.
-- Persist every warehouse check before deciding whether consumer data may advance.
INSERT INTO `{project}.ops.dq_results`
  (run_id, checked_at, check_name, severity, result, observed)
WITH findings AS (
  SELECT 'fact_order_key' AS check_name, 'ERROR' AS severity,
    COUNT(*) - COUNT(DISTINCT order_id) AS observed
  FROM {fact_orders}
  UNION ALL
  SELECT 'fact_line_key', 'ERROR', COUNT(*) - COUNT(DISTINCT TO_JSON_STRING(STRUCT(order_id, item_id)))
    FROM {fact_items}
  UNION ALL
  SELECT 'required_and_ranges', 'ERROR', COUNTIF(order_date IS NULL OR order_id IS NULL
    OR order_total < 0 OR item_total < 0 OR revenue_usd < 0
    OR (order_status IS NOT NULL AND (customer_token IS NULL OR created_at IS NULL
      OR currency NOT IN ('USD','EUR','GBP','INR') OR order_total IS NULL))
    OR reconciliation NOT IN ('matched','mismatch','items_pending','order_pending'))
    FROM {fact_orders}
  UNION ALL
  SELECT 'referential_integrity', 'ERROR', COUNTIF(f.order_id IS NULL)
    FROM {fact_items} l LEFT JOIN {fact_orders} f USING(order_id, order_date)
  UNION ALL
  SELECT 'reconciliation', 'WARN', COUNTIF(reconciliation != 'matched') FROM {fact_orders}
  UNION ALL
  SELECT 'missing_fx', 'WARN', COUNTIF(order_status IS NOT NULL AND revenue_usd IS NULL) FROM {fact_orders}
  UNION ALL
  SELECT 'freshness', 'WARN', CAST(@source_lag_minutes > 60 AS INT64)
  UNION ALL
  SELECT 'volume_anomaly', 'ERROR', CAST(@volume_bad AS INT64)
)
SELECT @run_id, CURRENT_TIMESTAMP(), check_name, severity, IF(observed > 0, 'FAIL', 'PASS'), observed
FROM findings;

ASSERT (SELECT COUNT(*) = 0 FROM `{project}.ops.dq_results`
        WHERE run_id = @run_id AND severity = 'ERROR' AND result = 'FAIL')
  AS 'Warehouse publication quality checks failed';

BEGIN TRANSACTION;

-- Each item file is a full replacement for its business date and selected revision.
DELETE FROM `{project}.curated.items` WHERE order_date IN UNNEST(@item_dates);
{base_merges}
{fact_merges}

MERGE `{project}.ops.ingest_commits` t
USING (SELECT key AS input_key, @run_id AS run_id, CURRENT_TIMESTAMP() AS committed_at
       FROM UNNEST(@input_keys) key) s
ON t.input_key = s.input_key
WHEN NOT MATCHED THEN INSERT ROW;

MERGE `{project}.ops.partition_status` t
USING (
  WITH ready AS (
    SELECT PARSE_JSON(entry) AS j FROM UNNEST(@readiness) entry
  ), stats AS (
    SELECT order_date, COUNTIF(order_status IS NOT NULL) AS orders,
      COUNTIF(order_status IS NOT NULL AND revenue_usd IS NULL) AS missing_fx,
      COUNTIF(reconciliation != 'matched') AS reconciliation_errors
    FROM {fact_orders} GROUP BY order_date
  ), daily AS (
    SELECT CAST(JSON_VALUE(j, '$.date') AS DATE) AS business_date,
      JSON_VALUE(j, '$.watermark') AS watermark,
      COALESCE(orders, 0) AS orders,
      COALESCE(missing_fx, 0) AS missing_fx,
      COALESCE(reconciliation_errors, 0) AS reconciliation_errors,
      JSON_VALUE(j, '$.signature') AS signature,
      COALESCE(JSON_VALUE(j, '$.files_ready') = 'true', FALSE) AS files_ready
    FROM ready LEFT JOIN stats ON CAST(JSON_VALUE(j, '$.date') AS DATE) = stats.order_date
  )
  SELECT dataset, business_date,
    IF(files_ready AND missing_fx = 0 AND reconciliation_errors = 0
       AND @published_at >= TIMESTAMP(DATE_ADD(business_date, INTERVAL 1 DAY)) + INTERVAL 6 HOUR,
       'FINAL', 'PROVISIONAL') AS status,
    @published_at AS last_refresh, orders AS row_count,
    IF(missing_fx + reconciliation_errors = 0, 'PASS', 'WARN') AS dq_result,
    @run_id AS run_id, SAFE_CAST(watermark AS TIMESTAMP) AS source_end, signature
  FROM daily CROSS JOIN UNNEST(['daily_sales', 'operations']) AS dataset
) s
ON t.dataset = s.dataset AND t.business_date = s.business_date
WHEN MATCHED THEN UPDATE SET status=s.status,last_refresh=s.last_refresh,row_count=s.row_count,
  dq_result=s.dq_result,run_id=s.run_id,source_end=s.source_end,signature=s.signature
WHEN NOT MATCHED THEN INSERT ROW;

MERGE `{project}.curated.model_clock` t
USING (SELECT 'mart' AS clock_id, @run_date AS as_of_date, @run_id AS run_id) s
ON t.clock_id = s.clock_id
WHEN MATCHED AND s.as_of_date >= t.as_of_date THEN UPDATE SET as_of_date=s.as_of_date, run_id=s.run_id
WHEN NOT MATCHED THEN INSERT ROW;

MERGE `{project}.ops.pipeline_runs` t
USING (SELECT @run_id AS run_id, @published_at AS published_at, @input_keys AS input_keys,
              @affected_dates AS affected_dates, @rows AS `rows`, @quarantined AS quarantined) s
ON t.run_id = s.run_id
WHEN NOT MATCHED THEN INSERT ROW;

COMMIT TRANSACTION;
