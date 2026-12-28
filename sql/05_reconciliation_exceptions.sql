SELECT order_date, order_id, customer_token, order_total, item_total, currency, reconciliation, run_id
FROM `${project}.curated.fact_orders`
WHERE reconciliation IN ('mismatch', 'items_pending', 'order_pending')
  AND CURRENT_TIMESTAMP() >= TIMESTAMP(DATE_ADD(order_date, INTERVAL 1 DAY)) + INTERVAL 8 HOUR
