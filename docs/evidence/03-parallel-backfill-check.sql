WITH days AS (
  SELECT order_date
  FROM UNNEST(GENERATE_DATE_ARRAY(@start_day, DATE_SUB(@end_day, INTERVAL 1 DAY))) AS order_date
), orders_by_day AS (
  SELECT order_date, COUNT(*) AS order_rows, COUNT(DISTINCT order_id) AS distinct_orders
  FROM `curated.orders`
  WHERE order_date >= @start_day AND order_date < @end_day
  GROUP BY order_date
), sales_by_day AS (
  SELECT order_date, COUNT(*) AS daily_sales_rows
  FROM `marts.daily_sales`
  WHERE order_date >= @start_day AND order_date < @end_day
  GROUP BY order_date
)
SELECT
  days.order_date,
  COALESCE(orders.order_rows, 0) AS order_rows,
  COALESCE(orders.distinct_orders, 0) AS distinct_orders,
  COALESCE(sales.daily_sales_rows, 0) AS daily_sales_rows,
  p.status,
  p.run_id
FROM days
LEFT JOIN orders_by_day AS orders USING (order_date)
LEFT JOIN sales_by_day AS sales USING (order_date)
LEFT JOIN `ops.partition_status` AS p
  ON p.dataset = 'daily_sales'
  AND p.business_date = days.order_date
  AND p.business_date >= @start_day
  AND p.business_date < @end_day
ORDER BY days.order_date;
