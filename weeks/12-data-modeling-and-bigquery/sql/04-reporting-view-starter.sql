-- Complete each TODO and replace YOUR_PROJECT_ID.
CREATE OR REPLACE VIEW `YOUR_PROJECT_ID.taxi_analytics.w12_daily_zone_report` AS
SELECT
  t.pickup_date,
  t.pickup_zone_id,
  COALESCE(z.Zone, 'Unknown') AS pickup_zone_name,
  COALESCE(z.Borough, 'Unknown') AS pickup_borough,
  TODO_COUNT_EXPRESSION AS trip_count,
  TODO_SUM_EXPRESSION AS fare_subtotal_usd
FROM `YOUR_PROJECT_ID.taxi_analytics.w12_fact_trips_clustered` AS t
TODO_JOIN_TYPE JOIN `YOUR_PROJECT_ID.taxi_analytics.w12_dim_zones` AS z
  ON TODO_JOIN_CONDITION
WHERE t.pickup_time IS NOT NULL
  AND t.dropoff_time IS NOT NULL
  AND t.dropoff_time > t.pickup_time
  AND t.fare_amount_usd IS NOT NULL
  AND t.fare_amount_usd >= 0
GROUP BY TODO_GROUPING_COLUMNS;
