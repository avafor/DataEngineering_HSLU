-- Complete every TODO and replace YOUR_PROJECT_ID before running.
-- Only the derived w12_fact_trips table is replaced.
CREATE OR REPLACE TABLE `YOUR_PROJECT_ID.taxi_analytics.w12_fact_trips` AS
SELECT
  row_hash,
  source_month,
  TODO_PICKUP_FIELD AS pickup_time,
  TODO_DROPOFF_FIELD AS dropoff_time,
  DATE(TODO_PICKUP_FIELD) AS pickup_date,
  TODO_PICKUP_ZONE_FIELD AS pickup_zone_id,
  TODO_DROPOFF_ZONE_FIELD AS dropoff_zone_id,
  TODO_DISTANCE_FIELD AS trip_distance_miles,
  TODO_FARE_FIELD AS fare_amount_usd
FROM `YOUR_PROJECT_ID.taxi_analytics.yellow_trips`
WHERE source_month IN (DATE '2024-01-01', DATE '2024-02-01');
