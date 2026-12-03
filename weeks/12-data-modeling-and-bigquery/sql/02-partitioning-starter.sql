-- Replace the project ID and the TODO column.
CREATE OR REPLACE TABLE `YOUR_PROJECT_ID.taxi_analytics.w12_fact_trips_partitioned`
PARTITION BY TODO_DATE_COLUMN
AS SELECT * FROM `YOUR_PROJECT_ID.taxi_analytics.w12_fact_trips`;
