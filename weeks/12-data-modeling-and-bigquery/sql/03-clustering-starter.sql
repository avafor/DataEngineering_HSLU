-- Complete both TODO columns and replace YOUR_PROJECT_ID.
CREATE OR REPLACE TABLE `YOUR_PROJECT_ID.taxi_analytics.w12_fact_trips_clustered`
PARTITION BY TODO_DATE_COLUMN
CLUSTER BY TODO_CLUSTER_COLUMN
AS SELECT * FROM `YOUR_PROJECT_ID.taxi_analytics.w12_fact_trips`;
