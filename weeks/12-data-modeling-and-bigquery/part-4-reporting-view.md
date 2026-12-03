# Week 12 — Part 4: Build a reporting view

[Previous: clustering](part-3-clustering.md) · [Overview](README.md)

## 1. Define the report before implementing it

Create a report with **one row per pickup date and pickup zone ID**. Show the zone name, borough, included trip count and fare subtotal in USD.

For this exercise, include records only when pickup and drop-off are present, drop-off is later than pickup, and fare is present and nonnegative. Retain trips whose zone ID has no match, labelling the zone/borough as `Unknown`. Keep their original zone ID so different unmatched IDs remain separate groups.

The metric is **fare subtotal**, not total revenue: it uses `fare_amount_usd`, excludes negative fares and does not add other charges or tips. We are defining a classroom metric, not asserting that excluded records have no business meaning. Raw records remain available.

## 2. Complete the view

Open [04-reporting-view-starter.sql](sql/04-reporting-view-starter.sql) and replace the project ID. Complete the TODOs for the join, measures and grouping. Save and run the completed `CREATE OR REPLACE VIEW` statement.

Use a **LEFT JOIN** from the fact table to the dimension and confirm Part 1's dimension-key check still returns no rows. A view saves the query; it does not store a refreshed report table or run on a schedule. Query it to see the result:

```sql
SELECT *
FROM `YOUR_PROJECT_ID.taxi_analytics.w12_daily_zone_report`
WHERE pickup_date = DATE '2024-01-15'
ORDER BY trip_count DESC;
```

Explain the difference between the grain of this view and the grain of the fact table.

## 3. Check that the join and aggregation did not lose or multiply records

Run these statements individually. Their counts must agree:

```sql
SELECT COUNT(*) AS included_records
FROM `YOUR_PROJECT_ID.taxi_analytics.w12_fact_trips_clustered`
WHERE pickup_time IS NOT NULL
  AND dropoff_time IS NOT NULL
  AND dropoff_time > pickup_time
  AND fare_amount_usd IS NOT NULL
  AND fare_amount_usd >= 0;

SELECT COALESCE(SUM(trip_count), 0) AS reported_records
FROM `YOUR_PROJECT_ID.taxi_analytics.w12_daily_zone_report`;
```

If the report count is higher, inspect duplicate dimension keys. If it is lower, inspect the join type and filtering rules. Matching totals are useful evidence but do not prove every calculation is correct; inspect a few groups too.

**Discuss:** Why could an INNER JOIN hide missing zone information? Should the metric include refunds? What would have to change if the business wanted total collected charges instead of fare subtotal?

## 4. Other BigQuery options: short comparison

| Option | Where the data/result lives | Connection to our example |
|---|---|---|
| Native table | Data stored in BigQuery | The fact and dimension tables we created |
| External table | Data remains in an external source, such as Cloud Storage | Query a Parquet object without first loading its rows into a native table |
| Logical view | Stores a query definition | Our daily zone report |
| Materialized view | Stores precomputed results subject to supported SQL and refresh behaviour | Potential optimization for a suitable repeated aggregate |

We do not build external tables or materialized views in this session. A materialized view is not simply a name change for any SQL view; its supported definitions and maintenance behaviour must be checked. [BigQuery table types](https://docs.cloud.google.com/bigquery/docs/tables-intro) · [View comparison](https://docs.cloud.google.com/bigquery/docs/logical-materialized-view-overview).

## 5. Keep your evidence and clean up

Save your completed SQL, model sketch and comparison results. When the instructor confirms you no longer need the exercise objects, delete only these objects from the BigQuery Console:

1. View `w12_daily_zone_report`.
2. Tables `w12_fact_trips_clustered`, `w12_fact_trips_partitioned`, `w12_fact_trips`, and `w12_dim_zones`.

Keep the Week 11 source data if you still need it. If you are finishing all cloud exercises, follow [Week 11 cleanup](../11-cloud-platform-and-terraform/part-6-kestra-to-bigquery.md#8-finish-and-clean-up) before destroying the Terraform-managed dataset and bucket. Do not delete the dataset while other course/project tables are still needed.
