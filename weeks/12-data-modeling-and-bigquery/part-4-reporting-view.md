# Week 12 — Part 4: Build a reporting view

[Previous: clustering](part-3-clustering.md) · [Overview](README.md)

## Goal

Parts 2 and 3 investigated how storage organization affects query efficiency. **Part 4 turns individual trip records into a useful daily report and checks that the report means what we intend.**

The business question is: **For each day and pickup zone, how many included trips occurred, and what was their fare subtotal?** To answer it, you will combine the two parts of your analytical model:

| Input | What it contributes |
|---|---|
| `w12_fact_trips_clustered` — **fact table** | One row per retained source trip record, with measurements such as fare and distance, times, and zone IDs |
| `w12_dim_zones` — **dimension table** | One row per taxi zone, with descriptive information such as the zone name and borough |

The fact table's `pickup_zone_id` links to the dimension table's `LocationID`. This join adds a zone name and borough to each matching trip. The resulting `w12_daily_zone_report` is an aggregated reporting view built from these two tables.

Use the original exercise fact table, **not the larger benchmark tables** from Part 3. Those contain artificial duplicates intended only for performance experiments.

You will create a logical view named **`w12_daily_zone_report`**. Its grain differs from the fact table's grain:

```text
Fact table: one row per retained source trip record
    → Join zone descriptions
    → Apply the report's inclusion rules
    → Group by pickup date and pickup zone
Report: one row per pickup date and pickup zone ID
```

For example, suppose three included trips started in zone 161 on 15 January, with fares of $10, $15 and $20. The report combines them into **one row**, with `trip_count = 3` and `fare_subtotal_usd = 45`. This is an illustrative example, not an expected result from your dataset.

By the end, you should be able to:

- **Join facts to dimensions** to add useful descriptions without losing or multiplying trip records.
- **Define inclusion rules** and explain how they affect the meaning of the reported figures.
- **Aggregate at a new grain**, turning trip records into daily zone summaries.
- **Validate the output** by comparing the report's summed trip counts with the number of included fact records.

You will complete a SQL starter, query the resulting view, and run verification queries. The view stores the report's query definition; it leaves the input tables unchanged.

## 1. Define the report before implementing it

Create a report with **one row per pickup date and pickup zone ID**. Show the zone name, borough, included trip count and fare subtotal in USD.

For this exercise, include records only when pickup and drop-off are present, drop-off is later than pickup, and fare is present and nonnegative. Retain trips whose zone ID has no match, labelling the zone/borough as `Unknown`. Keep their original zone ID so different unmatched IDs remain separate groups.

The metric is **fare subtotal**, not total revenue: it uses `fare_amount_usd`, excludes negative fares and does not add other charges or tips. We are defining a classroom metric, not asserting that excluded records have no business meaning. Raw records remain available.

## 2. Check the dimension, create the view, then query it

There are three separate steps below. **Only step B completes the SQL starter file.** Steps A and C are queries you run separately in the BigQuery editor. Replace `YOUR_PROJECT_ID` in every query with your project ID; adjust `taxi_analytics` if your dataset has a different name.

### A. Check the zone dimension before joining

Run this query by itself. Do not put it inside the starter's `CREATE VIEW` statement:

```sql
SELECT LocationID, COUNT(*) AS copies
FROM `YOUR_PROJECT_ID.taxi_analytics.w12_dim_zones`
GROUP BY LocationID
HAVING LocationID IS NULL OR COUNT(*) > 1;
```

**No rows means the check passed:** this query returns only missing or repeated zone IDs. If it returns rows, investigate and correct the dimension before continuing. For example, if zone 161 appears twice, each trip matching that zone would appear twice after the join, inflating counts and fare totals.

### B. Complete the starter and create the view

Open [04-reporting-view-starter.sql](sql/04-reporting-view-starter.sql), copy it into a BigQuery editor tab and replace the project ID. Complete the TODO expressions **inside this SQL statement**:

| Placeholder | What to write or work out |
|---|---|
| `TODO_JOIN_TYPE` | Write `LEFT`, producing `LEFT JOIN`. This retains trips even when their zone has no matching dimension row. |
| `TODO_JOIN_CONDITION` | Write `t.pickup_zone_id = z.LocationID` to connect each trip to its pickup-zone description. |
| `TODO_COUNT_EXPRESSION` | An aggregate that counts the included trip records in each group. |
| `TODO_SUM_EXPRESSION` | An aggregate that adds `t.fare_amount_usd` for each group. |
| `TODO_GROUPING_COLUMNS` | Group by pickup date, pickup zone ID, and the displayed zone name and borough. |

Here, `t` refers to the **fact table**, and `z` refers to the **dimension table**. The supplied `COALESCE` expressions display `Unknown` when a zone name or borough is `NULL`. Keep the supplied `WHERE` conditions: they implement the inclusion rules from section 1.

Save your completed SQL, then select and run the **entire `CREATE OR REPLACE VIEW ...;` statement**. It creates `w12_daily_zone_report`, or replaces its definition if the view already exists.

A **logical view** stores this SQL query definition rather than a separate copy of the report rows. Creating it does not schedule a daily job. To see the report, query the view in step C.

### C. Query the view to see the report

After step B succeeds, run the following as a **separate query**. It is not another TODO in the starter:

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
