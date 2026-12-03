# Week 12 — Part 2: Partition by pickup date

[Previous: modeling](part-1-data-modeling.md) · [Next: clustering](part-3-clustering.md)

## Goal

In Part 1, you created `w12_fact_trips`, with one row per retained source trip record. In this activity, you will investigate **how BigQuery can read less data when a query only needs a particular date**.

You will create a second table, `w12_fact_trips_partitioned`, containing the same rows and columns but **partitioned by `pickup_date`**. Then you will run the same query against both tables: how many trips started on 15 January 2024, and what was their fare subtotal?

| What you compare | What you should check |
|---|---|
| Query results | Both tables give the same trip count and equivalent fare subtotal. Partitioning must not change the meaning of the data. |
| Data scanned | Compare bytes processed to see whether the date filter lets BigQuery skip unrelated partitions. |

By the end, you should be able to explain what a partition is, why the query's filter matters, and when date partitioning would be useful for your own project. You are changing **how the table is organized for access**, not its grain or business rules. The original fact table remains available for comparison.

## 1. Predict what the query needs

We have one fact table holding several source months. We now want the fare subtotal for **15 January 2024**. Should reading unrelated pickup dates be necessary?

A date-partitioned table groups records by a date column. A suitable filter lets BigQuery skip unrelated partitions. This is still **one table**, not a separate named table per day. [Partitioning documentation](https://docs.cloud.google.com/bigquery/docs/partitioned-tables).

We will partition by **pickup date**, because this query asks when trips started. Partitioning by `source_month` would instead organize data by the file it came from. These are different choices.

## 2. Create the comparison table

Open [02-partitioning-starter.sql](sql/02-partitioning-starter.sql). Fill in the partition column, replace the project ID and run the creation statement. It makes `w12_fact_trips_partitioned` from the unchanged `w12_fact_trips` snapshot.

Check the new table's Details for partitioning on `pickup_date`. Compare total row counts: partitioning must not remove records. Null dates and out-of-range dates have special partition handling; partitioning is not a data-quality filter.

## 3. Run the same question twice

Run this query once against `w12_fact_trips`, then change **only the table name** to `w12_fact_trips_partitioned` and run it again:

```sql
SELECT COUNT(*) AS trip_count, SUM(fare_amount_usd) AS fare_subtotal_usd
FROM `YOUR_PROJECT_ID.taxi_analytics.w12_fact_trips`
WHERE pickup_date = DATE '2024-01-15';
```

For the comparison, disable **Use cached results** in the query settings.

**Why disable caching?** BigQuery can reuse the saved result of a previous identical query instead of reading the table again. This is called a **cached result**. A query served from this cache can report **0 bytes processed** and finish very quickly. That would demonstrate the benefit of caching, not partitioning.

Our goal is to compare how much data BigQuery reads from the ordinary table and the partitioned table. Disabling **Use cached results** makes BigQuery execute the query again instead of reusing its saved result, allowing us to compare the scanning work. Both tables should still produce the same answer.

Check the estimate before running, then inspect each job's execution details. [Cached results](https://docs.cloud.google.com/bigquery/docs/cached-results).


