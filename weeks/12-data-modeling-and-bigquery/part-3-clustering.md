# Week 12 — Part 3: Cluster by pickup zone

[Previous: partitioning](part-2-partitioning.md) · [Next: reporting](part-4-reporting-view.md)

## Introduction: what is clustering?

**Clustering organizes stored rows by the values in selected columns, not alphabetically by the column names.** BigQuery stores data in blocks. When you choose a clustering column, it organizes those blocks so that rows with similar values are stored together.

For example, `CLUSTER BY pickup_zone_id` could produce blocks with these value ranges:

| Storage block | Example pickup-zone IDs |
|---|---|
| A | 1, 1, 2, 2, 3… |
| B | 100, 100, 101, 102… |
| C | 160, 161, 161, 162… |

This is an illustration, not the actual block layout of our table. When a query filters on `pickup_zone_id = 161`, BigQuery can skip blocks whose value ranges cannot contain `161`. Reading fewer blocks can reduce the amount of data scanned. This is called **block pruning**.

### What if we clustered by pickup date instead?

With `CLUSTER BY pickup_date`, BigQuery would organize rows by their date values. **A block can contain several dates, and one date can span several blocks.** You select the column; BigQuery automatically manages the block sizes and boundaries. You do not specify a date range for each block.

For example, blocks might cover January 1–3, January 3–7 and January 8–12. Those are illustrative ranges, not fixed intervals or settings you configure.

| Feature | How the boundaries are determined |
|---|---|
| Daily partitioning by pickup date | You choose daily granularity. Each date has its own partition, which can contain multiple storage blocks. |
| Clustering by pickup date | BigQuery determines the storage-block boundaries. A block does not have to correspond to one date. |

### How we combine them in this exercise

**Partitioning versus clustering:** Partitioning divides a table into groups with boundaries you define through the partitioning configuration—for example, one partition per pickup date. Clustering organizes rows within storage blocks according to selected column values, while BigQuery manages the block boundaries automatically. A suitable query filter can skip entire partitions, irrelevant blocks, or both. Neither feature changes what one row represents, removes duplicates or guarantees sorted query results.

We **partition by `pickup_date`** and **cluster by `pickup_zone_id`**. A query can first narrow the relevant date partitions, then skip irrelevant zone blocks within those partitions.

```text
Table
  → Daily partitions: choose the relevant pickup dates
    → Blocks organized by zone: skip irrelevant pickup-zone ranges
```

Clustering controls storage organization, not the displayed order of query results. Use `ORDER BY pickup_zone_id` if you want results sorted by zone. [BigQuery clustering documentation](https://docs.cloud.google.com/bigquery/docs/clustered-tables).

## 1. Add a second access pattern

In Part 2, you queried trips for one day. Now the analyst asks: **How many trips started in pickup zone 161 during January 2024, and what was their fare subtotal?**

Before writing SQL, identify the two columns used to filter these records. Explain why we keep `pickup_date` as the partitioning column and add clustering on `pickup_zone_id`. Would clustering on `fare_amount_usd` help this query as directly? Why or why not?

## 2. Create a third comparison table

Complete [03-clustering-starter.sql](sql/03-clustering-starter.sql), using pickup date for partitioning and your chosen column for clustering. Execute it and inspect the resulting table's Details. It must contain the same records as the other two fact tables.

## 3. Compare partitioning alone with partitioning plus clustering

Find a pickup zone ID in the dimension table. The query below uses `161`; you can replace it. Run once against `w12_fact_trips_partitioned`, then change only the table name to `w12_fact_trips_clustered`:

```sql
SELECT COUNT(*) AS trip_count, SUM(fare_amount_usd) AS fare_subtotal_usd
FROM `YOUR_PROJECT_ID.taxi_analytics.w12_fact_trips_partitioned`
WHERE pickup_date >= DATE '2024-01-01'
  AND pickup_date < DATE '2024-02-01'
  AND pickup_zone_id = 161;
```

Disable cached results and record the **actual job bytes processed**, alongside the results. Pre-execution estimates may not fully reflect clustering's block pruning. [Querying clustered tables](https://docs.cloud.google.com/bigquery/docs/querying-clustered-tables).

| Table | Trip count | Fare subtotal | Actual bytes processed |
|---|---|---|---|
| Partitioned | | | |
| Partitioned and clustered | | | |

**Do not expect a guaranteed improvement.** Our daily partitions may be small enough that clustering offers little or no reduction. That is a valid result, not a failed exercise. Counts must match, and fare totals should agree within floating-point rounding. Explain the result using data size and the filter pattern rather than claiming that clustering is always faster.

## 4. Transfer the idea to your project

Suggest one partitioning column and, if justified, one clustering column. Write the actual query filter that would benefit. It is acceptable to conclude that your current dataset is too small to justify clustering.

We will use `w12_fact_trips_clustered` for the report because it has the same logical content. The report's correctness does not depend on observing a performance gain here.
