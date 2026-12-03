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

Disable cached results and record the **actual job bytes processed**, alongside the results. After each query finishes, open **Query results → Job information** and copy **Bytes processed**, including the unit. Also record the duration. Use the completed job's value, not Bytes billed or the estimate shown before execution. If it says `0 B (results cached)`, disable cached results and run again. Pre-execution estimates may not fully reflect clustering's block pruning. [Querying clustered tables](https://docs.cloud.google.com/bigquery/docs/querying-clustered-tables).

**Do not expect a guaranteed improvement.** Our daily partitions may be small enough that clustering offers little or no reduction. That is a valid result, not a failed exercise. Counts must match, and fare totals should agree within floating-point rounding. Explain the result using data size and the filter pattern rather than claiming that clustering is always faster.

## 4. When small data does not benefit

**Partitioning and clustering are not automatic speed improvements.** On small data, the amount of reading avoided may be negligible. Organizing and maintaining clustered data also involves work. Creating many small partitions adds metadata overhead, which can affect query planning and access. Depending on the workload, either layout can provide no benefit or take longer than a simpler layout. One slower run alone does not establish the cause: resource availability and execution scheduling also affect duration.

There is **no mandatory minimum size** for enabling either feature. Google's practical size guidance is:

| Feature | Size guidance | What to look at in our exercise |
|---|---|---|
| Clustering | Unpartitioned tables **larger than 64 MB**, or individual partitions **larger than 64 MB**, are more likely to benefit. Below that, gains are usually negligible. | For our partitioned tables, consider each day's partition, not just the entire table. |
| Partitioning | Google gives **about 10 GB per partition on average** as a guideline when considering partitioning, including combining it with clustering. Many smaller partitions can add metadata overhead. | This is a design guideline, not a rule that smaller partitions never help. Date filters can still reduce scanning in this classroom example. |

References: [Google's clustering size guidance](https://docs.cloud.google.com/bigquery/docs/clustered-tables) · [When to consider clustering instead of partitioning](https://docs.cloud.google.com/bigquery/docs/partitioned-tables).

The relevant size is the data in BigQuery, not the compressed Parquet file's download size. You do not need to generate 10 GB per day for this class. Choose a layout based on query patterns and measurements, rather than treating either number as a guaranteed performance threshold.

**“Less data read” and “finishes faster” are two different measurements.** Consider this illustrative result:

| Query | Bytes processed | Duration |
|---|---|---|
| Partitioned table | 100 MB | 2 seconds |
| Partitioned and clustered table | 100 MB | 1 second |

Both queries processed **100 MB**, so clustering did not reduce the amount of data scanned in this test. The second query finished faster, but one run cannot tell us why: BigQuery's available resources and scheduling can vary between executions.

Run each query a few times with cached results disabled. If the faster table changes between runs, the difference is probably normal timing variation. If one consistently finishes faster, you have evidence of a timing advantage for this test—but still no reduction in bytes scanned.

For this exercise, record both bytes processed and duration. Avoid concluding that clustering helped just because one run was faster.

## 5. Optional experiment: increase the data size

Adding more months alone may leave each daily partition just as small. Instead, this experiment repeats existing records **20 times**, making each represented day's data larger. These are **artificial benchmark copies**, not new trips. Repeated hashes and inflated fare totals are intentional here; never use these tables for the reporting exercise or to evaluate ingestion deduplication.

We will create three new tables with identical records so that we can compare ordinary storage, partitioning alone, and partitioning with clustering. Your existing `yellow_trips` and `w12_fact_trips*` tables remain unchanged.

Replace `YOUR_PROJECT_ID`, then run each statement separately. These commands use **CREATE TABLE**, not `CREATE OR REPLACE`: if a test table already exists, the command fails without overwriting it. Choose a new suffix consistently in all commands if you want another experiment.

The experiment creates and queries extra stored copies, so check the query estimates and available course credit before running. Start with the factor of 20 shown here; do not increase it just to force a speedup. Repeating values does not guarantee a proportional increase in physical storage because compression also matters.

### A. Create the larger ordinary table

```sql
CREATE TABLE `YOUR_PROJECT_ID.taxi_analytics.w12_benchmark_plain_20x` AS
SELECT t.*
FROM `YOUR_PROJECT_ID.taxi_analytics.w12_fact_trips` AS t
CROSS JOIN UNNEST(GENERATE_ARRAY(1, 20)) AS copy_number;
```

`GENERATE_ARRAY(1, 20)` supplies 20 values. The cross join pairs every original record with each value, producing 20 copies. `t.*` selects the original columns; `copy_number` is not added to the output.

### B. Create a partitioned copy

```sql
CREATE TABLE `YOUR_PROJECT_ID.taxi_analytics.w12_benchmark_partitioned_20x`
PARTITION BY pickup_date
AS
SELECT *
FROM `YOUR_PROJECT_ID.taxi_analytics.w12_benchmark_plain_20x`;
```

### C. Create a partitioned and clustered copy

```sql
CREATE TABLE `YOUR_PROJECT_ID.taxi_analytics.w12_benchmark_clustered_20x`
PARTITION BY pickup_date
CLUSTER BY pickup_zone_id
AS
SELECT *
FROM `YOUR_PROJECT_ID.taxi_analytics.w12_benchmark_plain_20x`;
```

### D. Run the same analytical query on all three

Disable **Use cached results**. Run this query first:

```sql
SELECT COUNT(*) AS trip_count, SUM(fare_amount_usd) AS fare_subtotal_usd
FROM `YOUR_PROJECT_ID.taxi_analytics.w12_benchmark_plain_20x`
WHERE pickup_date >= DATE '2024-01-01'
  AND pickup_date < DATE '2024-02-01'
  AND pickup_zone_id = 161;
```

Run it twice more, changing **only the table name** to `w12_benchmark_partitioned_20x`, then `w12_benchmark_clustered_20x`. Keep the same zone ID in all three queries if you chose a different one earlier. Record each completed job's information:

| Table | Trip count | Fare subtotal | Actual bytes processed | Duration |
|---|---|---|---|---|
| `w12_benchmark_plain_20x` | | | | |
| `w12_benchmark_partitioned_20x` | | | | |
| `w12_benchmark_clustered_20x` | | | | |

All three counts must match; fare totals should agree within floating-point rounding. For the same source snapshot and filter, the counts should be 20 times the original query's count and the fare subtotal approximately 20 times its original value. Do not compare those artificial totals as if they represented real additional trips.

Compare ordinary versus partitioned to investigate partition pruning, then partitioned versus partitioned-and-clustered to investigate the additional effect of clustering. **The larger dataset still does not guarantee a performance improvement.** Record what happened, including unchanged bytes or longer duration.

### E. Remove only the benchmark tables when finished

After recording your results, delete these three tables in BigQuery Explorer:

- `w12_benchmark_plain_20x`
- `w12_benchmark_partitioned_20x`
- `w12_benchmark_clustered_20x`

Keep the original fact tables and zone dimension for Part 4. The benchmark tables are not needed for the report.

## 6. Transfer the idea to your project

Suggest one partitioning column and, if justified, one clustering column. Write the actual query filter that would benefit. It is acceptable to conclude that your current dataset is too small to justify clustering.

We will use `w12_fact_trips_clustered` for the report because it has the same logical content. The report's correctness does not depend on observing a performance gain here.
