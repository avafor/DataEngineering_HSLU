# Week 12 — Data modeling and BigQuery

[Module homepage](../../README.md) · [Preparation](../../preparation/week-12.md)

## Goal

Week 11 moved taxi data into BigQuery. This week asks: **How should we model and organize that data so that analysts can use it correctly and efficiently?**

By the end, you should be able to:

- define the grain of a table: what one row represents;
- distinguish facts, dimensions, measures and keys;
- sketch a small star schema and explain a join between trips and zones;
- distinguish a table's analytical role from its physical storage organization;
- explain and test partitioning and clustering;
- compare query results and bytes processed, accounting for cached results; and
- define a reporting view with an explicit metric and inclusion rules.

## Two-hour sequence

| Time | Activity | Student result |
|---|---|---|
| 10 min | Readiness check and recap | Locate the Week 11 data and explain its grain |
| 35 min | [Part 1 — Model trips and zones](part-1-data-modeling.md) | A model sketch, a fact table and a zone dimension |
| 25 min | [Part 2 — Partition by pickup date](part-2-partitioning.md) | Matching results and a comparison of bytes processed |
| 20 min | [Part 3 — Cluster by pickup zone](part-3-clustering.md) | A justified clustering choice and measured results |
| 20 min | [Part 4 — Build a reporting view](part-4-reporting-view.md) | A daily zone report and checks of its counts |
| 10 min | Project reflection and cleanup | A design choice justified for your own project |

The timings assume the Week 11 load is ready. If catch-up takes longer, shorten the clustering activity to an instructor demonstration rather than rushing the modeling exercise.

## The distinction to keep in mind

| Concept | What it describes | Example |
|---|---|---|
| Staging / consolidated | A table's role in ingestion | Monthly staging table / `yellow_trips` |
| Fact / dimension | A table's role in an analytical model | Trip measurements / zone descriptions |
| Partitioning / clustering | How a table's data is organized for access | By pickup date / by pickup zone |
| Logical view | A saved query evaluated when queried | Daily trip count and fare subtotal by zone |

A fact table can be both partitioned and clustered. Calling a table a fact table does not automatically configure either storage feature.

## Working environment

Use the BigQuery Console and the same course project and `taxi_analytics` dataset as Week 11. No new Python environment, Docker image, service account or JSON key is needed. Console queries run as your signed-in user, not automatically as Kestra's service account. That user needs permission to submit jobs and read/write the exercise dataset.

The classroom data is January and February 2024 from Week 11's consolidated `yellow_trips` table. January alone is enough to begin; record which source months you used. All SQL files use `YOUR_PROJECT_ID`: replace it before executing. If your dataset has another name, replace `taxi_analytics` too.

The new `w12_` tables are classroom snapshots. Rerunning the Week 11 loader does not automatically refresh them; rerun their creation queries deliberately. Run statements individually and check estimated bytes before executing.

## Reading and references

- **Designing Data-Intensive Applications, second edition, Chapter 3:** the section on stars and snowflakes / schemas for analytics. This supports grain, facts and dimensions.
- **Fundamentals of Data Engineering, Chapter 8:** data modeling and transformations; Chapter 6 provides storage context.
- [BigQuery partitioning](https://docs.cloud.google.com/bigquery/docs/partitioned-tables) and [clustering](https://docs.cloud.google.com/bigquery/docs/clustered-tables).

External tables and materialized views are short comparison topics in Part 4, not additional required implementations. This lesson does not introduce new final-project submission requirements.
