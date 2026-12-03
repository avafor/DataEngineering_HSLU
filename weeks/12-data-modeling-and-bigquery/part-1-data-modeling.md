# Week 12 — Part 1: Model trips and zones

[Overview](README.md) · [Next: partitioning](part-2-partitioning.md)

## Goal

In Week 11, you loaded taxi records into BigQuery. In this activity, you will organize those records into a **simple analytical model** to answer a business question: **How many recorded trips started in each zone on each day, and what was their fare subtotal?**

You will prepare two tables with different roles:

| Table | What one row represents | What it provides |
|---|---|---|
| `w12_fact_trips` — fact table | One source trip record retained by the Week 11 hash rule | Trip measurements, such as fare and distance, together with times and zone IDs |
| `w12_dim_zones` — dimension table | One taxi zone | Descriptive information, such as the zone name and borough |

By the end, you should be able to explain **grain** (what one row represents), identify **measures** and **dimension keys**, and show how a trip connects to its pickup and drop-off zones. You will upload the zone lookup, complete a SQL starter to create the fact table, and check the row counts and zone-key uniqueness.

The SQL transformations are deliberately small: select relevant columns, give them descriptive names and derive a pickup date. The main goal is to understand the model and justify its structure. You will keep individual trip records here; the daily aggregation comes in Part 4. Parts 2 and 3 first use your fact table to investigate partitioning and clustering.

## 1. Locate the input

Open BigQuery, choose your course project and expand `taxi_analytics`. Find `yellow_trips`, the consolidated table from [Week 11, Part 6, section 7](../11-cloud-platform-and-terraform/part-6-kestra-to-bigquery.md#7-add-new-months-to-one-table-without-repeating-rows).

Run this query after replacing the project ID:

```sql
SELECT source_month, COUNT(*) AS records
FROM `YOUR_PROJECT_ID.taxi_analytics.yellow_trips`
WHERE source_month IN (DATE '2024-01-01', DATE '2024-02-01')
GROUP BY source_month
ORDER BY source_month;
```

If the table is missing, follow the linked Week 11 exercise with the instructor: first restore the infrastructure and key mount if needed, then run the completed four-task flow for January. Begin with January while February loads, or use an instructor demonstration for catch-up. Do not point the exercises at an empty replacement table and interpret that as successful ingestion.

The Week 11 merge keeps distinct source records by content hash. It does not establish a guaranteed real-world trip ID. Keep that limitation when describing the model.

## 2. Define the grain before writing SQL

**Grain** means what one row represents. A **fact table** stores observations or events and their measurements. A **dimension table** supplies descriptive context, such as a zone's name and borough. A **measure** is a value we analyze, such as trip distance or fare amount. A **key** identifies a row or links it to another table.

Our question is: **How many recorded trips started in each zone on each day, and what was their fare subtotal?**

In pairs, write answers before looking at the SQL starter:

1. What does one row in the trip fact table represent? What will one row in the daily report represent?
2. Choose two measures and two columns that link a trip to descriptive information.
3. Which table should hold a zone's name and borough? Why not repeat the names in every trip record?
4. Why is `source_month` different from pickup date?
5. Does a content hash prove that two identical records are the same real-world trip?

Draw the relationship, naming the linking columns. A zone can appear in many trips; a trip has both a pickup and a drop-off zone. The same zone dimension can be joined twice for these two roles. Start with the pickup relationship for today's report.

## 3. Create the zone dimension

Use the CSV from preparation. In BigQuery Explorer, select the exercise dataset and **Create table**:

- Source: **Upload**, select `taxi_zone_lookup.csv`, format **CSV**.
- Destination: your project, `taxi_analytics`, table **`w12_dim_zones`**.
- Table type: **Native table**. BigQuery copies the CSV records into its own storage. An external table would instead reference data stored elsewhere, such as Cloud Storage.
- Under **Schema**, select **Auto detect**, then create the table.

**What does Auto detect mean?** A table's **schema** defines its column names and data types. A CSV contains text values but does not explicitly declare SQL data types. With Auto detect enabled, BigQuery examines the file and attempts to infer the header and suitable types, so you do not have to enter every column manually.

For example, `LocationID` contains whole numbers such as `1` and `2`, so we expect **INTEGER / INT64**. `Borough`, `Zone` and `service_zone` contain text, so we expect **STRING**. Auto detect is an inference, not a guarantee: check the result before using the table. It does not clean the data, remove duplicates or verify that the zone IDs are correct. Without Auto detect, you would define the schema yourself. 
If the table already exists from this exercise, use it; do not append the CSV again.

Check the proposed key before joining:

```sql
SELECT LocationID, COUNT(*) AS copies
FROM `YOUR_PROJECT_ID.taxi_analytics.w12_dim_zones`
GROUP BY LocationID
HAVING LocationID IS NULL OR COUNT(*) > 1;
```

Expect no rows. A repeated key could multiply matching fact rows in a join. Resolve an incorrect import before continuing.

## 4. Build a small fact table

### What are you building, and why?

**Your goal is to create a new table, `w12_fact_trips`, containing the trip measurements and zone IDs needed for our analysis.** The existing `yellow_trips` table contains the loaded source records. You will select the relevant columns, give them descriptive names, and derive a pickup date for daily reporting.

One row in the new table will still represent **one source trip record retained by the Week 11 hash rule**. You are not calculating daily totals yet: aggregation would change what one row represents.

For example, a record with a pickup at `2024-01-15 09:30:00` will retain its pickup time and also get `pickup_date = 2024-01-15`. Its fare and distance become measures in the fact table. Its pickup and drop-off zone IDs connect it to the `w12_dim_zones` dimension you created in step 3; you do not join the tables in this step.

```text
yellow_trips                         w12_fact_trips
Loaded source records       →        Selected trip columns
                                     Descriptive column names
                                     Derived pickup_date
                                     One row per retained source record
```

### Two example rows, before and after

These are **illustrative values**, not query results. Only a few columns are shown so you can compare the same two records side by side.

| Record | Source: `yellow_trips` | Result: `w12_fact_trips` |
|---|---|---|
| 1 | `tpep_pickup_datetime`: **2024-01-15 09:30:00**<br>`PULocationID`: **161**<br>`trip_distance`: **2.5**<br>`fare_amount`: **15.00** | `pickup_time`: **2024-01-15 09:30:00**<br>`pickup_date`: **2024-01-15** ← derived<br>`pickup_zone_id`: **161**<br>`trip_distance_miles`: **2.5**<br>`fare_amount_usd`: **15.00** |
| 2 | `tpep_pickup_datetime`: **2024-01-15 14:10:00**<br>`PULocationID`: **237**<br>`trip_distance`: **4.2**<br>`fare_amount`: **23.50** | `pickup_time`: **2024-01-15 14:10:00**<br>`pickup_date`: **2024-01-15** ← derived<br>`pickup_zone_id`: **237**<br>`trip_distance_miles`: **4.2**<br>`fare_amount_usd`: **23.50** |

**What changed?** The selected source columns have more descriptive names, and `pickup_date` is calculated from the pickup time. The original pickup time, zone ID, distance and fare values are preserved. The full fact table also keeps the hash, source month, drop-off time and drop-off zone ID.

**What does one row mean?** These two source records become two fact rows. Although both pickups happened on 15 January, we do not combine their fares into one daily total here. That aggregation belongs to the later reporting exercise.

Later exercises will organize this fact table using partitioning and clustering, then join it to the zone dimension to produce a daily report. This step prepares the common input for those exercises.

### Complete the SQL starter

1. Open [01-fact-trips-starter.sql](sql/01-fact-trips-starter.sql) and copy its contents into a new BigQuery SQL editor tab.
2. Replace every `YOUR_PROJECT_ID` with your project ID. If your dataset is not named `taxi_analytics`, replace that name too.
3. Open the **Schema** tab of `yellow_trips`. Match each TODO to the source column described in the table below.
4. Replace the TODO expressions with those column names. Keep the output names after `AS` unchanged so the later exercises can use them.

For example, replace `TODO_PICKUP_FIELD AS pickup_time` with `tpep_pickup_datetime AS pickup_time`. Also use that same source field inside `DATE(...)` to derive `pickup_date`. Complete the other mappings yourself.

Your output columns must be:

| Column | Meaning / source |
|---|---|
| `row_hash` | Existing record-content hash |
| `source_month` | Existing source-file month |
| `pickup_time`, `dropoff_time` | Original pickup and drop-off datetime fields |
| `pickup_date` | `DATE(...)` of the pickup field |
| `pickup_zone_id`, `dropoff_zone_id` | Original pickup/drop-off location IDs |
| `trip_distance_miles` | Original trip distance |
| `fare_amount_usd` | Fare amount, not `total_amount` |

Retain all selected source records at this stage, including questionable ones. Reporting rules will be explicit in Part 4. The date expression uses the recorded pickup value without introducing a timezone conversion; interpreting the source's time semantics remains a modeling decision.

Save your SQL and execute it. It creates **`w12_fact_trips`**. This is a derived classroom table; it does not change `yellow_trips`.

Compare its count with the input query below. They must match:

```sql
SELECT COUNT(*) AS selected_source_records
FROM `YOUR_PROJECT_ID.taxi_analytics.yellow_trips`
WHERE source_month IN (DATE '2024-01-01', DATE '2024-02-01');

SELECT COUNT(*) AS fact_records
FROM `YOUR_PROJECT_ID.taxi_analytics.w12_fact_trips`;
```

