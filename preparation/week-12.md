# Week 12 — Preparation before class

[All preparation checklists](README.md) · [Week 12](../weeks/12-data-modeling-and-bigquery/README.md)

In Week 12, we will turn loaded taxi records into an analytical model. You will decide what one row represents, separate trip measurements from zone descriptions, and investigate how partitioning and clustering affect queries. We will finish with a reusable report. Think about these questions until class: What does one row in your project's main table mean? Which columns describe an event and which describe a place or person? If you only need one day of data, should the database read every month? No written answers are required.

## Before class

1. Update your local copy of the course repository using your usual Git workflow.
2. Confirm that you can open the Google Cloud Console with your course account. Keep your project ID and dataset name available.
3. Retain your Week 11 Terraform configuration, state and local credentials. Do not share keys or commit them to Git.
4. Have `taxi_zone_lookup.csv` available from Week 4. If needed, download it from the [TLC zone lookup file](https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv). Keep it outside Git or in an ignored data directory.

No new software installation is required. The practical runs in the browser's BigQuery SQL editor.

## If you completed Week 11's BigQuery extension

Keep the `yellow_trips` table available for class if you have not already cleaned up. We will use January and February 2024. Do not rerun ingestion just for this preparation checklist.

If you did not complete the optional extension, or already destroyed your resources, tell the instructor before class. Part 1 links the catch-up steps; you do not need to solve those exercises independently as preparation.

If you still have the Week 5 Kestra environment, retain it for possible catch-up. The modeling and querying activities themselves do not require Kestra to be running.
