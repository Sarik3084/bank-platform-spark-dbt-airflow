# Learning path

The project is the path. Everything below is reachable by building it.

## 1. SQL (sharpen)
- Window functions (row_number, rank, lag), CTEs, deduping, "find duplicates without DISTINCT".

## 2. Python (basics)
- Enough for scripts, the data generator and Airflow DAGs. Skip NumPy/Seaborn/Matplotlib/Plotly except one optional chart.

## 3. Spark (core, with interview depth)
- DataFrames, aggregations, joins, window functions.
- Be able to explain, not just code:
  - Partitioning: repartition vs coalesce, spark.sql.shuffle.partitions, partition size.
  - Data skew: detect (median vs max task time), then broadcast, AQE skew handling, or salting.
  - Shuffle and spill; join strategy changes (broadcast vs sort-merge).
  - Executors, memory, dynamic allocation (concept only; local Spark and Databricks Free Edition don't allow tuning).
- "Same code, 6x slower" checklist: input change, slow stage in Spark UI, skew, shuffle/spill, join plan, data scanned. Fix one thing, then measure the same metrics.
- Structured Streaming + Kafka, later.

## 4. Data modeling
- OLTP vs OLAP, star vs snowflake, facts and dimensions, SCD Type 2.

## 5. Orchestration and transformation
- Airflow: DAGs, retries, scheduling, backfills.
- dbt: basics, Jaffle Shop warm-up, then star-schema gold models with tests (lower priority).

## 6. Platform and cloud
- Databricks Free Edition (Delta Lake, Unity Catalog).
- AWS: S3, Glue/EMR concepts. Azure: concepts only.

## 7. Quality and governance
- Great Expectations or dbt tests, data contracts, lineage ideas (OpenLineage, DataHub as reading).

## Build order
1. Spark working in `.venv-spark`, then the synthetic data generator.
2. Bronze/silver Spark jobs: cleaning, window-function dedupe, SCD2, "bad day" skew exercise.
3. dbt: Jaffle Shop warm-up, then gold models with tests.
4. Airflow DAG chaining Spark and dbt.
5. Move the pipeline to Databricks Free Edition.
6. AWS (S3), quality checks, Kafka streaming, lineage.

## Interview themes to map to project exercises
| Theme | Exercise |
|---|---|
| Skew, slow job | "Bad day" data switch; diagnose in Spark UI; fix; compare |
| Duplicates in card transactions | Injected duplicates, window-function dedupe in silver |
| Partitioning | Compare partition counts and file sizes on one dataset |
| SCD2 / modeling | Customer dimension with history |
| Orchestration | Daily DAG with retries |

## Status
- Airflow installed in `.venv-airflow` (hello-world DAG check pending).
- Spark environment for this project (`.venv-spark`) and dbt (`.venv-dbt`): not yet set up.
- Databricks: not started.
