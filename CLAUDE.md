# bank-platform

## What this project is
A learning and portfolio project: a card customer-360 and risk data platform built the way large banks and card issuers build theirs.
Flow: synthetic card transactions + customer/account data + public CFPB complaint data -> Spark (bronze/silver) -> dbt (gold) -> orchestrated by Airflow, with GitHub Actions for CI.

The owner is learning Spark, Airflow, dbt and Databricks. Strong SQL, experienced with customer master data and data governance, beginner with these tools.

## How to work with me
- Go one step at a time. Prove each tool works alone before wiring tools together.
- Explain the "why" in plain language, not just the command.
- Prefer small, checkable steps and tell me what success looks like.

## Environment
- macOS, Apple Silicon (M1). Python 3.12 (Homebrew), Java 17.
- Separate virtual environments, never mixed: `.venv-spark`, `.venv-airflow`, `.venv-dbt`.
- Airflow 3.1.7 (installed with the official constraints file). Start it with: `source airflow_env.sh && airflow standalone` (UI at http://localhost:8080). DAGs live in `./dags`.
- dbt: `dbt-core` + `dbt-spark[session]` with `pyspark==3.5.*`, project folder `bank_dbt`. Run one dbt command at a time (local metastore).
- Xcode Command Line Tools are NOT installed (disk space). Avoid steps that need compiling.
- Disk space is limited: use `pip install --no-cache-dir`.

## Architecture
- Bronze: raw data as it arrived, with load timestamps.
- Silver (Spark): deduplicated, standardized, history-tracking customer dimension (SCD2).
- Gold (dbt): customer 360, spend by merchant category, fraud/delinquency rates, complaints per issuer, with tests.
- Airflow daily DAG: Spark job -> dbt run -> dbt test.

## Conventions
- Synthetic data only. Never use real work data.
- `data/`, venvs, `airflow/`, `metastore_db/`, `spark-warehouse/` are gitignored.
- Data generator must support a "bad day" switch (one key holding ~40% of rows) to practice skew diagnosis.

@LEARNING_PATH.md
