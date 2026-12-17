# Bank Platform project

A local data engineering project that follows synthetic card data from raw files to customer spend analytics. The pipeline uses a medallion architecture, with Spark for data processing, dbt for analytics and tests, and Airflow to coordinate the final steps.

## Data

A PySpark script generates synthetic customer profiles and updates, card accounts, merchants, and daily transactions. The data includes messy values, duplicate and late transactions, a few transactions linked to missing accounts

## Medallion Architecture

- **Bronze:** Raw CSV files are loaded with Spark and saved as Parquet with load-time and source-file information.
- **Silver:** Duplicate transactions are removed by keeping the latest version of each transaction. Customer history uses SCD Type 2: older records receive an end date, while the current record is marked.
- **Gold:** Transactions are joined with account, customer, and merchant data to create a table for analysis.

## Tools

- **Spark:** Generates data, processes raw files, and builds the Bronze, Silver, and Gold layers.
- **dbt:** Builds customer spend by merchant category, including transaction counts, total spend, and average spend. Tests check for missing values and duplicate customer/category rows.
- **Airflow:** A manually triggered DAG registers the Gold table, runs the dbt model, and runs the dbt tests in sequence.
