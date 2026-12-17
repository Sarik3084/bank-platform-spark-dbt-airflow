from pathlib import Path

from pyspark.sql import SparkSession 

PROJECT_ROOT = Path(__file__).resolve().parents[1]

spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("register_gold_tables")
    .config(
        "spark.sql.warehouse.dir",
        str(PROJECT_ROOT / "bank_dbt/spark-warehouse"),
    )
    .enableHiveSupport()
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

spark.sql("CREATE DATABASE IF NOT EXISTS dbt_dev")

gold_table_path = PROJECT_ROOT / "data/gold/transactions_gold"

spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS dbt_dev.transactions_gold
    USING parquet
    LOCATION '{gold_table_path}'
    """
)

print("Rows:", spark.table("dbt_dev.transactions_gold").count())

spark.stop()