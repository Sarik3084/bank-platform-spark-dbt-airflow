from datetime import datetime

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


with DAG(
    dag_id="bank_platform",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
) as dag:
    register_gold = BashOperator(
        task_id="register_gold",
        bash_command=(
            "cd /Users/sarikkoirala/bank-platform && "
            "source env_spark.sh && "
            "python scripts/register_gold_table.py"
        ),
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            "cd /Users/sarikkoirala/bank-platform/bank_dbt && "
            "source ../env_dbt.sh && "
            "dbt run --select customer_spend_by_category"
        ),
    )
##dbt test runs schema.yml and assert_customer_category unique tests
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            "cd /Users/sarikkoirala/bank-platform/bank_dbt && "
            "source ../env_dbt.sh && "
            "dbt test --select customer_spend_by_category"
        ),
    )

register_gold >> dbt_run >> dbt_test