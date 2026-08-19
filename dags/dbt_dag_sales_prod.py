from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="dbt_dag_sales_prod",
    default_args=default_args,
    description="Triggers a native dbt Project deployed inside Snowflake",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["dbt", "snowflake", "native"],
) as dag:

    run_dbt_project = SQLExecuteQueryOperator(
        task_id="run_dbt_models",
        conn_id="snowflake",
        sql="""
           EXECUTE DBT PROJECT DBT_PROJECTS_SNOWFLAKE.PUBLIC.DBT_SALES
            ARGS='build --target prod';
        """,
    )

    test_dbt_project = SQLExecuteQueryOperator(
        task_id="test_dbt_models",
        conn_id="snowflake",
        sql="""
            EXECUTE DBT PROJECT DBT_PROJECTS_SNOWFLAKE.PUBLIC.DBT_SALES
            ARGS='test --target prod';
        """,
    )

    run_dbt_project >> test_dbt_project