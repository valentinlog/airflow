from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="debug_tools",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
) as dag:

    check = BashOperator(
        task_id="check",
        bash_command="""
        echo "=== TOOLS ==="
        which git || true
        git --version || true

        which dbt || true
        dbt --version || true

        which python3 || true
        python3 --version || true

        echo "=== NETWORK ==="
        python3 - <<'PY'
import urllib.request

for url in [
    "https://github.com",
    "https://github.com/valentinlog/dbt_sales_snowflake",
]:
    try:
        r = urllib.request.urlopen(url)
        print(url, r.status)
    except Exception as e:
        print(url, e)
PY
        """,
    )