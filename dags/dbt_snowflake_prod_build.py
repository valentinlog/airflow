from datetime import datetime
import json
import urllib.request

from airflow import DAG
from airflow.models import Variable
from airflow.models.param import Param
from airflow.operators.python import PythonOperator


def trigger_github_workflow(**context):
    token = Variable.get("airflow_token")

    branch = context["params"]["branch"]

    url = (
        "https://api.github.com/repos/"
        "valentinlog/dbt_sales_snowflake/"
        "actions/workflows/dbt-deploy.yml/dispatches"
    )

    payload = {
        "ref": branch
    }

    request = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        method="POST",
        headers={
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
    )

    with urllib.request.urlopen(request) as response:
        print(f"GitHub response status: {response.status}")
        print(f"Triggered workflow on branch: {branch}")


with DAG(
    dag_id="dbt_snowflake_prod_build",
    description="Trigger GitHub dbt deployment workflow",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["dbt", "snowflake", "github"],
    params={
        "branch": Param(
            default="main",
            type="string",
            description="Branch to deploy (dev, qa, main)"
        )
    },
) as dag:

    trigger_github_workflow_task = PythonOperator(
        task_id="trigger_github_workflow",
        python_callable=trigger_github_workflow,
    )