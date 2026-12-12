from pathlib import Path
from datetime import timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Asset, DAG

DEV = Path(__file__).resolve().parents[2].name in {"dbt_dev", "Demo_dbt_dev"}

dag = DAG(
    dag_id="test_transformation" if DEV else "transformation",
    schedule=[Asset("test.orders" if DEV else "s01_extract_data.orders")],
    catchup=False,
    max_active_runs=1,
    description="transform data",
)

BashOperator(
    task_id="build_models",
    bash_command="dbt build --select amount_orders amount_review olist_daily --profiles-dir .",
    cwd="/opt/dbt_dev" if DEV else "/opt/dbt",
    env={"DBT_CLICKHOUSE_HOST": "host.docker.internal"},
    append_env=True,
    skip_on_exit_code=None,
    do_xcom_push=False,
    dag=dag,
    retries=1,
    retry_delay=timedelta(minutes=5),
)
