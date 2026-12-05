from pathlib import Path
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import Asset, DAG

DEV = Path(__file__).resolve().parents[2].name in {"dbt_dev", "Demo_dbt_dev"}

dag = DAG(
    dag_id="test_olist_orders" if DEV else "olist_orders",
    start_date=pendulum.datetime(2026, 11, 22, tz="Europe/Moscow"),
    schedule="0 12 * * *",
    catchup=False,
    max_active_runs=1,
)


def load_orders():
    from runpy import run_path

    # Берём загрузчик из папки этого DAG.
    template = Path(__file__).with_name("olist_csv_template.py")
    load_olist_csv = run_path(str(template))["load_olist_csv"]

    load_olist_csv("orders")


PythonOperator(
    task_id="load_orders",
    python_callable=load_orders,
    dag=dag,
    retries=2,
    retry_delay=timedelta(minutes=5),
    outlets=[Asset("test.orders" if DEV else "s01_extract_data.orders")],
)
