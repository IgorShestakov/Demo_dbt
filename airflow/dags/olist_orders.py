from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import Asset, DAG

dag = DAG(
    dag_id="olist_orders",
    start_date=pendulum.datetime(2026, 11, 22, tz="Europe/Moscow"),
    schedule="0 12 * * *",
    catchup=False,
    max_active_runs=1,
)


def load_orders():
    from olist_csv_template import load_olist_csv

    load_olist_csv("orders")


PythonOperator(
    task_id="load_orders",
    python_callable=load_orders,
    dag=dag,
    retries=2,
    retry_delay=timedelta(minutes=5),
    outlets=[Asset("s01_extract_data.orders")],
)
