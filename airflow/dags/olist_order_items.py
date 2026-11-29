from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

dag = DAG(
    dag_id="olist_order_items",
    start_date=pendulum.datetime(2026, 11, 22, tz="Europe/Moscow"),
    schedule="0 12 * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
)

CREATE_ORDER_ITEMS = """
    CREATE TABLE IF NOT EXISTS s01_extract_data.order_items (
        order_id String,
        order_item_id String,
        product_id String,
        seller_id String,
        shipping_limit_date String,
        price String,
        freight_value String
    )
    ENGINE = MergeTree
    ORDER BY (order_id, order_item_id)
"""


def load_order_items():
    from olist_csv_template import load_olist_csv

    load_olist_csv("order_items", CREATE_ORDER_ITEMS)


PythonOperator(
    task_id="load_order_items",
    python_callable=load_order_items,
    dag=dag,
    retries=2,
    retry_delay=timedelta(minutes=5),
)
