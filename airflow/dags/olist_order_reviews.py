from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

dag = DAG(
    dag_id="olist_order_reviews",
    start_date=pendulum.datetime(2026, 11, 22, tz="Europe/Moscow"),
    schedule="0 12 * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
)

CREATE_ORDER_REVIEWS = """
    CREATE TABLE IF NOT EXISTS s01_extract_data.order_reviews (
        review_id String,
        order_id String,
        review_score String,
        review_comment_title String,
        review_comment_message String,
        review_creation_date String,
        review_answer_timestamp String
    )
    ENGINE = MergeTree
    ORDER BY (order_id, review_id)
"""


def load_order_reviews():
    from olist_csv_template import load_olist_csv

    load_olist_csv("order_reviews", CREATE_ORDER_REVIEWS)


PythonOperator(
    task_id="load_order_reviews",
    python_callable=load_order_reviews,
    dag=dag,
    retries=2,
    retry_delay=timedelta(minutes=5),
)
