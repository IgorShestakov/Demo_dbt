import os
import subprocess
from datetime import timedelta

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import Asset, DAG

orders = Asset("s01_extract_data.orders")

# Airflow запускает DAG после обновления заказов.
dag = DAG(
    dag_id="transformation",
    schedule=[orders],
    catchup=False,
    max_active_runs=1,
    description="transform data",
)


def build_models():
    # Процесс dbt унаследует адрес ClickHouse, доступный из контейнера.
    os.environ["DBT_CLICKHOUSE_HOST"] = "host.docker.internal"

    # Обновляем витрины заказов и отзывов.
    subprocess.run(
        [
            "dbt",
            "build",
            "--select", "amount_orders", "amount_review",
            "--project-dir", "/opt/dbt",
            "--profiles-dir", "/opt/dbt",
        ],
        check=True,
    )


# Привязываем задачу к DAG. При ошибке Airflow повторит её через пять минут.
PythonOperator(
    task_id="build_models",
    python_callable=build_models,
    dag=dag,
    retries=1,
    retry_delay=timedelta(minutes=5),
)
