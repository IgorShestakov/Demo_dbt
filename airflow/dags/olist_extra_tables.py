from pathlib import Path
from runpy import run_path

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

DEV = Path(__file__).resolve().parents[2].name in {"dbt_dev", "Demo_dbt_dev"}

# Имена столбцов из CSV. Первый столбец используем для сортировки в ClickHouse.
TABLES = {
    "customers": "customer_id customer_unique_id customer_zip_code_prefix customer_city customer_state",
    "sellers": "seller_id seller_zip_code_prefix seller_city seller_state",
    "order_payments": "order_id payment_sequential payment_type payment_installments payment_value",
    "geolocation": "geolocation_zip_code_prefix geolocation_lat geolocation_lng geolocation_city geolocation_state",
    "product_category_name_translation": "product_category_name product_category_name_english",
}


def load(table_name):
    # Берём шаблон рядом с этим файлом, чтобы dev использовал свою копию.
    template = Path(__file__).with_name("olist_csv_template.py")
    load_olist_csv = run_path(str(template))["load_olist_csv"]

    columns = TABLES[table_name].split()
    fields = ", ".join(f"{column} String" for column in columns)
    ddl = f"""
        CREATE TABLE IF NOT EXISTS s01_extract_data.{table_name} ({fields})
        ENGINE = MergeTree ORDER BY {columns[0]}
    """
    load_olist_csv(table_name, ddl)


# Каждая таблица получает отдельный DAG с одной задачей.
for table in TABLES:
    dag_id = f"test_olist_{table}" if DEV else f"olist_{table}"
    dag = DAG(dag_id=dag_id, schedule=None, max_active_runs=1)
    PythonOperator(
        task_id=f"load_{table}",
        python_callable=load,
        op_kwargs={"table_name": table},
        dag=dag,
    )
    globals()[dag_id] = dag  # Airflow найдёт все пять DAG в одном файле.
