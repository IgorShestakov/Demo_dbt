from pathlib import Path
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

DEV = Path(__file__).resolve().parents[2].name in {"dbt_dev", "Demo_dbt_dev"}

dag = DAG(
    dag_id="test_olist_products" if DEV else "olist_products",
    schedule=None,
    max_active_runs=1,
)

CREATE_PRODUCTS = """
    CREATE TABLE s01_extract_data.products (
        product_id String,
        product_category_name String,
        product_name_lenght String,
        product_description_lenght String,
        product_photos_qty String,
        product_weight_g String,
        product_length_cm String,
        product_height_cm String,
        product_width_cm String
    )
    ENGINE = MergeTree
    ORDER BY product_id
"""


def load_products():
    from runpy import run_path

    # Берём загрузчик из папки этого DAG.
    template = Path(__file__).with_name("olist_csv_template.py")
    load_olist_csv = run_path(str(template))["load_olist_csv"]

    load_olist_csv("products", CREATE_PRODUCTS, truncate=False)


PythonOperator(
    task_id="load_products",
    python_callable=load_products,
    dag=dag,
)
