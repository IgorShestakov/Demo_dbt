from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

dag = DAG(dag_id="olist_products", schedule=None, max_active_runs=1)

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
    from olist_csv_template import load_olist_csv

    load_olist_csv("products", CREATE_PRODUCTS, truncate=False)


PythonOperator(
    task_id="load_products",
    python_callable=load_products,
    dag=dag,
)
