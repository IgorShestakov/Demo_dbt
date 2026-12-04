KAGGLE_URL = "https://www.kaggle.com/api/v1/datasets/download/olistbr/brazilian-ecommerce"


def read_olist_csv(table_name: str):
    import pandas as pd

    url = f"{KAGGLE_URL}/olist_{table_name}_dataset.csv"
    # В исходных таблицах ClickHouse все колонки имеют тип String.
    return pd.read_csv(url, compression="zip", dtype=str, keep_default_na=False)


def load_olist_csv(table_name: str, create_table_sql: str | None = None, *, truncate: bool = True) -> None:
    """Загрузить исходную таблицу из одноимённого CSV Olist."""
    import clickhouse_connect
    from airflow.sdk import Connection

    # Читаем весь CSV до очистки таблицы.
    data = read_olist_csv(table_name)
    conn = Connection.get("Clickhouse")
    with clickhouse_connect.get_client(
        host=conn.host,
        port=conn.port,
        username=conn.login,
        password=conn.password,
        database="s01_extract_data",
    ) as client:
        if create_table_sql is not None:
            client.command(create_table_sql)
        if truncate:
            client.command(f"TRUNCATE TABLE {table_name}")
        client.insert_df(table_name, data)
