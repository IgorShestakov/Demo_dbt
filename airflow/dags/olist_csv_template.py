from io import BytesIO
from urllib.request import urlopen

KAGGLE_URL = "https://www.kaggle.com/api/v1/datasets/download/olistbr/brazilian-ecommerce"


def read_olist_csv(table_name: str):
    import pandas as pd

    filename = f"olist_{table_name}_dataset.csv"
    if table_name == "product_category_name_translation":
        filename = f"{table_name}.csv"
    url = f"{KAGGLE_URL}/{filename}"
    # Kaggle отдаёт один файл либо как CSV, либо как ZIP. На диск не пишем.
    with urlopen(url, timeout=120) as response:
        content = response.read()
    compression = "zip" if content.startswith(b"PK\x03\x04") else None
    return pd.read_csv(BytesIO(content), compression=compression, dtype=str, keep_default_na=False)


def load_olist_csv(table_name: str, create_table_sql: str | None = None, *, truncate: bool = True) -> None:
    """Загрузить исходную таблицу из одноимённого CSV Olist."""
    import clickhouse_connect
    from airflow.sdk import Connection

    # Читаем весь CSV до очистки таблицы.
    data = read_olist_csv(table_name)
    if data.empty:
        raise ValueError(f"Пустой CSV для {table_name}")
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
        # Проверяем колонки до очистки, чтобы смена формата CSV не стёрла данные.
        columns = client.query(f"DESCRIBE TABLE {table_name}").result_rows
        if set(data.columns) != {row[0] for row in columns}:
            raise ValueError(f"Колонки CSV и таблицы {table_name} не совпадают")
        if truncate:
            client.command(f"TRUNCATE TABLE {table_name}")
        client.insert_df(table_name, data)
        print(f"{table_name} — загружено строк: {len(data)}")
