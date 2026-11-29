
KAGGLE_URL = "https://www.kaggle.com/api/v1/datasets/download/olistbr/brazilian-ecommerce"

ORDERS_FILE = "olist_products_dataset.csv"

from io import BytesIO
from urllib.request import urlopen
from zipfile import ZipFile

def read_products_csv():
    with urlopen(KAGGLE_URL, timeout=120) as response:
        zip_bytes = response.read()
    with ZipFile(BytesIO(zip_bytes)) as archive:
        return archive.read(ORDERS_FILE)


csv_bytes = read_products_csv()
print(csv_bytes.decode("utf-8")[:500])