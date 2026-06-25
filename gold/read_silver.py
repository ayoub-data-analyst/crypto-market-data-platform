import pandas as pd
from io import BytesIO
from datetime import datetime

from utils.minio_client import client
from utils.config import SILVER_BUCKET


def read_silver():

    today = datetime.now()

    path = (
        f"{today.year}/"
        f"{today.month:02d}/"
        f"{today.day:02d}/crypto_data.parquet"
    )

    response = client.get_object(
        SILVER_BUCKET,
        path
    )

    parquet_buffer = BytesIO(
        response.read()
    )

    df = pd.read_parquet(
        parquet_buffer
    )

    return df