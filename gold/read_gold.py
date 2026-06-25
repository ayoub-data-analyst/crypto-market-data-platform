from io import BytesIO

import pandas as pd

from utils.minio_client import client
from utils.config import GOLD_BUCKET


def read_gold(file_name):

    response = client.get_object(
        bucket_name=GOLD_BUCKET,
        object_name=file_name
    )

    buffer = BytesIO(
        response.read()
    )

    df = pd.read_parquet(buffer)

    return df