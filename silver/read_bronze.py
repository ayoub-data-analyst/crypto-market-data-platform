import json
import pandas as pd
from datetime import datetime

from utils.minio_client import client
from utils.config import BRONZE_BUCKET

def read_bronze():

    today = datetime.now()

    path = (
        f"{today.year}/"
        f"{today.month:02d}/"
        f"{today.day:02d}/raw.json"
    )

    response = client.get_object(
        BRONZE_BUCKET,
        path
    )

    json_data = json.loads(
        response.read().decode("utf-8")
    )

    df = pd.DataFrame(json_data)

    return df