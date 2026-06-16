import sys
from pathlib import Path

sys.path.append(str(Path(__file__).resolve().parents[2]))


import json
from io import BytesIO
from datetime import datetime

from bronze.ingestion.coingecko_client import fetch_crypto_data
from utils.minio_client import client
from utils.config import BRONZE_BUCKET

data = fetch_crypto_data()

today = datetime.now()

path = (
    f"{today.year}/"
    f"{today.month:02d}/"
    f"{today.day:02d}/raw.json"
)

json_bytes = json.dumps(
    data,
    indent=4
).encode("utf-8")

client.put_object(
    bucket_name=BRONZE_BUCKET,
    object_name=path,
    data=BytesIO(json_bytes),
    length=len(json_bytes),
    content_type="application/json"
)

print("Bronze ingestion completed")