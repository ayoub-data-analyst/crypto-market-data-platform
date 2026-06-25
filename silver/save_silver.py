from io import BytesIO
from datetime import datetime
import logging 
from silver.transform import transform
from utils.minio_client import client
from utils.config import SILVER_BUCKET

def save_silver():

    df = transform()

    today = datetime.now()

    path = (
        f"{today.year}/"
        f"{today.month:02d}/"
        f"{today.day:02d}/crypto_data.parquet"
    )

    parquet_buffer = BytesIO()

    df.to_parquet(
    parquet_buffer,
    index=False
    )

    parquet_buffer.seek(0)

    client.put_object(
    bucket_name=SILVER_BUCKET,
    object_name=path,
    data=parquet_buffer,
    length=parquet_buffer.getbuffer().nbytes,
    content_type="application/octet-stream"
    )

    print("Silver layer saved successfully")
    
if __name__ == "__main__":
    save_silver()