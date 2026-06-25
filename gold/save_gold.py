from io import BytesIO

from utils.minio_client import client
from utils.config import GOLD_BUCKET

from gold.build_dim_crypto import build_dim_crypto
from gold.build_dim_date import build_dim_date
from gold.build_fact_crypto_market import build_fact_crypto_market


def upload_parquet(df, object_name):

    buffer = BytesIO()

    df.to_parquet(
        buffer,
        index=False
    )

    buffer.seek(0)

    client.put_object(
        bucket_name=GOLD_BUCKET,
        object_name=object_name,
        data=buffer,
        length=buffer.getbuffer().nbytes,
        content_type="application/octet-stream"
    )


def save_gold():

    upload_parquet(
        build_dim_crypto(),
        "dim_crypto.parquet"
    )

    upload_parquet(
        build_dim_date(),
        "dim_date.parquet"
    )

    upload_parquet(
        build_fact_crypto_market(),
        "fact_crypto_market.parquet"
    )

    print("Gold layer saved successfully")


if __name__ == "__main__":
    save_gold()