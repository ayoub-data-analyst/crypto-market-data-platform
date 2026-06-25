from snowflake.connection import get_connection
from snowflake.connector.pandas_tools import write_pandas

from utils.config import (
    SNOWFLAKE_DATABASE,
    SNOWFLAKE_SCHEMA
)

from gold.read_gold import read_gold


def load_table(conn, table_name, file_name):

    df = read_gold(file_name)

    # Make DataFrame columns match Snowflake table columns
    df.columns = [col.upper() for col in df.columns]

    success, nchunks, nrows, _ = write_pandas(
        conn=conn,
        df=df,
        table_name=table_name,
        quote_identifiers=False
    )

    if success:
        print(f"{table_name}: {nrows} rows loaded")
    else:
        print(f"Failed loading {table_name}")


def load_data():

    conn = get_connection()

    cursor = conn.cursor()

    try:

        cursor.execute(
            f"USE DATABASE {SNOWFLAKE_DATABASE}"
        )

        cursor.execute(
            f"USE SCHEMA {SNOWFLAKE_SCHEMA}"
        )

        load_table(
            conn,
            "DIM_CRYPTO",
            "dim_crypto.parquet"
        )

        load_table(
            conn,
            "DIM_DATE",
            "dim_date.parquet"
        )

        load_table(
            conn,
            "FACT_CRYPTO_MARKET",
            "fact_crypto_market.parquet"
        )

        print("\nAll tables loaded successfully!")

    finally:

        cursor.close()
        conn.close()


if __name__ == "__main__":

    load_data()