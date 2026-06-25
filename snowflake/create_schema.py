from snowflake.connection import get_connection
from utils.config import (
    SNOWFLAKE_DATABASE,
    SNOWFLAKE_SCHEMA
)


def create_schema():

    conn = get_connection()

    cursor = conn.cursor()

    try:

        # ------------------------
        # DATABASE
        # ------------------------

        cursor.execute(
            f"CREATE DATABASE IF NOT EXISTS {SNOWFLAKE_DATABASE}"
        )

        cursor.execute(
            f"USE DATABASE {SNOWFLAKE_DATABASE}"
        )

        # ------------------------
        # SCHEMA
        # ------------------------

        cursor.execute(
            f"CREATE SCHEMA IF NOT EXISTS {SNOWFLAKE_SCHEMA}"
        )

        cursor.execute(
            f"USE SCHEMA {SNOWFLAKE_SCHEMA}"
        )

        # ------------------------
        # DIM_CRYPTO
        # ------------------------

        cursor.execute("""
        CREATE TABLE IF NOT EXISTS DIM_CRYPTO (

            CRYPTO_KEY INTEGER PRIMARY KEY,

            ID STRING,

            SYMBOL STRING,

            NAME STRING,

            MARKET_CAP_RANK INTEGER

        )
        """)

        # ------------------------
        # DIM_DATE
        # ------------------------

        cursor.execute("""
        CREATE TABLE IF NOT EXISTS DIM_DATE (

            DATE_KEY INTEGER PRIMARY KEY,

            DATE DATE,

            YEAR INTEGER,

            MONTH INTEGER,

            WEEK INTEGER,

            DAY INTEGER

        )
        """)

        # ------------------------
        # FACT TABLE
        # ------------------------

        cursor.execute("""
        CREATE TABLE IF NOT EXISTS FACT_CRYPTO_MARKET (

            CRYPTO_KEY INTEGER,

            DATE_KEY INTEGER,

            CURRENT_PRICE FLOAT,

            MARKET_CAP FLOAT,

            TOTAL_VOLUME FLOAT,

            HIGH_24H FLOAT,

            LOW_24H FLOAT,

            PRICE_CHANGE_24H FLOAT,

            PRICE_CHANGE_PERCENTAGE_24H FLOAT,

            CONSTRAINT FK_CRYPTO
                FOREIGN KEY (CRYPTO_KEY)
                REFERENCES DIM_CRYPTO(CRYPTO_KEY),

            CONSTRAINT FK_DATE
                FOREIGN KEY (DATE_KEY)
                REFERENCES DIM_DATE(DATE_KEY)

        )
        """)

        print("Schema created successfully.")

    finally:

        cursor.close()

        conn.close()


if __name__ == "__main__":

    create_schema()