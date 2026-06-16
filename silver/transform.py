import pandas as pd

from silver.read_bronze import read_bronze

def transform():

    df = read_bronze()

    columns_to_keep = [
        "id",
        "symbol",
        "name",
        "market_cap_rank",
        "current_price",
        "high_24h",
        "low_24h",
        "total_volume",
        "market_cap",
        "price_change_24h",
        "price_change_percentage_24h",
        "last_updated"
    ]

    df = df[columns_to_keep]


    df["last_updated"] = pd.to_datetime(
        df["last_updated"]
    )

    df = df.dropna()

    return df