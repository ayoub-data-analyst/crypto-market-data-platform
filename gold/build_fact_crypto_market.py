from gold.read_silver import read_silver
from gold.build_dim_crypto import build_dim_crypto
from gold.build_dim_date import build_dim_date


def build_fact_crypto_market():

    df = read_silver()

    dim_crypto = build_dim_crypto()

    dim_date = build_dim_date()

    # Merge مع dim_crypto
    fact = df.merge(
        dim_crypto,
        on=[
            "id",
            "symbol",
            "name",
            "market_cap_rank"
        ],
        how="left"
    )

    # لأن عندنا تاريخ واحد فقط
    fact["date_key"] = dim_date.loc[0, "date_key"]

    fact = fact[
        [
            "crypto_key",
            "date_key",
            "current_price",
            "market_cap",
            "total_volume",
            "high_24h",
            "low_24h",
            "price_change_24h",
            "price_change_percentage_24h"
        ]
    ]

    return fact


if __name__ == "__main__":

    fact = build_fact_crypto_market()

    print(fact.head())

    print(fact.shape)