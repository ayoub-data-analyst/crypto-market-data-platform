from gold.read_silver import read_silver

def build_dim_crypto():

    df = read_silver()

    dim_crypto = df[
        [
            "id",
            "symbol",
            "name",
            "market_cap_rank"
        ]
    ].drop_duplicates()

    dim_crypto.insert(
        0,
        "crypto_key",
        range(1, len(dim_crypto) + 1)
    )

    return dim_crypto


if __name__ == "__main__":

    dim_crypto = build_dim_crypto()

    print(dim_crypto.head())

    print(dim_crypto.shape)