from gold.read_silver import read_silver


def build_dim_date():

    df = read_silver()

    dim_date = df[["last_updated"]].copy()

    dim_date["date"] = dim_date["last_updated"].dt.date
    dim_date["year"] = dim_date["last_updated"].dt.year
    dim_date["month"] = dim_date["last_updated"].dt.month
    dim_date["week"] = dim_date["last_updated"].dt.isocalendar().week
    dim_date["day"] = dim_date["last_updated"].dt.day

    dim_date = dim_date[
        [
            "date",
            "year",
            "month",
            "week",
            "day"
        ]
    ].drop_duplicates()

    dim_date.insert(
        0,
        "date_key",
        range(1, len(dim_date) + 1)
    )

    return dim_date


if __name__ == "__main__":

    dim_date = build_dim_date()

    print(dim_date)

    print(dim_date.shape)