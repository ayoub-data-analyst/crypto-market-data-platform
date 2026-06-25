from gold.save_gold import save_gold


def build_gold():
    """
    Build the Gold layer and save all dimension
    and fact tables into the Gold bucket.
    """

    save_gold()

    print("Gold layer built successfully")


if __name__ == "__main__":
    build_gold()