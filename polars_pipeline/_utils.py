import polars as pl


c = pl.col

NA_VALUES = [
    "#N/A",
    "#N/A N/A",
    "#NA",
    "-1.#IND",
    "-1.#QNAN",
    "-NaN",
    "-nan",
    "1.#IND",
    "1.#QNAN",
    "<NA>",
    "NULL",
    "NaN",
    "nan",
    "n/a",
    "null",
    "N/A",
    "",
    "XXX",
]


def report_unique(df: pl.DataFrame, keys: list[str], name: str) -> None:
    key_count = df.select(pl.struct(keys).n_unique()).item()
    print(f"{name}: rows={df.height:,}, unique {tuple(keys)}={key_count:,}")
    assert key_count == df.height, f"{name} is not unique on {keys}"
