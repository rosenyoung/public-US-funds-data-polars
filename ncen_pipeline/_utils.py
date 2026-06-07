from pathlib import Path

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

NA_VALUES_PANDAS_DEFAULT = [
    *NA_VALUES,
    "NA",
    "None",
]


def ensure_dir(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    return path
