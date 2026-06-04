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


def read_dta_polars(path: Path | str) -> pl.DataFrame:
    import pyreadstat

    df, _ = pyreadstat.read_dta(str(path))
    for col in df.columns:
        if str(df[col].dtype) == "str":
            df[col] = df[col].astype(object)
    return pl.from_pandas(df)


def write_dta_polars(df: pl.DataFrame, path: Path | str) -> None:
    import pandas as pd
    import pyreadstat

    pdf = pd.DataFrame({col: df[col].to_numpy() for col in df.columns})
    for col in pdf.columns:
        if str(pdf[col].dtype) == "str":
            pdf[col] = pdf[col].astype(object)
    pyreadstat.write_dta(pdf, str(path), version=15)


def report_unique(df: pl.DataFrame | pl.LazyFrame, keys: list[str], name: str) -> None:
    metrics = df.select(
        pl.len().alias("rows"),
        pl.struct(keys).n_unique().alias("unique_keys"),
    )
    if isinstance(metrics, pl.LazyFrame):
        metrics = metrics.collect()
    rows = metrics["rows"][0]
    key_count = metrics["unique_keys"][0]
    print(f"{name}: rows={rows:,}, unique {tuple(keys)}={key_count:,}")
    assert key_count == rows, f"{name} is not unique on {keys}"


def previous_quarter(quarter_name: str) -> str:
    year = int(quarter_name[:4])
    q = int(quarter_name[5])
    return f"{year - 1}q4" if q == 1 else f"{year}q{q - 1}"


def quarter_to_stata_tq(quarter_name: str) -> int:
    year = int(quarter_name[:4])
    q = int(quarter_name[5])
    return (year - 1960) * 4 + (q - 1)


def report_date_to_stata_tq(expr: pl.Expr) -> pl.Expr:
    return ((expr.dt.year() - 1960) * 4 + (expr.dt.quarter() - 1)).cast(pl.Int32)
