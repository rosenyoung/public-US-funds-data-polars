from pathlib import Path
import re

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


def write_dta_polars(df: pl.DataFrame, path: Path | str) -> dict[str, str]:
    import pandas as pd
    import pyreadstat

    renamed = _stata_column_names(df.columns)
    data = {}
    for column, dtype in zip(df.columns, df.dtypes):
        series = df[column]
        if dtype == pl.Boolean:
            data[renamed[column]] = series.cast(pl.Int8).to_numpy()
        elif dtype in (pl.UInt8, pl.UInt16, pl.UInt32, pl.UInt64):
            data[renamed[column]] = series.cast(pl.Int64).to_numpy()
        else:
            data[renamed[column]] = series.to_numpy()
    pdf = pd.DataFrame(data)
    for col in pdf.columns:
        if str(pdf[col].dtype) == "str":
            pdf[col] = pdf[col].astype(object)
    labels = {renamed[column]: column for column in df.columns}
    pyreadstat.write_dta(pdf, str(path), column_labels=labels, version=15)
    return renamed


def _stata_column_names(columns: list[str]) -> dict[str, str]:
    names: dict[str, str] = {}
    used: set[str] = set()
    for column in columns:
        base = re.sub(r"[^A-Za-z0-9_]", "_", column.lower())
        if not base or not re.match(r"^[A-Za-z_]", base):
            base = f"v_{base}"
        base = re.sub(r"_+", "_", base).strip("_") or "v"
        candidate = base[:32]
        suffix = 1
        while candidate in used:
            suffix_text = f"_{suffix}"
            candidate = f"{base[: 32 - len(suffix_text)]}{suffix_text}"
            suffix += 1
        names[column] = candidate
        used.add(candidate)
    return names
