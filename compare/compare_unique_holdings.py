from __future__ import annotations

import sys
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from polars_pipeline._utils import read_dta_polars
from polars_pipeline.paths import EXTRA_DIR, STATA_OUT_DIR


KEYS = ["accession_number", "holding_id"]
NUMERIC_ABS_TOL = 1e-6


def dtype_kind(dtype: pl.DataType) -> str:
    if dtype == pl.String:
        return "string"
    if dtype in (
        pl.Int8,
        pl.Int16,
        pl.Int32,
        pl.Int64,
        pl.UInt8,
        pl.UInt16,
        pl.UInt32,
        pl.UInt64,
        pl.Float32,
        pl.Float64,
    ):
        return "numeric"
    if dtype == pl.Date or isinstance(dtype, pl.Datetime):
        return "date"
    return str(dtype)


def equal_with_nulls(left: pl.Expr, right: pl.Expr) -> pl.Expr:
    return (left == right) | (left.is_null() & right.is_null())


def exact_rate(df: pl.DataFrame, left: str, right: str) -> float:
    return df.select(equal_with_nulls(pl.col(left), pl.col(right)).mean()).item()


def main() -> int:
    failures: list[str] = []
    stata = read_dta_polars(STATA_OUT_DIR / "extra/nport_unique_portfolio_holdings.dta")
    polars_df = pl.read_parquet(EXTRA_DIR / "nport_unique_portfolio_holdings.parquet")

    row_delta = polars_df.height - stata.height
    print("Row counts")
    print(f"  stata_rows: {stata.height}")
    print(f"  polars_rows: {polars_df.height}")
    print(f"  delta: {row_delta}")
    if row_delta != 0:
        failures.append(f"row count delta is {row_delta}")

    stata_cols = set(stata.columns)
    polars_cols = set(polars_df.columns)
    col_diff = sorted(stata_cols.symmetric_difference(polars_cols))
    print("Schema")
    print(f"  column symmetric diff: {col_diff}")
    if col_diff:
        failures.append(f"schema column symmetric diff: {col_diff}")

    common_cols = [col for col in stata.columns if col in polars_cols]
    dtype_diffs = []
    incompatible_dtype_diffs = []
    for col in common_cols:
        stata_dtype = stata.schema[col]
        polars_dtype = polars_df.schema[col]
        if stata_dtype == polars_dtype:
            continue
        dtype_diffs.append(f"{col}: {stata_dtype} -> {polars_dtype}")
        stata_kind = dtype_kind(stata_dtype)
        polars_kind = dtype_kind(polars_dtype)
        if {stata_kind, polars_kind} != {"numeric"}:
            incompatible_dtype_diffs.append(
                f"{col}: {stata_dtype} ({stata_kind}) -> {polars_dtype} ({polars_kind})"
            )
    print(f"  dtype diffs: {dtype_diffs}")
    if incompatible_dtype_diffs:
        failures.extend(f"incompatible dtype diff {x}" for x in incompatible_dtype_diffs)

    print("Key invariant")
    for name, df in (("stata", stata), ("polars", polars_df)):
        unique_count = df.select(pl.struct(KEYS).n_unique()).item()
        is_unique = unique_count == df.height
        print(f"  {name}: unique {tuple(KEYS)}: {is_unique} ({unique_count}/{df.height})")
        if not is_unique:
            failures.append(f"{name} key is not unique")

    stata_compare = stata.select(
        KEYS
        + [
            pl.col(col).alias(f"{col}__stata")
            for col in common_cols
            if col not in KEYS
        ]
    )
    polars_compare = polars_df.select(
        KEYS
        + [
            pl.col(col).alias(f"{col}__polars")
            for col in common_cols
            if col not in KEYS
        ]
    )
    joined = stata_compare.join(polars_compare, on=KEYS, how="inner")
    print("Join")
    print(f"  inner rows: {joined.height}")
    if joined.height != stata.height or joined.height != polars_df.height:
        failures.append(
            f"inner join rows {joined.height} do not match both input row counts"
        )

    print("Column comparisons")
    for col in common_cols:
        if col in KEYS:
            continue
        left = f"{col}__stata"
        right = f"{col}__polars"
        if dtype_kind(stata.schema[col]) == "numeric":
            null_mismatch = joined.select(
                (pl.col(left).is_null() != pl.col(right).is_null()).sum()
            ).item()
            max_abs = joined.select(
                (pl.col(left).cast(pl.Float64) - pl.col(right).cast(pl.Float64))
                .abs()
                .max()
            ).item()
            max_abs = 0.0 if max_abs is None else max_abs
            print(f"  numeric {col}: max_abs_diff={max_abs}, null_mismatch={null_mismatch}")
            if null_mismatch:
                failures.append(f"{col} numeric null mismatch count is {null_mismatch}")
            if max_abs > NUMERIC_ABS_TOL:
                failures.append(f"{col} max abs diff {max_abs} exceeds {NUMERIC_ABS_TOL}")
        else:
            rate = exact_rate(joined, left, right)
            print(f"  exact {col}: exact_match_rate={rate:.12f}")
            if rate < 1.0:
                failures.append(f"{col} exact-match rate is {rate:.12f}")

    if failures:
        print("UNIQUE_HOLDINGS PARITY: FAIL")
        for failure in failures:
            print(f"  - {failure}")
        return 1

    print("UNIQUE_HOLDINGS PARITY: OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
