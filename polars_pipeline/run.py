import argparse

import polars as pl

from polars_pipeline import clean_quarter, load_tsvs, masterfile, unique_holdings
from polars_pipeline._utils import c, previous_quarter, read_dta_polars
from polars_pipeline.paths import CLEANED_DIR, EXTRA_DIR, MASTERFILE_DIR, PROCESSED_DIR, STATA_OUT_DIR


# CLI: pass --quarter more than once for multi-quarter runs, e.g.
# uv run python -m polars_pipeline.run --quarter 2024q4 --quarter 2025q1


def _key_unique(df: pl.DataFrame) -> bool:
    return df.select(pl.struct("accession_number", "holding_id").n_unique()).item() == df.height


def verify_step_1(quarter: str) -> None:
    stata = read_dta_polars(STATA_OUT_DIR / f"processed/{quarter}.dta")
    polars_df = pl.read_parquet(PROCESSED_DIR / f"{quarter}.parquet")
    row_delta = polars_df.height - stata.height
    key_unique = _key_unique(polars_df)
    col_delta = set(polars_df.columns).symmetric_difference(stata.columns)
    print("=== STEP 1 VERIFY ===")
    print(f"rows: {polars_df.height}          (stata: {stata.height}, delta: {row_delta})")
    print(f"key: (accession_number, holding_id) unique: {key_unique}")
    print(f"column symmetric diff: {sorted(col_delta)}")
    print("=====================")
    assert polars_df.height == stata.height
    assert set(polars_df.columns) == set(stata.columns)
    assert key_unique


def verify_step_2(quarter: str) -> None:
    prev_quarter = previous_quarter(quarter)
    stata_clean = read_dta_polars(STATA_OUT_DIR / f"cleaned/{prev_quarter}.dta")
    polars_clean = pl.read_parquet(CLEANED_DIR / f"{prev_quarter}.parquet")
    row_delta = polars_clean.height - stata_clean.height
    key_unique = _key_unique(polars_clean)
    col_delta = set(polars_clean.columns).symmetric_difference(stata_clean.columns)
    qvals = polars_clean.select(c("quarter_report").unique().sort()).to_series().to_list()
    print("=== STEP 2 VERIFY ===")
    print(f"rows: {polars_clean.height}          (stata: {stata_clean.height}, delta: {row_delta})")
    print(f"key: (accession_number, holding_id) unique: {key_unique}")
    print(f"column symmetric diff: {sorted(col_delta)}")
    print(f"quarter_report distinct: {qvals}")
    print("=====================")
    assert polars_clean.height == stata_clean.height
    assert set(polars_clean.columns) == set(stata_clean.columns)


def verify_step_3() -> None:
    stata_uniq = read_dta_polars(
        STATA_OUT_DIR / "extra/nport_unique_portfolio_holdings.dta"
    )
    polars_uniq = pl.read_parquet(EXTRA_DIR / "nport_unique_portfolio_holdings.parquet")
    row_delta = polars_uniq.height - stata_uniq.height
    key_unique = _key_unique(polars_uniq)
    col_delta = set(polars_uniq.columns).symmetric_difference(stata_uniq.columns)
    print("=== STEP 3 VERIFY ===")
    print(f"rows: {polars_uniq.height}          (stata: {stata_uniq.height}, delta: {row_delta})")
    print(f"key: (accession_number, holding_id) unique: {key_unique}")
    print(f"column symmetric diff: {sorted(col_delta)}")
    print("=====================")
    assert polars_uniq.height == stata_uniq.height


def verify_step_4(quarter: str) -> None:
    stata_master = read_dta_polars(STATA_OUT_DIR / f"masterfile/{quarter}.dta")
    polars_master = pl.read_parquet(MASTERFILE_DIR / f"{quarter}.parquet")
    row_delta = polars_master.height - stata_master.height
    key_unique = _key_unique(polars_master)
    col_delta = set(polars_master.columns).symmetric_difference(stata_master.columns)
    print("=== STEP 4 VERIFY ===")
    print(f"rows: {polars_master.height}          (stata: {stata_master.height}, delta: {row_delta})")
    print(f"key: (accession_number, holding_id) unique: {key_unique}")
    print(f"column symmetric diff: {sorted(col_delta)}")
    print("=====================")
    assert polars_master.height == stata_master.height
    assert key_unique
    assert not col_delta


def _normalize_quarters(quarters: str | list[str] | None) -> list[str]:
    if quarters is None:
        return ["2025q1"]
    if isinstance(quarters, str):
        return [quarters]
    return quarters


def run(quarters: str | list[str] | None = None) -> None:
    quarters = _normalize_quarters(quarters)

    for quarter in quarters:
        load_tsvs.run(quarter)
        verify_step_1(quarter)

        clean_quarter.run(quarter)
        verify_step_2(quarter)

    unique_holdings.run()
    verify_step_3()

    for quarter in quarters:
        masterfile.run(quarter)
        verify_step_4(quarter)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--quarter", action="append", dest="quarters")
    args = parser.parse_args()
    run(args.quarters)
