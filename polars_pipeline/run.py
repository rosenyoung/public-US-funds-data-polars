import argparse
import time

import polars as pl

from polars_pipeline import clean_quarter, load_tsvs, masterfile, unique_holdings
from polars_pipeline._utils import c, previous_quarter, read_dta_polars
from polars_pipeline.paths import CLEANED_DIR, EXTRA_DIR, MASTERFILE_DIR, PROCESSED_DIR, STATA_OUT_DIR


# CLI: pass --quarter more than once for multi-quarter runs, e.g.
# uv run python -m polars_pipeline.run --quarter 2024q4 --quarter 2025q1


def _key_unique(df: pl.DataFrame) -> bool:
    return df.select(pl.struct("accession_number", "holding_id").n_unique()).item() == df.height


def verify_step_1(quarter: str, verify: bool = True) -> None:
    polars_df = pl.read_parquet(PROCESSED_DIR / f"{quarter}.parquet")
    key_unique = _key_unique(polars_df)
    print("=== STEP 1 VERIFY ===")
    if verify:
        stata = read_dta_polars(STATA_OUT_DIR / f"processed/{quarter}.dta")
        row_delta = polars_df.height - stata.height
        col_delta = set(polars_df.columns).symmetric_difference(stata.columns)
        print(f"rows: {polars_df.height}          (stata: {stata.height}, delta: {row_delta})")
        print(f"key: (accession_number, holding_id) unique: {key_unique}")
        print(f"column symmetric diff: {sorted(col_delta)}")
        assert polars_df.height == stata.height
        assert set(polars_df.columns) == set(stata.columns)
    else:
        print(f"rows: {polars_df.height}          (stata: skipped)")
        print(f"key: (accession_number, holding_id) unique: {key_unique}")
    print("=====================")
    assert key_unique


def verify_step_2(quarter: str, verify: bool = True) -> None:
    prev_quarter = previous_quarter(quarter)
    polars_clean = pl.read_parquet(CLEANED_DIR / f"{prev_quarter}.parquet")
    key_unique = _key_unique(polars_clean)
    qvals = polars_clean.select(c("quarter_report").unique().sort()).to_series().to_list()
    print("=== STEP 2 VERIFY ===")
    if verify:
        stata_clean = read_dta_polars(STATA_OUT_DIR / f"cleaned/{prev_quarter}.dta")
        row_delta = polars_clean.height - stata_clean.height
        col_delta = set(polars_clean.columns).symmetric_difference(stata_clean.columns)
        print(f"rows: {polars_clean.height}          (stata: {stata_clean.height}, delta: {row_delta})")
        print(f"key: (accession_number, holding_id) unique: {key_unique}")
        print(f"column symmetric diff: {sorted(col_delta)}")
        print(f"quarter_report distinct: {qvals}")
        assert polars_clean.height == stata_clean.height
        assert set(polars_clean.columns) == set(stata_clean.columns)
    else:
        print(f"rows: {polars_clean.height}          (stata: skipped)")
        print(f"key: (accession_number, holding_id) unique: {key_unique}")
        print(f"quarter_report distinct: {qvals}")
    print("=====================")


def verify_step_3(verify: bool = True) -> None:
    polars_uniq = pl.read_parquet(EXTRA_DIR / "nport_unique_portfolio_holdings.parquet")
    key_unique = _key_unique(polars_uniq)
    print("=== STEP 3 VERIFY ===")
    if verify:
        stata_uniq = read_dta_polars(
            STATA_OUT_DIR / "extra/nport_unique_portfolio_holdings.dta"
        )
        row_delta = polars_uniq.height - stata_uniq.height
        col_delta = set(polars_uniq.columns).symmetric_difference(stata_uniq.columns)
        print(f"rows: {polars_uniq.height}          (stata: {stata_uniq.height}, delta: {row_delta})")
        print(f"key: (accession_number, holding_id) unique: {key_unique}")
        print(f"column symmetric diff: {sorted(col_delta)}")
        assert polars_uniq.height == stata_uniq.height
    else:
        print(f"rows: {polars_uniq.height}          (stata: skipped)")
        print(f"key: (accession_number, holding_id) unique: {key_unique}")
    print("=====================")


def verify_step_4(quarter: str, verify: bool = True) -> None:
    polars_master = pl.read_parquet(MASTERFILE_DIR / f"{quarter}.parquet")
    key_unique = _key_unique(polars_master)
    print("=== STEP 4 VERIFY ===")
    if verify:
        stata_master = read_dta_polars(STATA_OUT_DIR / f"masterfile/{quarter}.dta")
        row_delta = polars_master.height - stata_master.height
        col_delta = set(polars_master.columns).symmetric_difference(stata_master.columns)
        print(f"rows: {polars_master.height}          (stata: {stata_master.height}, delta: {row_delta})")
        print(f"key: (accession_number, holding_id) unique: {key_unique}")
        print(f"column symmetric diff: {sorted(col_delta)}")
        assert polars_master.height == stata_master.height
        assert not col_delta
    else:
        print(f"rows: {polars_master.height}          (stata: skipped)")
        print(f"key: (accession_number, holding_id) unique: {key_unique}")
    print("=====================")
    assert key_unique


def _normalize_quarters(quarters: str | list[str] | None) -> list[str]:
    if quarters is None:
        return ["2025q1"]
    if isinstance(quarters, str):
        return [quarters]
    return quarters


def _run_timed(timings: list[tuple[str, str | None, float]], name: str, quarter: str | None, func) -> None:
    started = time.perf_counter()
    func()
    timings.append((name, quarter, time.perf_counter() - started))


def _print_timings(timings: list[tuple[str, str | None, float]]) -> None:
    print("=== TIMING ===")
    for name, quarter, elapsed in timings:
        if quarter is None:
            print(f"{name}: {elapsed:.1f}s")
        else:
            print(f"{name:<14} {quarter}: {elapsed:.1f}s")
    print(f"TOTAL: {sum(elapsed for _, _, elapsed in timings):.1f}s")


def run(
    quarters: str | list[str] | None = None,
    timing: bool = False,
    verify: bool = True,
    write_dta: bool = True,
) -> None:
    quarters = _normalize_quarters(quarters)
    timings: list[tuple[str, str | None, float]] = []

    for quarter in quarters:
        if timing:
            _run_timed(timings, "load_tsvs", quarter, lambda q=quarter: load_tsvs.run(q))
        else:
            load_tsvs.run(quarter)
        verify_step_1(quarter, verify=verify)

        if timing:
            _run_timed(
                timings,
                "clean_quarter",
                quarter,
                lambda q=quarter: clean_quarter.run(q),
            )
        else:
            clean_quarter.run(quarter)
        verify_step_2(quarter, verify=verify)

    if timing:
        _run_timed(timings, "unique_holdings", None, unique_holdings.run)
    else:
        unique_holdings.run()
    verify_step_3(verify=verify)

    for quarter in quarters:
        if timing:
            _run_timed(
                timings,
                "masterfile",
                quarter,
                lambda q=quarter: masterfile.run(q, write_dta=write_dta),
            )
        else:
            masterfile.run(quarter, write_dta=write_dta)
        verify_step_4(quarter, verify=verify)

    if timing:
        _print_timings(timings)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--quarter", action="append", dest="quarters")
    parser.add_argument("--timing", action="store_true")
    parser.add_argument("--no-verify", action="store_true")
    parser.add_argument("--no-dta", action="store_true")
    args = parser.parse_args()
    run(
        args.quarters,
        timing=args.timing,
        verify=not args.no_verify,
        write_dta=not args.no_dta,
    )
