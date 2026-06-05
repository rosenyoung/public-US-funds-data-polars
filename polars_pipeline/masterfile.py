import argparse

import polars as pl

from polars_pipeline._utils import c, quarter_to_stata_tq, report_unique, write_dta_polars
from polars_pipeline.paths import CLEANED_DIR, EXTRA_DIR, MASTERFILE_DIR


def run(quarter: str = "2025q1", write_dta: bool = True) -> pl.DataFrame:
    quarter_tq = quarter_to_stata_tq(quarter)
    holdings_path = EXTRA_DIR / "nport_unique_portfolio_holdings.parquet"
    parquet_path = MASTERFILE_DIR / f"{quarter}.parquet"
    dta_path = MASTERFILE_DIR / f"{quarter}.dta"

    master = (
        pl.read_parquet(holdings_path)
        .filter(c("quarter_report") == quarter_tq)
        .sort("accession_number", "holding_id")
    )
    report_unique(master, ["accession_number", "holding_id"], "master seed")

    ref_quarters = (
        master.select("quarter_reference")
        .unique()
        .sort("quarter_reference")
        .to_series()
        .to_list()
    )
    print(f"Quarter references needed: {' '.join(ref_quarters)}")

    payload_order: list[str] = []
    for qref in ref_quarters:
        cleaned_path = CLEANED_DIR / f"{qref}.parquet"
        if not cleaned_path.exists():
            raise FileNotFoundError(
                f"Missing cleaned file for quarter_reference {qref}: {cleaned_path}. "
                "Run the pipeline for that quarter first."
            )

        print(f"Merging with quarter_reference: {qref}")
        cleaned = pl.read_parquet(cleaned_path)
        report_unique(cleaned, ["accession_number", "holding_id"], f"cleaned {qref}")

        cleaned = cleaned.drop("quarter_reference", "quarter_report").with_columns(
            pl.lit(True).alias("_using_match")
        )
        for col in cleaned.columns:
            if col not in (
                "accession_number",
                "holding_id",
                "currency_value",
                "_using_match",
            ) and col not in payload_order:
                payload_order.append(col)

        overlap = [
            col
            for col in cleaned.columns
            if col in master.columns and col not in ("accession_number", "holding_id")
        ]
        joined = master.join(
            cleaned, on=["accession_number", "holding_id"], how="left", suffix="_using"
        )

        matched = joined.filter(c("_using_match").is_not_null()).height
        unmatched_master = joined.filter(c("_using_match").is_null()).height
        print(f"  - Matched: {matched:,}, Unmatched from master: {unmatched_master:,}")

        for col in overlap:
            joined = joined.with_columns(
                pl.coalesce([c(col), c(f"{col}_using")]).alias(col)
            ).drop(f"{col}_using")

        master = joined.drop("_using_match")
        report_unique(master, ["accession_number", "holding_id"], f"after {qref} merge")

    master = master.with_columns(
        (
            (c("quarter_reference").str.slice(0, 4).cast(pl.Int32) - 1960) * 4
            + (c("quarter_reference").str.slice(5, 1).cast(pl.Int32) - 1)
        )
        .cast(pl.Int32)
        .alias("quarter_reference")
    )

    final_order = [
        "accession_number",
        "holding_id",
        "currency_value",
        "quarter_report",
    ]
    final_order.extend(col for col in payload_order if col in master.columns)
    final_order.append("quarter_reference")
    final_order.extend(col for col in master.columns if col not in final_order)
    master = master.select(final_order)

    master.write_parquet(parquet_path)
    print(f"Saved to {parquet_path}")
    if write_dta:
        write_dta_polars(master, dta_path)
        print(f"Saved to {dta_path}")
    else:
        print("Skipped Stata .dta export (--no-dta).")
    return master


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--quarter", default="2025q1")
    parser.add_argument("--no-dta", action="store_true")
    args = parser.parse_args()
    run(args.quarter, write_dta=not args.no_dta)
