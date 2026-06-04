import argparse

import polars as pl

from polars_pipeline._utils import c, previous_quarter, report_date_to_stata_tq, report_unique
from polars_pipeline.paths import CLEANED_DIR, PROCESSED_DIR


def run(quarter: str = "2025q1") -> pl.DataFrame:
    prev_quarter = previous_quarter(quarter)
    input_path = PROCESSED_DIR / f"{quarter}.parquet"
    output_path = CLEANED_DIR / f"{prev_quarter}.parquet"

    df = pl.scan_parquet(input_path)

    has_series_id = c("series_id").is_not_null()
    has_series_lei = c("series_lei").is_not_null()
    cik = c("cik").fill_null("")

    df = df.with_columns(
        pl.when(has_series_id & has_series_lei)
        .then(pl.concat_str([cik, pl.lit("_"), c("series_id"), pl.lit("_"), c("series_lei")]))
        .when(has_series_id & ~has_series_lei)
        .then(pl.concat_str([cik, pl.lit("_"), c("series_id"), pl.lit("_notlei")]))
        .when(~has_series_id & has_series_lei)
        .then(pl.concat_str([cik, pl.lit("_notid_"), c("series_lei")]))
        .otherwise(pl.concat_str([cik, pl.lit("_notid_notlei")]))
        .alias("fund_key"),
        c("report_date").dt.date().alias("report_date_day"),
    )

    max_pa = df.group_by("fund_key", "report_date_day").agg(
        c("filing_date")
        .filter(c("sub_type") == "NPORT-P/A")
        .max()
        .alias("max_pa_date")
    )

    df = df.join(max_pa, on=["fund_key", "report_date_day"], how="left")
    report_unique(df, ["accession_number", "holding_id"], "after P/A max-date merge")

    df = (
        df.with_columns(
            (
                (c("sub_type") == "NPORT-P")
                & c("max_pa_date").is_not_null()
                & (c("filing_date") <= c("max_pa_date"))
            )
            .fill_null(False)
            .alias("drop_flag")
        )
        .filter(~c("drop_flag"))
        .with_columns(c("currency_value").cast(pl.Float64, strict=False))
        .filter(c("currency_value").is_not_null() & (c("currency_value") != 0))
        .rename({"quarter": "quarter_reference"})
        .with_columns(report_date_to_stata_tq(c("report_date")).alias("quarter_report"))
        .drop("drop_flag", "report_date_day", "max_pa_date", "sub_type")
    )
    report_unique(df, ["accession_number", "holding_id"], "cleaned quarter")

    cleaned = df.collect()
    cleaned.write_parquet(output_path)
    print(f"{quarter} --> {prev_quarter} cleaned.")
    print(f"Saved to {output_path}")
    return cleaned


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--quarter", default="2025q1")
    args = parser.parse_args()
    run(args.quarter)
