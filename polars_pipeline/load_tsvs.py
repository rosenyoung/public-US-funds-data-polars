import argparse

import polars as pl

from polars_pipeline._utils import (
    NA_VALUES,
    NA_VALUES_PANDAS_DEFAULT,
    c,
    previous_quarter,
    report_unique,
)
from polars_pipeline.paths import PROCESSED_DIR, RAW_DIR


WARN_REJECTION_RATE = 0.05
ABORT_REJECTION_RATE = 0.50


def _check_validation_rejection_rates(df: pl.LazyFrame) -> None:
    rules = [
        (
            "IDENTIFIER_ISIN",
            c("IDENTIFIER_ISIN").str.to_uppercase().str.contains(r"^[A-Z0-9]{12}$"),
        ),
        ("ISSUER_CUSIP", c("ISSUER_CUSIP").str.contains(r"^[A-Za-z0-9]{9}$")),
        ("LEI", c("LEI").str.to_uppercase().str.contains(r"^[A-Z0-9]{20}$")),
        (
            "INVESTMENT_COUNTRY",
            c("INVESTMENT_COUNTRY").str.to_uppercase().str.contains(r"^[A-Z]{2}$"),
        ),
        (
            "CURRENCY_CODE",
            c("CURRENCY_CODE").str.to_uppercase().str.contains(r"^[A-Z]{3}$"),
        ),
    ]
    metrics = []
    for column, is_valid in rules:
        has_value = c(column).is_not_null()
        rejected = has_value & ~is_valid.fill_null(False)
        metrics.extend(
            [
                has_value.sum().alias(f"{column}__total"),
                rejected.sum().alias(f"{column}__rejected"),
            ]
        )

    summary = df.select(metrics).collect().row(0, named=True)
    for column, _ in rules:
        total = summary[f"{column}__total"]
        rejected = summary[f"{column}__rejected"]
        rate = rejected / total if total else 0.0
        if rate > WARN_REJECTION_RATE:
            print(
                f"WARN: {column} validation rejected {rejected:,}/{total:,} "
                f"values ({rate:.1%})"
            )
        if rate > ABORT_REJECTION_RATE:
            raise ValueError(
                f"{column} validation rejection rate {rate:.1%} exceeds "
                f"{ABORT_REJECTION_RATE:.0%}"
            )


def run(quarter: str = "2025q1") -> pl.DataFrame:
    data_dir = RAW_DIR / quarter
    actual_quarter = previous_quarter(quarter)
    output_path = PROCESSED_DIR / f"{quarter}.parquet"

    print(f"Processing {quarter} (data for {actual_quarter}) ...")

    holdings = pl.scan_csv(
        data_dir / "FUND_REPORTED_HOLDING.tsv",
        separator="\t",
        null_values=NA_VALUES,
        infer_schema_length=0,
    )
    report_unique(holdings, ["ACCESSION_NUMBER", "HOLDING_ID"], "raw holdings")
    holdings_rows = holdings.select(pl.len()).collect().item()

    submission = (
        pl.scan_csv(
            data_dir / "SUBMISSION.tsv",
            separator="\t",
            null_values=NA_VALUES_PANDAS_DEFAULT,
            infer_schema_length=0,
        )
        .select(
            "ACCESSION_NUMBER",
            "FILING_DATE",
            "SUB_TYPE",
            "REPORT_ENDING_PERIOD",
            "REPORT_DATE",
        )
        .with_columns(
            c("FILING_DATE").str.strptime(pl.Datetime("us"), "%d-%b-%Y", strict=False),
            c("REPORT_ENDING_PERIOD").str.strptime(
                pl.Datetime("us"), "%d-%b-%Y", strict=False
            ),
            c("REPORT_DATE").str.strptime(pl.Datetime("us"), "%d-%b-%Y", strict=False),
        )
    )
    report_unique(submission, ["ACCESSION_NUMBER"], "submission")

    identifiers_raw = (
        pl.scan_csv(
            data_dir / "IDENTIFIERS.tsv",
            separator="\t",
            null_values=NA_VALUES_PANDAS_DEFAULT,
            infer_schema_length=0,
        )
        .with_row_index("_row_nr")
        .sort("HOLDING_ID", "_row_nr")
    )

    duplicate_isin = (
        identifiers_raw.group_by("HOLDING_ID")
        .agg(c("IDENTIFIER_ISIN").drop_nulls().n_unique().alias("_isin_n_unique"))
        .filter(c("_isin_n_unique") > 1)
        .limit(10)
        .collect()
    )
    if duplicate_isin.height:
        raise ValueError(
            "Multiple different IDENTIFIER_ISIN values found: "
            f"{duplicate_isin.to_dicts()}"
        )

    identifiers_basic = identifiers_raw.group_by("HOLDING_ID").agg(
        c("IDENTIFIER_ISIN").drop_nulls().first().alias("IDENTIFIER_ISIN"),
        c("IDENTIFIER_TICKER").drop_nulls().first().alias("IDENTIFIER_TICKER"),
    )

    identifiers_other = (
        identifiers_raw.filter(c("OTHER_IDENTIFIER").is_not_null())
        .with_columns(
            pl.when(c("OTHER_IDENTIFIER_DESC").str.contains(r"(?i)cusip"))
            .then(pl.lit(1))
            .when(c("OTHER_IDENTIFIER_DESC").str.contains(r"(?i)isin"))
            .then(pl.lit(2))
            .when(c("OTHER_IDENTIFIER_DESC").str.contains(r"(?i)sedol"))
            .then(pl.lit(3))
            .otherwise(pl.lit(4))
            .alias("_other_priority")
        )
        .sort("HOLDING_ID", "_other_priority", "_row_nr")
        .group_by("HOLDING_ID")
        .agg(
            c("OTHER_IDENTIFIER").first().alias("OTHER_IDENTIFIER"),
            c("OTHER_IDENTIFIER_DESC").first().alias("OTHER_IDENTIFIER_DESC"),
        )
    )

    identifiers = identifiers_basic.join(
        identifiers_other, on="HOLDING_ID", how="left"
    )
    report_unique(identifiers, ["HOLDING_ID"], "identifiers")

    df = holdings.join(submission, on="ACCESSION_NUMBER", how="left")
    merge_rows = df.select(pl.len()).collect().item()
    assert merge_rows == holdings_rows, ("submission merge row count", merge_rows, holdings_rows)
    report_unique(df, ["ACCESSION_NUMBER", "HOLDING_ID"], "after submission merge")

    df = df.join(identifiers, on="HOLDING_ID", how="left")
    merge_rows = df.select(pl.len()).collect().item()
    assert merge_rows == holdings_rows, ("identifiers merge row count", merge_rows, holdings_rows)
    report_unique(df, ["ACCESSION_NUMBER", "HOLDING_ID"], "after identifiers merge")
    df = df.with_columns(
        pl.when(c("INVESTMENT_COUNTRY") == "XX")
        .then(None)
        .otherwise(c("INVESTMENT_COUNTRY"))
        .alias("INVESTMENT_COUNTRY")
    )

    fund_info = (
        pl.scan_csv(
            data_dir / "FUND_REPORTED_INFO.tsv",
            separator="\t",
            null_values=NA_VALUES_PANDAS_DEFAULT,
            infer_schema_length=0,
        )
        .select(
            "ACCESSION_NUMBER",
            "SERIES_NAME",
            "SERIES_ID",
            "SERIES_LEI",
            "TOTAL_ASSETS",
            "NET_ASSETS",
        )
    )
    report_unique(fund_info, ["ACCESSION_NUMBER"], "fund info")
    df = df.join(fund_info, on="ACCESSION_NUMBER", how="left")
    merge_rows = df.select(pl.len()).collect().item()
    assert merge_rows == holdings_rows, ("fund info merge row count", merge_rows, holdings_rows)
    report_unique(df, ["ACCESSION_NUMBER", "HOLDING_ID"], "after fund info merge")

    registrant = (
        pl.scan_csv(
            data_dir / "REGISTRANT.tsv",
            separator="\t",
            null_values=NA_VALUES_PANDAS_DEFAULT,
            infer_schema_length=0,
        )
        .select("ACCESSION_NUMBER", "CIK", "REGISTRANT_NAME", "FILE_NUM", "LEI")
    )
    report_unique(registrant, ["ACCESSION_NUMBER"], "registrant")
    df = df.join(registrant, on="ACCESSION_NUMBER", how="left")
    merge_rows = df.select(pl.len()).collect().item()
    assert merge_rows == holdings_rows, ("registrant merge row count", merge_rows, holdings_rows)
    report_unique(df, ["ACCESSION_NUMBER", "HOLDING_ID"], "after registrant merge")

    _check_validation_rejection_rates(df)

    df = df.with_columns(
        pl.lit(actual_quarter).alias("QUARTER"),
        pl.when(
            c("IDENTIFIER_ISIN").is_null()
            | c("IDENTIFIER_ISIN").str.to_uppercase().str.contains(r"^[A-Z0-9]{12}$")
        )
        .then(c("IDENTIFIER_ISIN").str.to_uppercase())
        .otherwise(None)
        .alias("IDENTIFIER_ISIN"),
        pl.when(c("ISSUER_CUSIP").is_null() | c("ISSUER_CUSIP").str.contains(r"^[A-Za-z0-9]{9}$"))
        .then(c("ISSUER_CUSIP"))
        .otherwise(None)
        .alias("ISSUER_CUSIP"),
        pl.when(
            c("LEI").is_null()
            | c("LEI").str.to_uppercase().str.contains(r"^[A-Z0-9]{20}$")
        )
        .then(c("LEI").str.to_uppercase())
        .otherwise(None)
        .alias("LEI"),
        pl.when(
            c("INVESTMENT_COUNTRY").is_null()
            | c("INVESTMENT_COUNTRY").str.to_uppercase().str.contains(r"^[A-Z]{2}$")
        )
        .then(c("INVESTMENT_COUNTRY").str.to_uppercase())
        .otherwise(None)
        .alias("INVESTMENT_COUNTRY"),
        pl.when(
            c("CURRENCY_CODE").is_null()
            | c("CURRENCY_CODE").str.to_uppercase().str.contains(r"^[A-Z]{3}$")
        )
        .then(c("CURRENCY_CODE").str.to_uppercase())
        .otherwise(None)
        .alias("CURRENCY_CODE"),
        c("ISSUER_NAME")
        .str.normalize("NFD")
        .str.replace_all(r"\p{M}", "")
        .str.to_uppercase()
        .str.replace_all(r"[^\w\s]", "")
        .str.replace_all(r"\s+", " ")
        .str.strip_chars()
        .alias("ISSUER_NAME"),
        c("ISSUER_TITLE")
        .str.normalize("NFD")
        .str.replace_all(r"\p{M}", "")
        .str.to_uppercase()
        .str.replace_all(r"[^\w\s]", "")
        .str.replace_all(r"\s+", " ")
        .str.strip_chars()
        .alias("ISSUER_TITLE"),
    )

    df = df.rename({name: name.lower() for name in df.collect_schema().names()})
    processed = df.collect()
    processed.write_parquet(output_path)
    print(f"Saved to {output_path}")
    return processed


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--quarter", default="2025q1")
    args = parser.parse_args()
    run(args.quarter)
