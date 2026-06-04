import polars as pl

from polars_pipeline._utils import c, report_unique
from polars_pipeline.paths import CLEANED_DIR, EXTRA_DIR


def run() -> pl.DataFrame:
    cleaned = pl.scan_parquet(str(CLEANED_DIR / "*.parquet")).with_columns(
        c("report_date").dt.date().alias("report_date_day")
    )

    latest_reports = (
        cleaned.select("fund_key", "report_date_day", "filing_date")
        .sort("fund_key", "report_date_day", "filing_date")
        .unique(subset=["fund_key", "report_date_day"], keep="last")
        .rename({"filing_date": "latest_filing_date"})
    )
    report_unique(latest_reports, ["fund_key", "report_date_day"], "latest filing map")

    latest = cleaned.join(
        latest_reports, on=["fund_key", "report_date_day"], how="left"
    )
    report_unique(latest, ["accession_number", "holding_id"], "after latest filing merge")

    latest = (
        latest.with_columns((c("filing_date") == c("latest_filing_date")).alias("keep_flag"))
        .filter(c("keep_flag"))
        .drop("latest_filing_date", "keep_flag")
    )
    report_unique(latest, ["accession_number", "holding_id"], "latest holdings")

    report_fund_map = (
        latest.select("accession_number", "fund_key", "report_date_day", "filing_date")
        .sort("accession_number", "fund_key", "report_date_day", "filing_date")
        .unique(
            subset=["accession_number", "fund_key", "report_date_day", "filing_date"],
            keep="first",
        )
    )
    report_unique(
        report_fund_map,
        ["accession_number", "fund_key", "report_date_day", "filing_date"],
        "unique report-fund map",
    )

    unique_holdings = latest.select(
        "accession_number",
        "holding_id",
        "currency_value",
        "quarter_reference",
        "quarter_report",
    )
    report_unique(
        unique_holdings,
        ["accession_number", "holding_id"],
        "unique portfolio holdings",
    )

    report_fund_map_df = report_fund_map.collect()
    unique_holdings_df = unique_holdings.collect()

    report_fund_map_df.write_parquet(EXTRA_DIR / "nport_unique_report_fund_map.parquet")
    unique_holdings_df.write_parquet(EXTRA_DIR / "nport_unique_portfolio_holdings.parquet")

    print(
        "Cross-quarter deduplication: "
        f"keeping {unique_holdings_df.height:,} observations, "
        f"dropping {cleaned.select(pl.len()).collect().item() - unique_holdings_df.height:,} outdated reports"
    )
    print(f"Saved to {EXTRA_DIR}")
    return unique_holdings_df


if __name__ == "__main__":
    run()
