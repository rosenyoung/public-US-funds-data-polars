from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import polars as pl

from ncen_pipeline._utils import c, ensure_dir, write_dta_polars
from ncen_pipeline.paths import DTA_DIR, LATEST_DIR, NORMALIZED_DIR, RAW_TABLES_DIR


ACCESSION_GRAIN = ["cik", "file_num", "report_ending_period"]
FUND_GRAIN = [*ACCESSION_GRAIN, "series_id"]

DATE_COLUMNS = {
    "filing_date",
    "report_ending_period",
    "date_signed",
}

BOOLEAN_PREFIXES = ("is_", "has_", "did_", "any_")
BOOLEAN_COLUMNS = {"financial_support_2registrant"}

INT_COLUMNS = {
    "total_series",
    "authorized_shares_cnt",
    "added_new_shares_cnt",
    "terminated_shares_cnt",
}

FLOAT_COLUMNS = {
    "fidelity_bond_claimed_amount",
    "return_b4_fees_and_expenses",
    "return_aftr_fees_and_expenses",
    "stdv_b4_fees_and_expenses",
    "stdv_aftr_fees_and_expenses",
    "avg_value_sec_loan",
    "net_income_sec_lending",
    "agg_commission",
    "agg_principal",
    "monthly_avg_net_assets",
    "daily_avg_net_assets",
    "swing_factor_upper_limit",
    "management_fee",
    "net_operating_expenses",
    "market_price_per_share",
    "nav_per_share",
    "commission",
    "gross_commission",
    "principal_total_purchase_sale",
    "purchase_value",
    "redeem_value",
    "purchased_avg_pct_cash",
    "purchased_stdv_pct_cash",
    "purchased_avg_pct_non_cash",
    "purchased_stdv_pct_non_cash",
    "redeemed_avg_pct_cash",
    "redeemed_stdv_pct_cash",
    "redeemed_avg_pct_non_cash",
    "redeemed_stdv_pct_non_cash",
    "purch_avg_fee_per_unit",
    "purch_avg_fee_same_day",
    "purch_avg_fee_percentage",
    "purch_avg_fee_cash_per_unit",
    "purch_avg_fee_cash_same_day",
    "purch_avg_fee_cash_percentage",
    "redeem_avg_fee_per_unit",
    "redeem_avg_fee_same_day",
    "redeem_avg_fee_percentage",
    "redeem_avg_fee_cash_per_unit",
    "redeem_avg_fee_cash_same_day",
    "redeem_avg_fee_cash_percentage",
    "annual_diff_b4_fee_expense",
    "annual_diff_after_fee_expense",
    "annual_stdv_b4_fee_expense",
    "annual_stdv_after_fee_expense",
    "line_of_credit_size",
    "average_credit_line_used",
    "lending_loan_average",
    "borrowing_loan_average",
    "new_series_agg_value",
    "total_value_additional_unit",
    "value_unit_placed_subsequent",
    "total_asset_for_all_series",
    "total_asset",
    "gross_premium_received",
    "gross_premium_received_sec1035",
    "contract_value_redeemed",
    "contrac_value_redeemed_sec1035",
    "divested_num_shares",
    "total_num_shares",
}

DATE_COLUMNS.update(
    {
        "advisor_start_date",
        "advisor_terminated_date",
        "divested_date",
    }
)

INT_COLUMNS.update(
    {
        "num_shares_per_creation_unit",
        "redeemed_shares_per_creation_unit",
        "days_credit_used",
        "lending_days_outstanding",
        "borrowing_days_outstanding",
        "existing_series_cnt",
        "new_series_cnt",
        "series_current_prospectus",
        "series_cnt_additional_units",
        "num_contracts",
        "num_contract_sold",
        "num_contract_affected_paid",
        "num_contract_affected_redeemed",
    }
)


OUTPUT_KEYS = {
    "ncen_submission": ["accession_number"],
    "ncen_registrants": ["accession_number"],
    "ncen_funds": ["fund_id"],
    "ncen_service_providers": ["source_table", "source_row_nr", "fund_id"],
    "ncen_brokers": ["source_table", "source_row_nr"],
    "ncen_etfs": ["fund_id"],
    "ncen_authorized_participants": ["source_row_nr"],
    "ncen_security_exchanges": ["source_row_nr"],
    "ncen_shares_outstanding": ["fund_id", "class_id", "ticker"],
    "ncen_lines_of_credit": ["fund_id", "line_of_credit_seqnum"],
    "ncen_line_of_credit_institutions": ["source_row_nr"],
    "ncen_credit_users": ["fund_id", "line_of_credit_seqnum", "borrower_row_index"],
    "ncen_interfund_lending": ["source_row_nr"],
    "ncen_interfund_borrowing": ["source_row_nr"],
    "ncen_securities_lending": ["source_table", "source_row_nr"],
    "ncen_directors": ["accession_number", "director_seqnum", "director_file_row_nr"],
    "ncen_uit": ["source_table", "source_row_nr"],
}

RELATIONSHIP_TABLES = [
    "ncen_service_providers",
    "ncen_brokers",
    "ncen_etfs",
    "ncen_authorized_participants",
    "ncen_security_exchanges",
    "ncen_shares_outstanding",
    "ncen_lines_of_credit",
    "ncen_line_of_credit_institutions",
    "ncen_credit_users",
    "ncen_interfund_lending",
    "ncen_interfund_borrowing",
    "ncen_securities_lending",
    "ncen_directors",
    "ncen_uit",
]

NORMALIZED_TABLES = list(OUTPUT_KEYS)


@dataclass(frozen=True)
class Phase2VerifySummary:
    row_counts: dict[str, int]
    empirical_pk_violations: dict[str, dict[str, Any]]
    fund_orphans: dict[str, dict[str, int]]
    latest_true_counts: dict[str, int]
    latest_null_flags: dict[str, int]
    latest_flag_divergence: int


def preflight_design_check(quarter: str = "2026q1") -> dict[str, int]:
    submission = _read_raw(quarter, "submission")
    fund = _read_raw(quarter, "fund_reported_info")

    accession_groups = (
        submission.group_by(ACCESSION_GRAIN)
        .agg(c("accession_number").n_unique().alias("accessions"))
        .filter(c("accessions") > 1)
        .height
    )

    fund_groups = (
        fund.join(
            submission.select(
                "accession_number",
                *ACCESSION_GRAIN,
            ),
            on="accession_number",
            how="left",
        )
        .group_by(FUND_GRAIN)
        .agg(c("accession_number").n_unique().alias("accessions"))
        .filter(c("accessions") > 1)
        .height
    )
    return {
        "accession_multi_accession_groups": accession_groups,
        "fund_multi_accession_groups": fund_groups,
    }


def run(quarter: str) -> Phase2VerifySummary:
    output_dir = ensure_dir(NORMALIZED_DIR / quarter)
    submission = build_submission(quarter)
    registrants = build_registrants(quarter, submission)
    funds = build_funds(quarter, submission)
    relationships = build_relationship_outputs(quarter)

    submission.write_parquet(output_dir / "ncen_submission.parquet")
    registrants.write_parquet(output_dir / "ncen_registrants.parquet")
    funds.write_parquet(output_dir / "ncen_funds.parquet")
    for table_name, df in relationships.items():
        df.write_parquet(output_dir / f"{table_name}.parquet")

    return verify_phase2_outputs(quarter)


def write_latest_only_outputs(quarter: str) -> dict[str, int]:
    input_dir = NORMALIZED_DIR / quarter
    output_dir = ensure_dir(LATEST_DIR / quarter)
    row_counts: dict[str, int] = {}
    for table_name in NORMALIZED_TABLES:
        path = input_dir / f"{table_name}.parquet"
        if not path.exists():
            raise FileNotFoundError(f"Missing normalized table for latest-only: {path}")
        df = pl.read_parquet(path)
        flag = _latest_flag_for_df(df)
        latest = df.filter(c(flag).fill_null(False)) if flag else df
        latest.write_parquet(output_dir / f"{table_name}.parquet")
        row_counts[table_name] = latest.height
    return row_counts


def write_normalized_dta_outputs(quarter: str) -> dict[str, Path]:
    input_dir = NORMALIZED_DIR / quarter
    output_dir = ensure_dir(DTA_DIR / quarter)
    written: dict[str, Path] = {}
    for table_name in NORMALIZED_TABLES:
        path = input_dir / f"{table_name}.parquet"
        if not path.exists():
            raise FileNotFoundError(f"Missing normalized table for .dta export: {path}")
        df = pl.read_parquet(path)
        dta_path = output_dir / f"{table_name}.dta"
        write_dta_polars(df, dta_path)
        written[table_name] = dta_path
    return written


def _latest_flag_for_df(df: pl.DataFrame) -> str | None:
    if "latest_filing_flag_accession" in df.columns:
        return "latest_filing_flag_accession"
    if "latest_filing_flag_fund" in df.columns:
        return "latest_filing_flag_fund"
    return None


def build_submission(quarter: str) -> pl.DataFrame:
    submission = _apply_core_types(_read_raw(quarter, "submission"))
    submission = submission.with_columns(pl.lit(quarter).alias("quarter_reference"))
    return _add_latest_flag(
        submission,
        grain=ACCESSION_GRAIN,
        flag_name="latest_filing_flag_accession",
    )


def build_registrants(quarter: str, submission: pl.DataFrame) -> pl.DataFrame:
    registrants = _apply_core_types(_read_raw(quarter, "registrant"))
    registrants = registrants.with_columns(pl.lit(quarter).alias("quarter_reference"))
    return registrants.join(
        submission.select(
            "accession_number",
            "report_ending_period",
            "latest_filing_flag_accession",
        ),
        on="accession_number",
        how="left",
    )


def build_funds(quarter: str, submission: pl.DataFrame) -> pl.DataFrame:
    funds = _apply_core_types(_read_raw(quarter, "fund_reported_info"))
    funds = funds.with_columns(pl.lit(quarter).alias("quarter_reference"))
    funds = funds.join(
        submission.select(
            "accession_number",
            "submission_type",
            "cik",
            "file_num",
            "filing_date",
            "report_ending_period",
        ),
        on="accession_number",
        how="left",
    )
    return _add_latest_flag(
        funds,
        grain=FUND_GRAIN,
        flag_name="latest_filing_flag_fund",
    )


def build_relationship_outputs(quarter: str) -> dict[str, pl.DataFrame]:
    return {
        "ncen_service_providers": build_service_providers(quarter),
        "ncen_brokers": build_brokers(quarter),
        "ncen_etfs": build_fund_relationship(quarter, "etf"),
        "ncen_authorized_participants": build_fund_relationship(
            quarter, "authorized_participant"
        ),
        "ncen_security_exchanges": build_fund_relationship(quarter, "security_exchange"),
        "ncen_shares_outstanding": build_fund_relationship(quarter, "shares_outstanding"),
        "ncen_lines_of_credit": build_fund_relationship(
            quarter, "line_of_credit_detail"
        ),
        "ncen_line_of_credit_institutions": build_fund_relationship(
            quarter, "line_of_credit_institution"
        ),
        "ncen_credit_users": build_credit_users(quarter),
        "ncen_interfund_lending": build_fund_relationship(
            quarter, "inter_fund_lending_detail"
        ),
        "ncen_interfund_borrowing": build_fund_relationship(
            quarter, "inter_fund_borrowing_detail"
        ),
        "ncen_securities_lending": build_securities_lending(quarter),
        "ncen_directors": build_directors(quarter),
        "ncen_uit": build_uit(quarter),
    }


def build_service_providers(quarter: str) -> pl.DataFrame:
    provider_sources = {
        "adviser": "adviser",
        "transfer_agent": "transfer_agent",
        "pricing_service": "pricing_service",
        "custodian": "custodian",
        "shareholder_servicing_agent": "shareholder_servicing_agent",
        "admin": "admin",
    }
    frames = []
    for table_name, role in provider_sources.items():
        df = _read_raw_optional(quarter, table_name)
        if df is None:
            continue
        frames.append(
            _with_fund_context(
                _with_source_row(df, table_name).with_columns(
                    pl.lit(role).alias("provider_role"),
                    pl.lit(False).alias("_broadcast"),
                ),
                quarter,
            )
        )

    underwriter = _read_raw_optional(quarter, "principal_underwriter")
    if underwriter is not None:
        frames.append(_broadcast_accession_rows_to_funds(quarter, underwriter))

    return _concat_and_type(frames)


def build_brokers(quarter: str) -> pl.DataFrame:
    sources = {
        "broker_dealer": "broker_dealer",
        "broker": "broker",
        "principal_transaction": "principal_transaction",
    }
    frames = []
    for table_name, relationship_type in sources.items():
        df = _read_raw_optional(quarter, table_name)
        if df is None:
            continue
        frames.append(
            _with_fund_context(
                _with_source_row(df, table_name).with_columns(
                    pl.lit(relationship_type).alias("relationship_type")
                ),
                quarter,
            )
        )
    return _concat_and_type(frames)


def build_fund_relationship(quarter: str, table_name: str) -> pl.DataFrame:
    df = _read_raw_optional(quarter, table_name)
    if df is None:
        return _empty_relationship_frame()
    return _concat_and_type([_with_fund_context(_with_source_row(df, table_name), quarter)])


def build_credit_users(quarter: str) -> pl.DataFrame:
    df = _read_raw_optional(quarter, "credit_user")
    if df is None:
        return _empty_relationship_frame()
    df = (
        _with_source_row(df, "credit_user")
        .with_columns(
            pl.int_range(0, pl.len())
            .over("fund_id", "line_of_credit_seqnum")
            .alias("borrower_row_index")
        )
    )
    return _concat_and_type([_with_fund_context(df, quarter)])


def build_securities_lending(quarter: str) -> pl.DataFrame:
    frames = []
    for table_name in (
        "security_lending",
        "sec_lending_idemnity_provider",
        "collateral_manager",
    ):
        df = _read_raw_optional(quarter, table_name)
        if df is None:
            continue
        frames.append(_with_fund_context(_with_source_row(df, table_name), quarter))
    return _concat_and_type(frames)


def build_directors(quarter: str) -> pl.DataFrame:
    directors = _read_raw_optional(quarter, "director")
    if directors is None:
        return _empty_relationship_frame()
    directors = directors.with_row_index("director_row_nr")
    file_numbers = _read_raw_optional(quarter, "director_file_number")
    if file_numbers is None:
        joined = directors.with_columns(pl.lit(None).alias("director_file_row_nr"))
    else:
        file_numbers = file_numbers.with_row_index("director_file_row_nr")
        joined = directors.join(
            file_numbers,
            on=["accession_number", "director_seqnum"],
            how="left",
        )
    return _concat_and_type([_with_accession_context(joined, quarter)])


def build_uit(quarter: str) -> pl.DataFrame:
    frames = []
    for table_name in (
        "uit",
        "uit_admin",
        "depositor",
        "sponsor",
        "trustee",
        "contract_security",
        "divestment",
        "registrant_helds_security",
        "series_cik",
    ):
        df = _read_raw_optional(quarter, table_name)
        if df is None:
            continue
        frames.append(_with_accession_context(_with_source_row(df, table_name), quarter))
    return _concat_and_type(frames)


def verify_phase2_outputs(quarter: str) -> Phase2VerifySummary:
    output_dir = NORMALIZED_DIR / quarter
    row_counts: dict[str, int] = {}
    violations: dict[str, dict[str, Any]] = {}
    for table_name, key in OUTPUT_KEYS.items():
        df = pl.read_parquet(output_dir / f"{table_name}.parquet")
        row_counts[table_name] = df.height
        violation = _empirical_pk_violation(df, key)
        if violation:
            violations[table_name] = violation

    return Phase2VerifySummary(
        row_counts=row_counts,
        empirical_pk_violations=violations,
        fund_orphans=_normalized_fund_orphans(output_dir),
        latest_true_counts=_latest_true_counts(output_dir),
        latest_null_flags=_latest_null_flags(output_dir),
        latest_flag_divergence=_latest_flag_divergence(output_dir),
    )


def fund_orphan_counts(quarter: str) -> dict[str, dict[str, int]]:
    raw_dir = RAW_TABLES_DIR / quarter
    fund_ids = _read_raw(quarter, "fund_reported_info").select("fund_id").unique()
    results: dict[str, dict[str, int]] = {}
    for path in sorted(raw_dir.glob("*.parquet")):
        table_name = path.stem
        if table_name == "fund_reported_info":
            continue
        df = pl.read_parquet(path)
        if "fund_id" not in df.columns:
            continue
        missing = (
            df.filter(c("fund_id").is_not_null())
            .join(fund_ids, on="fund_id", how="anti")
        )
        if missing.height:
            results[table_name] = {
                "orphan_rows": missing.height,
                "orphan_fund_ids": missing.select(c("fund_id").n_unique()).item(),
            }
    return results


def _read_raw_optional(quarter: str, table_name: str) -> pl.DataFrame | None:
    path = RAW_TABLES_DIR / quarter / f"{table_name}.parquet"
    return pl.read_parquet(path) if path.exists() else None


def _read_raw(quarter: str, table_name: str) -> pl.DataFrame:
    path = RAW_TABLES_DIR / quarter / f"{table_name}.parquet"
    if not path.exists():
        raise FileNotFoundError(f"Missing raw N-CEN table: {path}")
    return pl.read_parquet(path)


def _fund_context(quarter: str) -> pl.DataFrame:
    return pl.read_parquet(NORMALIZED_DIR / quarter / "ncen_funds.parquet").select(
        "fund_id",
        pl.col("accession_number").alias("_ctx_accession_number"),
        pl.col("fund_name").alias("_ctx_fund_name"),
        pl.col("series_id").alias("_ctx_series_id"),
        "cik",
        pl.col("file_num").alias("registrant_file_num"),
        "report_ending_period",
        "latest_filing_flag_fund",
    )


def _accession_context(quarter: str) -> pl.DataFrame:
    return pl.read_parquet(NORMALIZED_DIR / quarter / "ncen_submission.parquet").select(
        "accession_number",
        "cik",
        pl.col("file_num").alias("registrant_file_num"),
        "report_ending_period",
        "latest_filing_flag_accession",
    )


def _with_source_row(df: pl.DataFrame, source_table: str) -> pl.DataFrame:
    return df.with_row_index("source_row_nr").with_columns(
        pl.lit(source_table).alias("source_table")
    )


def _with_fund_context(df: pl.DataFrame, quarter: str) -> pl.DataFrame:
    _require_columns(df, ["fund_id"])
    joined = df.join(_fund_context(quarter), on="fund_id", how="left")
    expressions = [
        (c("_ctx_accession_number").is_null() & c("fund_id").is_not_null()).alias(
            "_fund_orphan"
        ),
        c("_ctx_accession_number").alias("accession_number"),
        c("_ctx_fund_name").alias("context_fund_name"),
        c("latest_filing_flag_fund").fill_null(False).alias("latest_filing_flag_fund"),
    ]
    if "series_id" in joined.columns:
        expressions.append(pl.coalesce(c("series_id"), c("_ctx_series_id")).alias("series_id"))
    else:
        expressions.append(c("_ctx_series_id").alias("series_id"))
    return joined.with_columns(expressions).drop("_ctx_accession_number", "_ctx_fund_name", "_ctx_series_id")


def _with_accession_context(df: pl.DataFrame, quarter: str) -> pl.DataFrame:
    _require_columns(df, ["accession_number"])
    return df.join(_accession_context(quarter), on="accession_number", how="left")


def _broadcast_accession_rows_to_funds(
    quarter: str,
    underwriter: pl.DataFrame,
) -> pl.DataFrame:
    source = _with_source_row(underwriter, "principal_underwriter").with_columns(
        pl.lit("principal_underwriter").alias("provider_role")
    )
    funds = _fund_context(quarter).select(
        pl.col("_ctx_accession_number").alias("accession_number"),
        "fund_id",
        pl.col("_ctx_fund_name").alias("context_fund_name"),
        pl.col("_ctx_series_id").alias("series_id"),
        "cik",
        "registrant_file_num",
        "report_ending_period",
        "latest_filing_flag_fund",
    )
    broadcast = source.join(funds, on="accession_number", how="inner").with_columns(
        pl.lit(True).alias("_broadcast"),
        pl.lit(False).alias("_fund_orphan"),
    )
    matched = funds.select("accession_number").unique()
    unmatched = (
        source.join(matched, on="accession_number", how="anti")
        .with_columns(
            pl.lit(None, dtype=pl.String).alias("fund_id"),
            pl.lit(None, dtype=pl.String).alias("context_fund_name"),
            pl.lit(None, dtype=pl.String).alias("series_id"),
            pl.lit(None, dtype=pl.String).alias("cik"),
            pl.lit(None, dtype=pl.String).alias("registrant_file_num"),
            pl.lit(None, dtype=pl.Date).alias("report_ending_period"),
            pl.lit(False).alias("latest_filing_flag_fund"),
            pl.lit(False).alias("_broadcast"),
            pl.lit(False).alias("_fund_orphan"),
        )
    )
    return _concat_frames([broadcast, unmatched])


def _concat_and_type(frames: list[pl.DataFrame]) -> pl.DataFrame:
    return _apply_core_types(_concat_frames(frames))


def _concat_frames(frames: list[pl.DataFrame]) -> pl.DataFrame:
    if not frames:
        return _empty_relationship_frame()
    return pl.concat(frames, how="diagonal_relaxed")


def _empty_relationship_frame() -> pl.DataFrame:
    return pl.DataFrame({"source_row_nr": pl.Series([], dtype=pl.UInt32)})



def _apply_core_types(df: pl.DataFrame) -> pl.DataFrame:
    expressions: list[pl.Expr] = []
    schema = dict(zip(df.columns, df.dtypes))
    for column in df.columns:
        dtype = schema[column]
        if column in DATE_COLUMNS and dtype == pl.String:
            expressions.append(
                c(column).str.strptime(pl.Date, "%d-%b-%Y", strict=False).alias(column)
            )
        elif dtype == pl.String and _is_boolean_column(df, column):
            expressions.append(_yn_to_bool(c(column)).alias(column))
        elif column in INT_COLUMNS and dtype == pl.String:
            expressions.append(_numeric_expr(column, pl.Int64))
        elif column in FLOAT_COLUMNS and dtype == pl.String:
            expressions.append(_numeric_expr(column, pl.Float64))
    return df.with_columns(expressions) if expressions else df


def _is_boolean_column(df: pl.DataFrame, column: str) -> bool:
    if not (column.startswith(BOOLEAN_PREFIXES) or column in BOOLEAN_COLUMNS):
        return False
    values = set(df.get_column(column).drop_nulls().unique().to_list())
    return {str(value).lower() for value in values} <= {"y", "n", "true", "false"}


def _yn_to_bool(expr: pl.Expr) -> pl.Expr:
    normalized = expr.str.to_lowercase()
    return (
        pl.when(normalized.is_in(["y", "true"]))
        .then(True)
        .when(normalized.is_in(["n", "false"]))
        .then(False)
        .otherwise(None)
    )


def _numeric_expr(column: str, dtype: pl.DataType) -> pl.Expr:
    return c(column).str.replace_all(",", "").cast(dtype, strict=False).alias(column)


def _add_latest_flag(
    df: pl.DataFrame,
    grain: list[str],
    flag_name: str,
) -> pl.DataFrame:
    _require_columns(df, [*grain, "accession_number", "submission_type", "filing_date"])
    group_cols = [f"_latest_group_{column}" for column in grain]
    ranked = (
        df.with_row_index("_latest_row_nr")
        .with_columns(_tie_break_expr(), *_latest_group_exprs(grain))
    )
    winners = (
        ranked.sort(
            by=[*group_cols, "_amendment_rank", "filing_date", "accession_number"],
            descending=[False] * len(group_cols) + [True, True, True],
            nulls_last=True,
        )
        .group_by(group_cols)
        .agg(c("_latest_row_nr").first())
        .select("_latest_row_nr")
        .with_columns(pl.lit(True).alias(flag_name))
    )
    return (
        ranked.join(winners, on="_latest_row_nr", how="left")
        .with_columns(c(flag_name).fill_null(False))
        .drop("_latest_row_nr", "_amendment_rank", *group_cols)
    )


def _latest_group_exprs(grain: list[str]) -> list[pl.Expr]:
    expressions = []
    for column in grain:
        output = f"_latest_group_{column}"
        if column == "file_num":
            expressions.append(
                pl.when(c("file_num").is_null())
                .then(pl.concat_str(pl.lit("__missing_file_num__"), c("accession_number")))
                .otherwise(c("file_num"))
                .alias(output)
            )
        else:
            expressions.append(c(column).alias(output))
    return expressions


def _tie_break_expr() -> pl.Expr:
    return (
        pl.when(c("submission_type").str.to_uppercase() == "N-CEN/A")
        .then(1)
        .otherwise(0)
        .alias("_amendment_rank")
    )


def _require_columns(df: pl.DataFrame, columns: list[str]) -> None:
    missing = sorted(set(columns) - set(df.columns))
    if missing:
        raise KeyError(f"Missing required columns for normalized N-CEN output: {missing}")


def _empirical_pk_violation(
    df: pl.DataFrame,
    primary_key: list[str],
) -> dict[str, Any] | None:
    if df.height == 0:
        return None
    missing = sorted(set(primary_key) - set(df.columns))
    if missing:
        return {
            "primary_key": primary_key,
            "row_count": df.height,
            "missing_key_columns": missing,
        }
    unique_keys = df.select(pl.struct(primary_key).n_unique()).item()
    if unique_keys == df.height:
        return None
    duplicate_summary = (
        df.group_by(primary_key)
        .len()
        .filter(c("len") > 1)
        .select(
            pl.len().alias("duplicate_groups"),
            (c("len") - 1).sum().alias("duplicate_rows"),
        )
        .row(0, named=True)
    )
    return {
        "primary_key": primary_key,
        "row_count": df.height,
        "unique_keys": unique_keys,
        "duplicate_groups": duplicate_summary["duplicate_groups"],
        "duplicate_rows": duplicate_summary["duplicate_rows"],
    }


def _latest_null_flags(output_dir: Path) -> dict[str, int]:
    tables = _latest_flag_tables(output_dir)
    return {
        table_name: pl.read_parquet(output_dir / f"{table_name}.parquet")
        .select(c(flag_name).is_null().sum())
        .item()
        for table_name, flag_name in tables.items()
    }


def _latest_true_counts(output_dir: Path) -> dict[str, int]:
    return {
        table_name: pl.read_parquet(output_dir / f"{table_name}.parquet")
        .select(c(flag_name).sum())
        .item()
        for table_name, flag_name in _latest_flag_tables(output_dir).items()
    }


def _latest_flag_tables(output_dir: Path) -> dict[str, str]:
    tables: dict[str, str] = {}
    for path in sorted(output_dir.glob("ncen_*.parquet")):
        columns = pl.read_parquet(path, n_rows=0).columns
        if "latest_filing_flag_accession" in columns:
            tables[path.stem] = "latest_filing_flag_accession"
        elif "latest_filing_flag_fund" in columns:
            tables[path.stem] = "latest_filing_flag_fund"
    return tables


def _normalized_fund_orphans(output_dir: Path) -> dict[str, dict[str, int]]:
    results: dict[str, dict[str, int]] = {}
    for path in sorted(output_dir.glob("ncen_*.parquet")):
        df = pl.read_parquet(path)
        if "_fund_orphan" not in df.columns:
            continue
        orphan_rows = df.select(c("_fund_orphan").fill_null(False).sum()).item()
        if not orphan_rows:
            continue
        orphan_fund_ids = (
            df.filter(c("_fund_orphan").fill_null(False))
            .select(c("fund_id").n_unique())
            .item()
            if "fund_id" in df.columns
            else 0
        )
        results[path.stem] = {
            "orphan_rows": orphan_rows,
            "orphan_fund_ids": orphan_fund_ids,
        }
    return results


def _latest_flag_divergence(output_dir: Path) -> int:
    submission = pl.read_parquet(output_dir / "ncen_submission.parquet").select(
        "accession_number",
        "latest_filing_flag_accession",
    )
    funds = pl.read_parquet(output_dir / "ncen_funds.parquet")
    return (
        funds.join(submission, on="accession_number", how="left")
        .filter(c("latest_filing_flag_fund") != c("latest_filing_flag_accession"))
        .height
    )
