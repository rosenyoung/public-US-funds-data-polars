from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import polars as pl

from ncen_pipeline._utils import c, ensure_dir
from ncen_pipeline.paths import NORMALIZED_DIR, RAW_TABLES_DIR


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
}


@dataclass(frozen=True)
class Phase2VerifySummary:
    row_counts: dict[str, int]
    empirical_pk_violations: dict[str, dict[str, Any]]
    fund_orphans: dict[str, dict[str, int]]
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

    submission.write_parquet(output_dir / "ncen_submission.parquet")
    registrants.write_parquet(output_dir / "ncen_registrants.parquet")
    funds.write_parquet(output_dir / "ncen_funds.parquet")

    return verify_phase2_outputs(quarter)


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


def verify_phase2_outputs(quarter: str) -> Phase2VerifySummary:
    output_dir = NORMALIZED_DIR / quarter
    tables = {
        "ncen_submission": ("accession_number",),
        "ncen_registrants": ("accession_number",),
        "ncen_funds": ("fund_id",),
    }

    row_counts: dict[str, int] = {}
    violations: dict[str, dict[str, Any]] = {}
    for table_name, key in tables.items():
        df = pl.read_parquet(output_dir / f"{table_name}.parquet")
        row_counts[table_name] = df.height
        violation = _empirical_pk_violation(df, list(key))
        if violation:
            violations[table_name] = violation

    return Phase2VerifySummary(
        row_counts=row_counts,
        empirical_pk_violations=violations,
        fund_orphans=fund_orphan_counts(quarter),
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


def _read_raw(quarter: str, table_name: str) -> pl.DataFrame:
    path = RAW_TABLES_DIR / quarter / f"{table_name}.parquet"
    if not path.exists():
        raise FileNotFoundError(f"Missing raw N-CEN table: {path}")
    return pl.read_parquet(path)


def _apply_core_types(df: pl.DataFrame) -> pl.DataFrame:
    expressions: list[pl.Expr] = []
    for column in df.columns:
        if column in DATE_COLUMNS:
            expressions.append(
                c(column).str.strptime(pl.Date, "%d-%b-%Y", strict=False).alias(column)
            )
        elif _is_boolean_column(df, column):
            expressions.append(_yn_to_bool(c(column)).alias(column))
        elif column in INT_COLUMNS:
            expressions.append(_numeric_expr(column, pl.Int64))
        elif column in FLOAT_COLUMNS:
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
    tables = {
        "ncen_submission": "latest_filing_flag_accession",
        "ncen_registrants": "latest_filing_flag_accession",
        "ncen_funds": "latest_filing_flag_fund",
    }
    return {
        table_name: pl.read_parquet(output_dir / f"{table_name}.parquet")
        .select(c(flag_name).is_null().sum())
        .item()
        for table_name, flag_name in tables.items()
    }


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
