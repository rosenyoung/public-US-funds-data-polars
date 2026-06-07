from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import polars as pl

from ncen_pipeline.metadata import metadata_table_map, read_metadata
from ncen_pipeline.paths import BENCHMARK_DIR, RAW_DIR, RAW_TABLES_DIR


REQUIRED_TABLES = {"submission", "registrant", "fund_reported_info"}


def validate_quarter(quarter: str) -> dict[str, dict[str, Any]]:
    quarter_dir = RAW_DIR / quarter
    raw_tables_dir = RAW_TABLES_DIR / quarter
    metadata = read_metadata(quarter_dir)
    specs = metadata_table_map(metadata)
    present_tsvs = {path.stem.lower(): path for path in quarter_dir.glob("*.tsv")}
    present_parquets = {
        path.stem.lower(): path for path in raw_tables_dir.glob("*.parquet")
    }

    _check_required_tables(present_tsvs)
    _report_metadata_file_drift(specs, present_tsvs)
    _check_parquet_coverage(present_tsvs, present_parquets)

    baseline: dict[str, dict[str, Any]] = {}
    for table_name in sorted(present_parquets):
        df = pl.read_parquet(present_parquets[table_name])
        spec = specs.get(table_name)
        primary_key = spec.lower_primary_key if spec else []
        declared_pk_unique = _declared_pk_unique(df, primary_key, table_name)
        baseline[table_name] = {
            "row_count": df.height,
            "declared_pk_unique": declared_pk_unique,
        }
    _check_core_foreign_keys(raw_tables_dir)
    return baseline


def write_baseline(quarter: str, baseline: dict[str, dict[str, Any]]) -> Path:
    BENCHMARK_DIR.mkdir(parents=True, exist_ok=True)
    path = BENCHMARK_DIR / f"ncen_{quarter}_baseline.json"
    with path.open("w", encoding="utf-8", newline="\n") as fh:
        json.dump(baseline, fh, indent=2, sort_keys=True)
        fh.write("\n")
    return path


def _check_required_tables(present_tsvs: dict[str, Path]) -> None:
    missing = sorted(REQUIRED_TABLES - set(present_tsvs))
    if missing:
        raise FileNotFoundError(f"Missing required N-CEN TSV tables: {missing}")


def _report_metadata_file_drift(
    specs: dict[str, Any],
    present_tsvs: dict[str, Path],
) -> None:
    missing_from_extract = sorted(set(specs) - set(present_tsvs))
    extra_in_extract = sorted(set(present_tsvs) - set(specs))
    if missing_from_extract:
        print(f"WARN: metadata-listed TSVs missing from extract: {missing_from_extract}")
    if extra_in_extract:
        print(f"WARN: extracted TSVs not listed in metadata: {extra_in_extract}")


def _check_parquet_coverage(
    present_tsvs: dict[str, Path],
    present_parquets: dict[str, Path],
) -> None:
    missing = sorted(set(present_tsvs) - set(present_parquets))
    if missing:
        raise FileNotFoundError(f"Missing raw Parquet outputs for TSV tables: {missing}")


def _declared_pk_unique(
    df: pl.DataFrame,
    primary_key: list[str],
    table_name: str,
) -> bool | None:
    if not primary_key:
        return None
    missing_columns = sorted(set(primary_key) - set(df.columns))
    if missing_columns:
        raise KeyError(
            f"{table_name} declares primary key columns absent from raw Parquet: "
            f"{missing_columns}"
        )
    unique_keys = df.select(pl.struct(primary_key).n_unique()).item()
    is_unique = unique_keys == df.height
    if not is_unique:
        duplicate_summary = (
            df.group_by(primary_key)
            .len()
            .filter(pl.col("len") > 1)
            .select(
                pl.len().alias("duplicate_groups"),
                (pl.col("len") - 1).sum().alias("duplicate_rows"),
            )
            .row(0, named=True)
        )
        print(
            f"WARN: {table_name} declared primary key {primary_key} is not unique: "
            f"rows={df.height:,}, unique_keys={unique_keys:,}, "
            f"duplicate_groups={duplicate_summary['duplicate_groups']:,}, "
            f"duplicate_rows={duplicate_summary['duplicate_rows']:,}"
        )
    return is_unique


def _check_core_foreign_keys(raw_tables_dir: Path) -> None:
    submission = _read_if_exists(raw_tables_dir / "submission.parquet")
    registrant = _read_if_exists(raw_tables_dir / "registrant.parquet")
    fund = _read_if_exists(raw_tables_dir / "fund_reported_info.parquet")
    if submission is None or registrant is None or fund is None:
        return

    _warn_missing_fk(
        child=registrant,
        parent=submission,
        child_col="accession_number",
        parent_col="accession_number",
        label="registrant.accession_number -> submission.accession_number",
    )
    _warn_missing_fk(
        child=fund,
        parent=submission,
        child_col="accession_number",
        parent_col="accession_number",
        label="fund_reported_info.accession_number -> submission.accession_number",
    )

    fund_ids = fund.select("fund_id").unique()
    for parquet_path in sorted(raw_tables_dir.glob("*.parquet")):
        table_name = parquet_path.stem.lower()
        if table_name == "fund_reported_info":
            continue
        lf = pl.scan_parquet(parquet_path)
        if "fund_id" not in lf.collect_schema().names():
            continue
        _warn_missing_fk(
            child=lf.select("fund_id"),
            parent=fund_ids,
            child_col="fund_id",
            parent_col="fund_id",
            label=f"{table_name}.fund_id -> fund_reported_info.fund_id",
        )


def _read_if_exists(path: Path) -> pl.LazyFrame | None:
    return pl.scan_parquet(path) if path.exists() else None


def _warn_missing_fk(
    child: pl.LazyFrame,
    parent: pl.LazyFrame,
    child_col: str,
    parent_col: str,
    label: str,
) -> None:
    missing = (
        child.filter(pl.col(child_col).is_not_null())
        .join(parent.filter(pl.col(parent_col).is_not_null()), left_on=child_col, right_on=parent_col, how="anti")
        .select(pl.len())
        .collect()
        .item()
    )
    if missing:
        print(f"WARN: {label} has {missing:,} missing parent values")
