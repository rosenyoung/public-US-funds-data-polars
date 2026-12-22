from __future__ import annotations

import argparse
import json
import os
import sys
from decimal import Decimal
from pathlib import Path
from typing import Any

import pandas as pd


REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_EDGARTOOLS_ROOT = Path(r"E:\GitHub\edgartools")
OUTPUT_ROOT = REPO_ROOT / "output_ncen_polars" / "edgartools_compare"


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--quarter", default="2018q3")
    parser.add_argument("--identity", default=os.environ.get("EDGAR_IDENTITY"))
    parser.add_argument("--edgartools-root", type=Path, default=DEFAULT_EDGARTOOLS_ROOT)
    parser.add_argument("--limit", type=int)
    parser.add_argument("--refresh", action="store_true")
    args = parser.parse_args()

    if not args.identity:
        print("ERROR: provide --identity or set EDGAR_IDENTITY.", file=sys.stderr)
        return 2

    sys.path.insert(0, str(args.edgartools_root))
    from edgar import get_by_accession_number, set_identity

    set_identity(args.identity)

    out_dir = OUTPUT_ROOT / args.quarter
    out_dir.mkdir(parents=True, exist_ok=True)
    frames_path = out_dir / "edgartools_frames.parquet"
    errors_path = out_dir / "edgartools_errors.json"
    summary_path = out_dir / "comparison_summary.json"

    if frames_path.exists() and errors_path.exists() and not args.refresh:
        edgar_frames = pd.read_parquet(frames_path)
        errors = json.loads(errors_path.read_text(encoding="utf-8"))
    else:
        edgar_frames, errors = extract_with_edgartools(
            quarter=args.quarter,
            get_by_accession_number=get_by_accession_number,
            limit=args.limit,
        )
        edgar_frames.to_parquet(frames_path, index=False)
        errors_path.write_text(json.dumps(errors, indent=2, sort_keys=True), encoding="utf-8")

    summary = compare_outputs(args.quarter, edgar_frames, errors)
    summary_path.write_text(json.dumps(summary, indent=2, sort_keys=True), encoding="utf-8")
    print(json.dumps(summary, indent=2, sort_keys=True))
    print(f"Wrote {frames_path}")
    print(f"Wrote {errors_path}")
    print(f"Wrote {summary_path}")
    return 0


def extract_with_edgartools(
    *,
    quarter: str,
    get_by_accession_number,
    limit: int | None,
) -> tuple[pd.DataFrame, list[dict[str, str]]]:
    submissions = read_ours(quarter, "ncen_submission")
    accessions = submissions["accession_number"].dropna().sort_values().tolist()
    if limit is not None:
        accessions = accessions[:limit]

    rows: list[dict[str, Any]] = []
    errors: list[dict[str, str]] = []
    total = len(accessions)
    for idx, accession in enumerate(accessions, start=1):
        print(f"[{idx}/{total}] EdgarTools parsing {accession}", flush=True)
        try:
            filing = get_by_accession_number(accession)
            census = filing.obj()
            if census is None:
                errors.append({"accession_number": accession, "error": "filing.obj() returned None"})
                continue
            rows.extend(flatten_census(accession, census))
        except Exception as exc:
            errors.append(
                {
                    "accession_number": accession,
                    "error": f"{type(exc).__name__}: {exc}",
                }
            )
    return pd.DataFrame(rows), errors


def flatten_census(accession: str, census) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    rows.append(
        {
            "frame": "submission",
            "accession_number": accession,
            "registrant_name": census.name,
            "cik": census.cik,
            "report_date": census.report_date,
            "num_series": census.num_series,
            "total_series": census.total_series,
            "classification_type": census.classification_type,
        }
    )

    for row in census.series_data().to_dict("records"):
        rows.append({"frame": "series", "accession_number": accession, **decimalize(row)})
    for row in census.service_providers().to_dict("records"):
        rows.append({"frame": "service_provider", "accession_number": accession, **decimalize(row)})
    for row in census.broker_data().to_dict("records"):
        rows.append({"frame": "broker", "accession_number": accession, **decimalize(row)})
    for row in census.director_data().to_dict("records"):
        rows.append({"frame": "director", "accession_number": accession, **decimalize(row)})
    for row in census.etf_data().to_dict("records"):
        rows.append({"frame": "etf", "accession_number": accession, **decimalize(row)})

    for series in census.series:
        if series.line_of_credit is not None:
            rows.append(
                {
                    "frame": "line_of_credit",
                    "accession_number": accession,
                    "series_id": series.series_id,
                    "name": series.name,
                    "has_line_of_credit": series.line_of_credit.has_line_of_credit,
                    "is_committed": series.line_of_credit.is_committed,
                    "size": dec_to_str(series.line_of_credit.size),
                    "num_institutions": len(series.line_of_credit.institution_names),
                }
            )
        rows.append(
            {
                "frame": "securities_lending_summary",
                "accession_number": accession,
                "series_id": series.series_id,
                "name": series.name,
                "is_securities_lending": series.is_securities_lending,
                "num_securities_lending_agents": len(series.securities_lending),
            }
        )
        if series.etf_info is not None:
            rows.append(
                {
                    "frame": "authorized_participant_summary",
                    "accession_number": accession,
                    "series_id": series.series_id,
                    "name": series.name,
                    "num_authorized_participants": len(series.etf_info.authorized_participants),
                }
            )
    return rows


def compare_outputs(
    quarter: str,
    edgar_frames: pd.DataFrame,
    errors: list[dict[str, str]],
) -> dict[str, Any]:
    ours = {
        "submission": read_ours(quarter, "ncen_submission"),
        "funds": read_ours(quarter, "ncen_funds"),
        "service_providers": read_ours(quarter, "ncen_service_providers"),
        "brokers": read_ours(quarter, "ncen_brokers"),
        "directors": read_ours(quarter, "ncen_directors"),
        "etfs": read_ours(quarter, "ncen_etfs"),
        "authorized_participants": read_ours(quarter, "ncen_authorized_participants"),
        "lines_of_credit": read_ours(quarter, "ncen_lines_of_credit"),
        "line_of_credit_institutions": read_ours(quarter, "ncen_line_of_credit_institutions"),
        "securities_lending": read_ours(quarter, "ncen_securities_lending"),
    }

    parsed_accessions = set(edgar_frames.loc[edgar_frames["frame"] == "submission", "accession_number"])
    all_accessions = set(ours["submission"]["accession_number"])

    summary: dict[str, Any] = {
        "quarter": quarter,
        "edgartools_parse": {
            "accessions_total": len(all_accessions),
            "accessions_parsed": len(parsed_accessions),
            "accessions_failed": len(errors),
            "failures": errors[:20],
        },
        "comparisons": {},
    }

    summary["comparisons"]["series"] = compare_series(edgar_frames, ours["funds"], ours["etfs"], parsed_accessions)
    summary["comparisons"]["service_providers"] = compare_service_providers(
        edgar_frames,
        ours["service_providers"],
        parsed_accessions,
    )
    summary["comparisons"]["brokers"] = compare_brokers(
        edgar_frames,
        ours["brokers"],
        parsed_accessions,
    )
    summary["comparisons"]["directors"] = compare_directors(
        edgar_frames,
        ours["directors"],
        parsed_accessions,
    )
    summary["comparisons"]["etfs"] = compare_etfs(edgar_frames, ours["etfs"], parsed_accessions)
    summary["comparisons"]["authorized_participants"] = compare_authorized_participants(
        edgar_frames,
        ours["authorized_participants"],
        parsed_accessions,
    )
    summary["comparisons"]["lines_of_credit"] = compare_lines_of_credit(
        edgar_frames,
        ours["lines_of_credit"],
        ours["line_of_credit_institutions"],
        parsed_accessions,
    )
    summary["comparisons"]["securities_lending"] = compare_securities_lending(
        edgar_frames,
        ours["securities_lending"],
        parsed_accessions,
    )
    return summary


def compare_series(
    edgar_frames: pd.DataFrame,
    ours: pd.DataFrame,
    ours_etfs: pd.DataFrame,
    parsed: set[str],
) -> dict[str, Any]:
    edgar = edgar_frames[edgar_frames["frame"] == "series"].copy()
    ours = ours[ours["accession_number"].isin(parsed)].copy()
    etf_keys = set(
        map(
            tuple,
            comparable_key_frame(
                ours_etfs.loc[
                    ours_etfs["accession_number"].isin(parsed),
                    ["accession_number", "series_id"],
                ],
                ["accession_number", "series_id"],
            )
            .drop_duplicates()
            .to_numpy(),
        )
    )
    key = ["accession_number", "series_id"]
    merged = comparable_key_frame(ours, key).merge(
        comparable_key_frame(edgar, key),
        on=key,
        how="outer",
        indicator=True,
        suffixes=("_ours", "_edgar"),
    )
    both = merged[merged["_merge"] == "both"].copy()
    ours_has_etf_detail = pd.Series(
        [(row.accession_number, row.series_id) in etf_keys for row in both.itertuples()],
        index=both.index,
    )
    return {
        **key_overlap(ours, edgar, key),
        "field_agreement": {
            "fund_name": agreement(both["fund_name"], both["name"]),
            "lei": agreement(both["lei_ours"], both["lei_edgar"]),
            "monthly_avg_net_assets": numeric_agreement(
                both["monthly_avg_net_assets"],
                both["avg_net_assets"],
            ),
            "agg_commission": numeric_agreement(
                both["agg_commission"],
                both["aggregate_commission"],
            ),
            "is_etf": agreement(both["is_etf"], both["has_etf"]),
            "is_etf_null_as_false": agreement(
                both["is_etf"].fillna(False),
                both["has_etf"].fillna(False),
            ),
            "has_etf_detail_table": agreement(ours_has_etf_detail, both["has_etf"]),
        },
    }


def compare_service_providers(
    edgar_frames: pd.DataFrame,
    ours: pd.DataFrame,
    parsed: set[str],
) -> dict[str, Any]:
    edgar = edgar_frames[edgar_frames["frame"] == "service_provider"].copy()
    ours = ours[
        ours["accession_number"].isin(parsed)
        & ours["source_table"].isin(
            [
                "adviser",
                "custodian",
                "transfer_agent",
                "admin",
                "pricing_service",
                "shareholder_servicing_agent",
            ]
        )
    ].copy()
    ours["role"] = ours["source_table"].map(
        {
            "adviser": "adviser",
            "custodian": "custodian",
            "transfer_agent": "transfer agent",
            "admin": "administrator",
            "pricing_service": "pricing service",
            "shareholder_servicing_agent": "shareholder servicing",
        }
    )
    ours["provider_name"] = coalesce_columns(
        ours,
        [
            "adviser_name",
            "custodian_name",
            "transferagent_name",
            "admin_name",
            "pricing_service_name",
            "agent_name",
        ],
    )
    key = ["accession_number", "series_id", "role", "provider_name"]
    return {
        **key_overlap(ours.dropna(subset=["provider_name"]), edgar.dropna(subset=["provider_name"]), key),
        "counts_by_role": {
            "ours": counts(ours, "role"),
            "edgartools": counts(edgar, "role"),
        },
    }


def compare_brokers(edgar_frames: pd.DataFrame, ours: pd.DataFrame, parsed: set[str]) -> dict[str, Any]:
    edgar = edgar_frames[edgar_frames["frame"] == "broker"].copy()
    ours = ours[
        ours["accession_number"].isin(parsed)
        & ours["source_table"].isin(["broker_dealer", "broker"])
    ].copy()
    ours["type"] = ours["source_table"].map({"broker_dealer": "broker-dealer", "broker": "broker"})
    ours["broker_name"] = coalesce_columns(ours, ["broker_dealer_name", "broker_name"])
    ours["commission_cmp"] = coalesce_columns(ours, ["commission", "gross_commission"])
    key = ["accession_number", "series_id", "type", "broker_name"]
    return {
        **key_overlap(ours.dropna(subset=["broker_name"]), edgar.dropna(subset=["broker_name"]), key),
        "counts_by_type": {
            "ours": counts(ours, "type"),
            "edgartools": counts(edgar, "type"),
        },
        "commission_sum": {
            "ours": numeric_sum(ours["commission_cmp"]),
            "edgartools": numeric_sum(edgar["commission"]),
        },
    }


def compare_directors(edgar_frames: pd.DataFrame, ours: pd.DataFrame, parsed: set[str]) -> dict[str, Any]:
    edgar = edgar_frames[edgar_frames["frame"] == "director"].copy()
    ours = ours[ours["accession_number"].isin(parsed)].copy()
    edgar = edgar.rename(columns={"name": "director_name", "crd_number": "crd_number_edgar"})
    key = ["accession_number", "director_name"]
    return {
        **key_overlap(ours, edgar, key),
        "interested_person_agreement": agreement_on_merge(
            ours,
            edgar,
            key,
            "is_interested_person",
            "interested_person",
        ),
    }


def compare_etfs(edgar_frames: pd.DataFrame, ours: pd.DataFrame, parsed: set[str]) -> dict[str, Any]:
    edgar = edgar_frames[edgar_frames["frame"] == "etf"].copy()
    ours = ours[ours["accession_number"].isin(parsed)].copy()
    edgar = with_columns(edgar, ["accession_number", "series_id", "series_name", "creation_unit_size", "is_in_kind"])
    key = ["accession_number", "series_id"]
    merged = ours.merge(edgar, on=key, how="outer", indicator=True, suffixes=("_ours", "_edgar"))
    both = merged[merged["_merge"] == "both"].copy()
    return {
        **key_overlap(ours, edgar, key),
        "field_agreement": {
            "fund_name": agreement(both["fund_name"], both["series_name"]),
            "creation_unit_size": numeric_agreement(
                both["num_shares_per_creation_unit"],
                both["creation_unit_size"],
            ),
            "is_in_kind": agreement(both["is_fund_in_kind_etf"], both["is_in_kind"]),
            "is_in_kind_null_as_false": agreement(
                both["is_fund_in_kind_etf"].fillna(False),
                both["is_in_kind"].fillna(False),
            ),
        },
    }


def compare_authorized_participants(
    edgar_frames: pd.DataFrame,
    ours: pd.DataFrame,
    parsed: set[str],
) -> dict[str, Any]:
    edgar = edgar_frames[edgar_frames["frame"] == "authorized_participant_summary"].copy()
    ours = ours[ours["accession_number"].isin(parsed)].copy()
    edgar = with_columns(edgar, ["accession_number", "series_id", "num_authorized_participants"])
    ours_counts = ours.groupby(["accession_number", "series_id"], dropna=False).size().reset_index(name="ours_count")
    merged = ours_counts.merge(
        edgar[["accession_number", "series_id", "num_authorized_participants"]],
        on=["accession_number", "series_id"],
        how="outer",
        indicator=True,
    )
    both = merged[merged["_merge"] == "both"]
    return {
        "series_with_ap_ours": len(ours_counts),
        "series_with_ap_edgartools": len(edgar),
        "matched_series": len(both),
        "count_agreement": int((both["ours_count"] == both["num_authorized_participants"]).sum()),
        "count_disagreement": int((both["ours_count"] != both["num_authorized_participants"]).sum()),
        "total_rows_ours": int(len(ours)),
        "total_rows_edgartools": int(edgar["num_authorized_participants"].fillna(0).sum()),
    }


def compare_lines_of_credit(
    edgar_frames: pd.DataFrame,
    ours: pd.DataFrame,
    institutions: pd.DataFrame,
    parsed: set[str],
) -> dict[str, Any]:
    edgar = edgar_frames[edgar_frames["frame"] == "line_of_credit"].copy()
    ours = ours[ours["accession_number"].isin(parsed)].copy()
    institutions = institutions[institutions["accession_number"].isin(parsed)].copy()
    edgar = with_columns(edgar, ["accession_number", "series_id", "num_institutions"])
    ours_inst = (
        institutions.groupby(["accession_number", "series_id"], dropna=False)
        .size()
        .reset_index(name="institution_count")
    )
    ours_line = (
        ours.groupby(["accession_number", "series_id"], dropna=False)
        .agg(line_count=("line_of_credit_seqnum", "count"), first_size=("line_of_credit_size", "first"))
        .reset_index()
    )
    key = ["accession_number", "series_id"]
    merged = comparable_key_frame(ours_line, key).merge(
        comparable_key_frame(edgar, key),
        on=key,
        how="outer",
        indicator=True,
    )
    return {
        "line_rows_ours": int(len(ours)),
        "series_with_line_ours": int(len(ours_line)),
        "series_with_line_edgartools": int(len(edgar)),
        "matched_series": int((merged["_merge"] == "both").sum()),
        "institution_rows_ours": int(len(institutions)),
        "institution_rows_edgartools": int(edgar["num_institutions"].fillna(0).sum()) if len(edgar) else 0,
        "series_with_matching_institution_count": compare_group_count(
            ours_inst,
            edgar,
            ["accession_number", "series_id"],
            "institution_count",
            "num_institutions",
        ),
    }


def compare_securities_lending(
    edgar_frames: pd.DataFrame,
    ours: pd.DataFrame,
    parsed: set[str],
) -> dict[str, Any]:
    edgar = edgar_frames[edgar_frames["frame"] == "securities_lending_summary"].copy()
    ours = ours[
        ours["accession_number"].isin(parsed)
        & (ours["source_table"] == "security_lending")
    ].copy()
    edgar = with_columns(edgar, ["accession_number", "series_id", "num_securities_lending_agents"])
    ours_counts = ours.groupby(["accession_number", "series_id"], dropna=False).size().reset_index(name="agent_count")
    return {
        "security_lending_rows_ours": int(len(ours)),
        "security_lending_rows_edgartools": int(edgar["num_securities_lending_agents"].fillna(0).sum()),
        "series_with_matching_agent_count": compare_group_count(
            ours_counts,
            edgar,
            ["accession_number", "series_id"],
            "agent_count",
            "num_securities_lending_agents",
        ),
    }


def key_overlap(ours: pd.DataFrame, edgar: pd.DataFrame, key: list[str]) -> dict[str, int]:
    ours = comparable_key_frame(ours, key)
    edgar = comparable_key_frame(edgar, key)
    left = ours[key].drop_duplicates()
    right = edgar[key].drop_duplicates()
    merged = left.merge(right, on=key, how="outer", indicator=True)
    return {
        "ours_rows": int(len(ours)),
        "edgartools_rows": int(len(edgar)),
        "ours_keys": int(len(left)),
        "edgartools_keys": int(len(right)),
        "matched_keys": int((merged["_merge"] == "both").sum()),
        "only_ours_keys": int((merged["_merge"] == "left_only").sum()),
        "only_edgartools_keys": int((merged["_merge"] == "right_only").sum()),
    }


def agreement_on_merge(
    ours: pd.DataFrame,
    edgar: pd.DataFrame,
    key: list[str],
    ours_col: str,
    edgar_col: str,
) -> dict[str, int]:
    merged = comparable_key_frame(ours, key).merge(
        comparable_key_frame(edgar, key),
        on=key,
        how="inner",
        suffixes=("_ours", "_edgar"),
    )
    return agreement(merged[ours_col], merged[edgar_col])


def agreement(left: pd.Series, right: pd.Series) -> dict[str, int]:
    l_norm = left.map(normalize_scalar)
    r_norm = right.map(normalize_scalar)
    comparable = ~(l_norm.isna() & r_norm.isna())
    matched = l_norm[comparable] == r_norm[comparable]
    return {
        "compared": int(comparable.sum()),
        "matched": int(matched.sum()),
        "mismatched": int((~matched).sum()),
    }


def numeric_agreement(left: pd.Series, right: pd.Series, tolerance: Decimal = Decimal("0.01")) -> dict[str, int]:
    l_num = left.map(to_decimal)
    r_num = right.map(to_decimal)
    comparable = ~(l_num.isna() & r_num.isna())
    matches = []
    for l_val, r_val in zip(l_num[comparable], r_num[comparable]):
        if pd.isna(l_val) and pd.isna(r_val):
            matches.append(True)
        elif pd.isna(l_val) or pd.isna(r_val):
            matches.append(False)
        else:
            matches.append(abs(l_val - r_val) <= tolerance)
    return {
        "compared": int(comparable.sum()),
        "matched": int(sum(matches)),
        "mismatched": int(len(matches) - sum(matches)),
    }


def compare_group_count(
    ours: pd.DataFrame,
    edgar: pd.DataFrame,
    key: list[str],
    ours_col: str,
    edgar_col: str,
) -> dict[str, int]:
    merged = comparable_key_frame(ours, key).merge(
        comparable_key_frame(edgar[key + [edgar_col]], key),
        on=key,
        how="inner",
    )
    matched = merged[ours_col].fillna(0).astype(int) == merged[edgar_col].fillna(0).astype(int)
    return {
        "compared": int(len(merged)),
        "matched": int(matched.sum()),
        "mismatched": int((~matched).sum()),
    }


def coalesce_columns(df: pd.DataFrame, columns: list[str]) -> pd.Series:
    present = [column for column in columns if column in df.columns]
    if not present:
        return pd.Series([None] * len(df), index=df.index)
    result = df[present[0]]
    for column in present[1:]:
        result = result.combine_first(df[column])
    return result


def counts(df: pd.DataFrame, column: str) -> dict[str, int]:
    return {str(k): int(v) for k, v in df[column].fillna("<NULL>").value_counts().sort_index().items()}


def numeric_sum(series: pd.Series) -> str:
    total = Decimal("0")
    for value in series:
        dec = to_decimal(value)
        if not pd.isna(dec):
            total += dec
    return str(total)


def decimalize(row: dict[str, Any]) -> dict[str, Any]:
    return {key: dec_to_str(value) if isinstance(value, Decimal) else value for key, value in row.items()}


def dec_to_str(value: Any) -> str | None:
    return str(value) if isinstance(value, Decimal) else value


def to_decimal(value: Any) -> Decimal | Any:
    if value is None or pd.isna(value):
        return pd.NA
    if isinstance(value, Decimal):
        return value
    if isinstance(value, bool):
        return Decimal(int(value))
    try:
        return Decimal(str(value))
    except Exception:
        return pd.NA


def normalize_scalar(value: Any) -> Any:
    if value is None or pd.isna(value):
        return pd.NA
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float, Decimal)):
        return str(value)
    text = str(value).strip()
    if text.upper() == "Y":
        return True
    if text.upper() == "N":
        return False
    return " ".join(text.split()).casefold()


def read_ours(quarter: str, table_name: str) -> pd.DataFrame:
    return pd.read_parquet(REPO_ROOT / "output_ncen_polars" / "normalized" / quarter / f"{table_name}.parquet")


def comparable_key_frame(df: pd.DataFrame, key: list[str]) -> pd.DataFrame:
    result = with_columns(df.copy(), key)
    for column in key:
        result[column] = result[column].where(result[column].notna(), "")
    return result


def with_columns(df: pd.DataFrame, columns: list[str]) -> pd.DataFrame:
    for column in columns:
        if column not in df.columns:
            df[column] = pd.NA
    return df


if __name__ == "__main__":
    raise SystemExit(main())
