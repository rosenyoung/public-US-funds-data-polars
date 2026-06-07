from __future__ import annotations

from ncen_pipeline import load_raw, normalize, validate
from ncen_pipeline.paths import NORMALIZED_DIR, RAW_TABLES_DIR


def run(quarters: list[str]) -> None:
    for quarter in quarters:
        print(f"Loading N-CEN raw TSVs for {quarter} ...", flush=True)
        counts = load_raw.load_quarter(quarter)
        print(
            f"Wrote {len(counts)} raw tables for {quarter} to "
            f"{RAW_TABLES_DIR / quarter}",
            flush=True,
        )

        print(f"Validating N-CEN raw tables for {quarter} ...", flush=True)
        baseline = validate.validate_quarter(quarter)
        baseline_path = validate.write_baseline(quarter, baseline)
        print(f"Wrote baseline: {baseline_path}", flush=True)

        print(f"Building N-CEN normalized tables for {quarter} ...", flush=True)
        summary = normalize.run(quarter)
        print(
            f"Wrote normalized tables for {quarter} to "
            f"{NORMALIZED_DIR / quarter}",
            flush=True,
        )
        for table_name, row_count in summary.row_counts.items():
            print(f"{quarter} {table_name}: rows={row_count:,}", flush=True)
        print(
            f"{quarter} latest flag null counts: {summary.latest_null_flags}",
            flush=True,
        )
        print(
            f"{quarter} latest flag TRUE counts: {summary.latest_true_counts}",
            flush=True,
        )
        print(
            f"{quarter} latest flag divergence rows: "
            f"{summary.latest_flag_divergence:,}",
            flush=True,
        )
        if summary.empirical_pk_violations:
            print(
                f"WARN: normalized empirical PK violations for {quarter}: "
                f"{summary.empirical_pk_violations}",
                flush=True,
            )
        if summary.fund_orphans:
            print(
                f"WARN: normalized fund_id orphan counts for {quarter}: "
                f"{summary.fund_orphans}",
                flush=True,
            )
