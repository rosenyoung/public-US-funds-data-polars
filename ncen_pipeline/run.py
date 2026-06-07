from __future__ import annotations

from ncen_pipeline import load_raw, validate
from ncen_pipeline.paths import RAW_TABLES_DIR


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
