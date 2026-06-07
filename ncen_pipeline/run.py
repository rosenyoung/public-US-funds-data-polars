from __future__ import annotations

import time

from ncen_pipeline import load_raw, normalize, validate
from ncen_pipeline.paths import DTA_DIR, LATEST_DIR, NORMALIZED_DIR, RAW_TABLES_DIR


def run(
    quarters: list[str],
    *,
    raw: bool = True,
    normalized: bool = True,
    latest_only: bool = False,
    verify: bool = True,
    write_dta: bool = False,
    timing: bool = False,
) -> list[tuple[str, str, float]]:
    timings: list[tuple[str, str, float]] = []
    for quarter in quarters:
        if raw:
            def _load_raw() -> None:
                print(f"Loading N-CEN raw TSVs for {quarter} ...", flush=True)
                counts = load_raw.load_quarter(quarter)
                print(
                    f"Wrote {len(counts)} raw tables for {quarter} to "
                    f"{RAW_TABLES_DIR / quarter}",
                    flush=True,
                )

            _run_timed(timings, "raw_load", quarter, _load_raw)

            if verify:
                def _validate_raw() -> None:
                    print(f"Validating N-CEN raw tables for {quarter} ...", flush=True)
                    baseline = validate.validate_quarter(quarter)
                    baseline_path = validate.write_baseline(quarter, baseline)
                    print(f"Wrote baseline: {baseline_path}", flush=True)

                _run_timed(timings, "raw_validate", quarter, _validate_raw)
            else:
                print(f"Skipped raw validation for {quarter} (--no-verify).", flush=True)

        if normalized:
            def _normalize() -> None:
                print(f"Building N-CEN normalized tables for {quarter} ...", flush=True)
                summary = normalize.run(quarter)
                print(
                    f"Wrote normalized tables for {quarter} to "
                    f"{NORMALIZED_DIR / quarter}",
                    flush=True,
                )
                _print_verify_summary(quarter, summary)

            _run_timed(timings, "normalize", quarter, _normalize)

            if latest_only:
                def _latest() -> None:
                    counts = normalize.write_latest_only_outputs(quarter)
                    print(f"Wrote latest-only tables for {quarter} to {LATEST_DIR / quarter}")
                    for table_name, row_count in counts.items():
                        print(f"{quarter} latest {table_name}: rows={row_count:,}")

                _run_timed(timings, "latest_only", quarter, _latest)

            if write_dta:
                def _dta() -> None:
                    written = normalize.write_normalized_dta_outputs(quarter)
                    print(f"Wrote {len(written)} N-CEN .dta files to {DTA_DIR / quarter}")

                _run_timed(timings, "write_dta", quarter, _dta)

        elif latest_only:
            def _latest_only_existing() -> None:
                counts = normalize.write_latest_only_outputs(quarter)
                print(f"Wrote latest-only tables for {quarter} to {LATEST_DIR / quarter}")
                for table_name, row_count in counts.items():
                    print(f"{quarter} latest {table_name}: rows={row_count:,}")

            _run_timed(timings, "latest_only", quarter, _latest_only_existing)

    if timing:
        _print_timings(timings)
    return timings


def _print_verify_summary(quarter: str, summary: normalize.Phase2VerifySummary) -> None:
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


def _run_timed(
    timings: list[tuple[str, str, float]],
    name: str,
    quarter: str,
    func,
) -> None:
    started = time.perf_counter()
    func()
    timings.append((name, quarter, time.perf_counter() - started))


def _print_timings(timings: list[tuple[str, str, float]]) -> None:
    print("=== N-CEN TIMING ===")
    for name, quarter, elapsed in timings:
        print(f"{name:<14} {quarter}: {elapsed:.1f}s")
    print(f"TOTAL: {sum(elapsed for _, _, elapsed in timings):.1f}s")
