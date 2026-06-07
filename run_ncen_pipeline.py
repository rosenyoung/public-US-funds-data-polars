import argparse
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

from ncen_pipeline import run as ncen_run
from ncen_pipeline.paths import RAW_DIR


QUARTER_RE = re.compile(r"^[0-9]{4}q[1-4]$")


def _validate_quarter(quarter: str) -> None:
    if not QUARTER_RE.fullmatch(quarter):
        raise ValueError(
            f"Invalid quarter '{quarter}'. Expected format YYYYqQ, e.g. 2026q1."
        )


def _quarter_key(quarter: str) -> int:
    return int(quarter[:4]) * 4 + int(quarter[5])


def _validate_quarter_order(quarters: list[str]) -> None:
    ordered = sorted(quarters, key=_quarter_key)
    if quarters != ordered:
        raise ValueError(f"Quarters must be in chronological order, got {quarters}")


def _bash_executable() -> str:
    configured = os.environ.get("NCEN_BASH")
    if configured:
        return configured

    for candidate in (
        Path(r"C:/Program Files/Git/bin/bash.exe"),
        Path(r"C:/Program Files/Git/usr/bin/bash.exe"),
    ):
        if candidate.exists():
            return str(candidate)

    found = shutil.which("bash")
    if found:
        return found

    raise FileNotFoundError(
        "Could not find bash. Install Git Bash or set NCEN_BASH to bash.exe."
    )


def _download_quarter(quarter: str, email: str) -> None:
    cmd = [
        _bash_executable(),
        "A_download_ncen.sh",
        str(RAW_DIR).replace("\\", "/"),
        email,
        quarter,
    ]
    print(f"Downloading {quarter} into {RAW_DIR} ...", flush=True)
    completed = subprocess.run(cmd)
    if completed.returncode != 0:
        raise RuntimeError(
            f"Download failed for {quarter} with exit code {completed.returncode}."
        )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--quarter", action="append", required=True, dest="quarters")
    parser.add_argument("--email", default=os.environ.get("NCEN_SEC_EMAIL"))
    parser.add_argument("--skip-download", action="store_true")
    parser.add_argument("--raw-only", action="store_true")
    parser.add_argument("--normalized-only", action="store_true")
    parser.add_argument("--latest-only", action="store_true")
    parser.add_argument("--no-verify", action="store_true")
    parser.add_argument("--timing", action="store_true")
    parser.add_argument("--dta", action="store_true")
    args = parser.parse_args()

    stage_flags = [args.raw_only, args.normalized_only, args.latest_only]
    if sum(bool(flag) for flag in stage_flags) > 1:
        print(
            "ERROR: use at most one of --raw-only, --normalized-only, --latest-only.",
            file=sys.stderr,
        )
        return 2

    if args.dta and (args.raw_only or args.latest_only):
        print("ERROR: --dta requires normalized outputs.", file=sys.stderr)
        return 2

    run_raw = not args.normalized_only and not args.latest_only
    run_normalized = not args.raw_only and not args.latest_only
    run_latest = args.latest_only
    should_download = run_raw and not args.skip_download

    if should_download and not args.email:
        print("ERROR: provide --email or set NCEN_SEC_EMAIL.", file=sys.stderr)
        return 2

    timings: list[tuple[str, str, float]] = []
    try:
        for quarter in args.quarters:
            _validate_quarter(quarter)
        _validate_quarter_order(args.quarters)
        if should_download:
            for quarter in args.quarters:
                started = time.perf_counter()
                _download_quarter(quarter, args.email)
                timings.append(("download", quarter, time.perf_counter() - started))
        timings.extend(
            ncen_run.run(
                quarters=args.quarters,
                raw=run_raw,
                normalized=run_normalized,
                latest_only=run_latest,
                verify=not args.no_verify,
                write_dta=args.dta,
                timing=False,
            )
        )
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if args.timing:
        _print_timings(timings)
    print(f"Built N-CEN outputs for: {', '.join(args.quarters)}")
    return 0


def _print_timings(timings: list[tuple[str, str, float]]) -> None:
    print("=== N-CEN TIMING ===")
    for name, quarter, elapsed in timings:
        print(f"{name:<14} {quarter}: {elapsed:.1f}s")
    print(f"TOTAL: {sum(elapsed for _, _, elapsed in timings):.1f}s")


if __name__ == "__main__":
    sys.exit(main())
