import argparse
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

from polars_pipeline import run as polars_run
from polars_pipeline.paths import MASTERFILE_DIR, RAW_DIR


QUARTER_RE = re.compile(r"^[0-9]{4}q[1-4]$")


def _validate_quarter(quarter: str) -> None:
    if not QUARTER_RE.fullmatch(quarter):
        raise ValueError(
            f"Invalid quarter '{quarter}'. Expected format YYYYqQ, e.g. 2025q1."
        )


def _quarter_key(quarter: str) -> int:
    return int(quarter[:4]) * 4 + int(quarter[5])


def _validate_quarter_order(quarters: list[str]) -> None:
    ordered = sorted(quarters, key=_quarter_key)
    if quarters != ordered:
        raise ValueError(f"Quarters must be in chronological order, got {quarters}")


def _bash_executable() -> str:
    configured = os.environ.get("NPORT_BASH")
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
        "Could not find bash. Install Git Bash or set NPORT_BASH to bash.exe."
    )


def _download_quarter(quarter: str, email: str) -> None:
    cmd = [
        _bash_executable(),
        "A_download_nport.sh",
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
    parser.add_argument("--email", default=os.environ.get("NPORT_SEC_EMAIL"))
    parser.add_argument("--no-verify", action="store_true")
    parser.add_argument("--no-dta", action="store_true")
    parser.add_argument("--timing", action="store_true")
    args = parser.parse_args()

    if not args.email:
        print("ERROR: provide --email or set NPORT_SEC_EMAIL.", file=sys.stderr)
        return 2

    try:
        for quarter in args.quarters:
            _validate_quarter(quarter)
        _validate_quarter_order(args.quarters)
        for quarter in args.quarters:
            _download_quarter(quarter, args.email)
        polars_run.run(
            quarters=args.quarters,
            timing=args.timing,
            verify=not args.no_verify,
            write_dta=not args.no_dta,
        )
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    print(
        f"Built masterfiles for: {', '.join(args.quarters)} -> {MASTERFILE_DIR}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
