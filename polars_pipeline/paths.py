import os
from pathlib import Path

"""Centralized path configuration.

Each path can be overridden with an environment variable. Defaults are rooted at
the repository checkout so fresh runs keep raw data, legacy Stata outputs, and
Polars outputs in predictable local directories.
"""

REPO_ROOT = Path(__file__).resolve().parent.parent

RAW_DIR = Path(os.environ.get("NPORT_RAW_DIR", REPO_ROOT / "raw"))
STATA_OUT_DIR = Path(os.environ.get("NPORT_STATA_OUT_DIR", REPO_ROOT / "output"))
POLARS_OUT_DIR = Path(
    os.environ.get(
        "NPORT_POLARS_OUT_DIR",
        REPO_ROOT / "output_polars",
    )
)

PROCESSED_DIR = POLARS_OUT_DIR / "processed"
CLEANED_DIR = POLARS_OUT_DIR / "cleaned"
EXTRA_DIR = POLARS_OUT_DIR / "extra"
MASTERFILE_DIR = POLARS_OUT_DIR / "masterfile"

for d in (PROCESSED_DIR, CLEANED_DIR, EXTRA_DIR, MASTERFILE_DIR):
    d.mkdir(parents=True, exist_ok=True)
