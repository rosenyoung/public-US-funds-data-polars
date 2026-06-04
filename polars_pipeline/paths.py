import os
from pathlib import Path


# Original repo (sibling of this worktree) holds raw inputs and Stata outputs.
SIBLING = Path(r"E:/GitHub/public-US-funds-data")

RAW_DIR = Path(os.environ.get("NPORT_RAW_DIR", SIBLING / "raw"))
STATA_OUT_DIR = Path(os.environ.get("NPORT_STATA_OUT_DIR", SIBLING / "output"))
POLARS_OUT_DIR = Path(
    os.environ.get(
        "NPORT_POLARS_OUT_DIR",
        Path(__file__).resolve().parent.parent / "output_polars",
    )
)

PROCESSED_DIR = POLARS_OUT_DIR / "processed"
CLEANED_DIR = POLARS_OUT_DIR / "cleaned"
EXTRA_DIR = POLARS_OUT_DIR / "extra"
MASTERFILE_DIR = POLARS_OUT_DIR / "masterfile"

for d in (PROCESSED_DIR, CLEANED_DIR, EXTRA_DIR, MASTERFILE_DIR):
    d.mkdir(parents=True, exist_ok=True)
