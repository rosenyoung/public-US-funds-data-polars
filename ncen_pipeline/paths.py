import os
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parent.parent

RAW_DIR = Path(os.environ.get("NCEN_RAW_DIR", REPO_ROOT / "raw_ncen"))
POLARS_OUT_DIR = Path(
    os.environ.get("NCEN_POLARS_OUT_DIR", REPO_ROOT / "output_ncen_polars")
)
RAW_TABLES_DIR = POLARS_OUT_DIR / "raw_tables"
NORMALIZED_DIR = POLARS_OUT_DIR / "normalized"
LATEST_DIR = POLARS_OUT_DIR / "latest"
DTA_DIR = POLARS_OUT_DIR / "dta"
METADATA_DIR = POLARS_OUT_DIR / "metadata"
BENCHMARK_DIR = REPO_ROOT / "benchmark"

for d in (
    RAW_DIR,
    RAW_TABLES_DIR,
    NORMALIZED_DIR,
    LATEST_DIR,
    DTA_DIR,
    METADATA_DIR,
    BENCHMARK_DIR,
):
    d.mkdir(parents=True, exist_ok=True)
