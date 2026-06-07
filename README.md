# N-PORT Polars Pipeline

This project is a Polars port of [global-capital-allocation-project/public-US-funds-data](https://github.com/global-capital-allocation-project/public-US-funds-data). The original was a pandas + Stata pipeline; this rewrite replaces the building-side critical path with Polars, producing the same SEC N-PORT masterfile outputs from the same raw inputs — parity-verified bit-for-bit on adjacent quarters — but ~24× faster (see [benchmark/results.md](benchmark/results.md)).

Stata is no longer required to *build* masterfiles. It remains as one output format (`.dta`) for downstream consumers who run regressions in Stata.

## What it does

1. Downloads SEC quarterly N-PORT TSV data sets via `A_download_nport.sh`.
2. Loads, cleans, deduplicates (within-quarter NPORT-P/A supersession and cross-quarter newest-filing dedup), and assembles per-quarter masterfiles via `polars_pipeline/`.
3. Writes Parquet masterfiles to `output_polars/`, with optional Stata-readable `.dta` exports.

## N-CEN Pipeline

This project also includes an SEC Form N-CEN pipeline for annual fund census
data. See [docs/ncen.md](docs/ncen.md) for setup, CLI examples, outputs, and
latest-flag semantics. The normalized table contract lives in
[docs/ncen_tables.md](docs/ncen_tables.md).

## Installation

### 1. Install uv

[uv](https://docs.astral.sh/uv/) is a fast Python package manager that handles the virtual environment and exact dependency pinning for you.

**Windows (PowerShell):**
```powershell
irm https://astral.sh/uv/install.ps1 | iex
```

**macOS / Linux:**
```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

### 2. Clone and sync

```bash
git clone https://github.com/rosenyoung/public-US-funds-data-polars.git
cd public-US-funds-data-polars
uv sync
```

`uv sync` reads `pyproject.toml` and `uv.lock` and provisions a `.venv/` with exactly the pinned dependencies (`pandas`, `polars`, `pyreadstat`). No manual activation needed — `uv run` resolves the venv for you.

### 3. Bash (for the download step)

`A_download_nport.sh` uses `bash` + `curl` + `unzip`.

- **macOS / Linux:** already present.
- **Windows:** install [Git for Windows](https://git-scm.com/download/win) — Git Bash bundles `curl` and `unzip`. The orchestrator auto-detects the standard Git Bash install path; set `NPORT_BASH` if you have a non-default location.

## Configuration

### SEC contact email (required)

SEC's fair-access policy requires every automated request to identify itself with a real, monitored contact email in the User-Agent header. **No registration is needed**, but the email is enforced — use something you actually read, not a throwaway. Two ways to provide it:

**Per-invocation flag:**
```bash
uv run python run_pipeline.py --quarter 2024q4 --email you@institution.edu
```

**Or as an environment variable:**
```bash
# Linux / macOS
export NPORT_SEC_EMAIL="you@institution.edu"

# Windows PowerShell
$env:NPORT_SEC_EMAIL = "you@institution.edu"
```

### Path overrides (optional)

All runtime paths default to subdirectories of the repo root. Override via env vars (e.g. to point at a shared data drive):

| Variable | Default | Purpose |
|---|---|---|
| `NPORT_RAW_DIR` | `raw/` | Raw SEC TSV directory |
| `NPORT_POLARS_OUT_DIR` | `output_polars/` | Polars output root |
| `NPORT_STATA_OUT_DIR` | `output/` | Optional Stata baseline (for parity-check scripts) |
| `NPORT_BASH` | auto-detected | Path to `bash.exe` on Windows if not standard |

Resolution logic lives in `polars_pipeline/paths.py`.

## Running the pipeline

### One quarter

```bash
uv run python run_pipeline.py --quarter 2024q4 --email you@institution.edu
```

Downloads the `2024q4` zip, processes through the full pipeline, and writes the masterfile to `output_polars/masterfile/`.

### Multiple quarters

Pass `--quarter` repeatedly. **Order must be chronological** (the orchestrator hard-fails on reversed order):

```bash
uv run python run_pipeline.py --quarter 2024q4 --quarter 2025q1
```

This exercises the cross-quarter dedup — NPORT-P filings in an earlier batch get superseded by NPORT-P/A amendments in a later batch.

### Skip parity verification

By default, `run_pipeline.py` checks each step against a Stata baseline at `$NPORT_STATA_OUT_DIR`. On a fresh machine without that baseline, use `--no-verify`:

```bash
uv run python run_pipeline.py --quarter 2024q4 --no-verify
```

Internal sanity checks (row counts, key uniqueness) still fire.

### Measure step timing

Add `--timing` to print per-step wall-clock:

```bash
uv run python run_pipeline.py --quarter 2024q4 --quarter 2025q1 --timing
```

### Skip Stata `.dta` exports

Add `--no-dta` for parquet-only production runs:

```bash
uv run python run_pipeline.py --quarter 2024q4 --no-verify --no-dta
```

This prevents new `.dta` masterfile writes. It does not delete existing `.dta` files.

## Outputs

Polars outputs live under `output_polars/`:

| Path | Format | Purpose |
|---|---|---|
| `processed/<receipt-quarter>.parquet` | Parquet | After joining the 5 raw TSVs |
| `cleaned/<portfolio-quarter>.parquet` | Parquet | After within-quarter NPORT-P/A supersession |
| `extra/nport_unique_portfolio_holdings.parquet` | Parquet | After cross-quarter newest-filing dedup |
| `extra/nport_unique_report_fund_map.parquet` | Parquet | Accession-number map |
| `masterfile/<quarter>.parquet` | Parquet | Final canonical masterfile |
| `masterfile/<quarter>.dta` | Stata `.dta` | Optional export unless `--no-dta` is set |

### Quarter labels

SEC names each zip by its *receipt* quarter (when filings were submitted). The dominant *portfolio-report* quarter inside is typically one back, but a single zip can contain multiple report quarters (early filings of the current quarter, amendments of older quarters). The pipeline preserves both labelings — `cleaned/` files are named by the dominant portfolio quarter; `masterfile/` files use the zip label and filter rows by `quarter_report`. This matches the original pipeline exactly.

## Performance

The Polars rewrite processes the two-quarter parity test (`2024q4 + 2025q1`, 10.9 million unique-holding rows after dedup) in **211.1 seconds** of pipeline wall-clock, vs ~84 minutes for the original pandas + Stata critical path — **~24× faster** on the benchmark machine.

Full per-step table and hardware details: [benchmark/results.md](benchmark/results.md).

## Parity checks against the original pipeline

If you have the original pandas + Stata pipeline outputs at `$NPORT_STATA_OUT_DIR` (either from a fresh run of the legacy code or from a parity-verified source), three scripts compare Polars output against them:

```bash
uv run python compare/compare_unique_holdings.py
uv run python compare/compare_masterfile.py --quarter 2024q4
uv run python compare/compare_masterfile.py --quarter 2025q1
```

Each prints `PARITY: OK` (or `UNIQUE_HOLDINGS PARITY: OK`) when row counts, schemas, key uniqueness, and every column's values agree. The Polars rewrite was developed against these gates.

## Recovering the original Stata + pandas pipeline

The legacy `B_processing_functions_nport.py`, `C_nport_build.py`, `D_clean_quarters.do`, `E_unique_portfolio_holdings.do`, `F_masterfile_quarters.do`, and `NPORT_Master.do` are preserved in git history but no longer ship in the working tree. To recover:

```bash
# View a single file at the pre-archive state
git show 3f2750f:legacy/NPORT_Master.do

# Restore the whole legacy/ folder into the working tree
git checkout 3f2750f -- legacy/
```

Commit `3f2750f` is the last point where `legacy/` was committed.
