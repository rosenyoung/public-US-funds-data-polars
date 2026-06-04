# N-PORT Polars Pipeline

This repository builds research-ready SEC N-PORT masterfiles from the SEC quarterly TSV data sets. The current critical path is:

1. Download SEC TSV zips with `A_download_nport.sh`.
2. Load, clean, deduplicate, and assemble masterfiles with `polars_pipeline/`.
3. Write Stata-readable `.dta` masterfiles for downstream consumers.

The original pandas + Stata pipeline is archived under `legacy/`. See [legacy/README_LEGACY.md](legacy/README_LEGACY.md) if you need to reproduce the historical workflow.

## Quick Start

Install dependencies:

```powershell
uv sync
```

Build one quarter:

```powershell
uv run python run_pipeline.py --quarter 2024q4 --email you@institution.edu
```

Build multiple quarters in chronological order:

```powershell
uv run python run_pipeline.py --quarter 2024q4 --quarter 2025q1 --email you@institution.edu
```

You can also set the SEC contact email once:

```powershell
$env:NPORT_SEC_EMAIL = "you@institution.edu"
uv run python run_pipeline.py --quarter 2025q1
```

Use `--no-verify` when building on a fresh machine without legacy Stata baseline files:

```powershell
uv run python run_pipeline.py --quarter 2025q1 --no-verify
```

## Outputs

Polars outputs are written under `output_polars/`:

- `output_polars/processed/<receipt-quarter>.parquet`
- `output_polars/cleaned/<portfolio-quarter>.parquet`
- `output_polars/extra/nport_unique_portfolio_holdings.parquet`
- `output_polars/extra/nport_unique_report_fund_map.parquet`
- `output_polars/masterfile/<quarter>.parquet`
- `output_polars/masterfile/<quarter>.dta`

The `.dta` masterfiles are Stata-readable handoff files. Intermediate data stays in Parquet.

## Paths

All runtime paths are centralized in `polars_pipeline/paths.py` and can be overridden:

- `NPORT_RAW_DIR`: raw SEC TSV directory, default `raw/`
- `NPORT_STATA_OUT_DIR`: optional legacy Stata baseline directory, default `output/`
- `NPORT_POLARS_OUT_DIR`: Polars output directory, default `output_polars/`

## Performance

The Polars rewrite processes the two-quarter parity test (`2024q4`, `2025q1`) in 211.1 seconds of pipeline wall-clock time, compared with about 84 minutes for the original pandas + Stata critical path, or about 24x faster on the benchmark machine.

See [benchmark/results.md](benchmark/results.md) for the step-level timing table and hardware details.

## Parity Checks

When legacy Stata outputs are available, compare Polars outputs against them:

```powershell
uv run python compare/compare_unique_holdings.py
uv run python compare/compare_masterfile.py --quarter 2024q4
uv run python compare/compare_masterfile.py --quarter 2025q1
```

Each script prints `PARITY: OK` on success (`UNIQUE_HOLDINGS PARITY: OK` for the unique holdings compare).
