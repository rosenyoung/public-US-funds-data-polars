# N-CEN Pipeline

The N-CEN pipeline downloads SEC quarterly Form N-CEN data set ZIP files,
preserves every SEC TSV table as raw Parquet, and builds normalized census-level
tables for filings, registrants, funds, service providers, brokers, ETFs, credit
arrangements, securities lending, directors, and UIT records.

The normalized table dictionary is maintained separately in
[ncen_tables.md](ncen_tables.md).

## Install

Use the same project setup as the N-PORT pipeline:

```bash
uv sync
```

The download step requires Bash, `curl`, and `unzip`. On Windows, Git Bash is
auto-detected from the standard Git for Windows install path; set `NCEN_BASH`
for a custom path.

## Configuration

Provide an SEC fair-access email either by flag or environment variable:

```bash
uv run python run_ncen_pipeline.py --quarter 2026q1 --email you@institution.edu
```

```bash
export NCEN_SEC_EMAIL="you@institution.edu"
```

Optional path overrides:

| Variable | Default | Purpose |
|---|---|---|
| `NCEN_RAW_DIR` | `raw_ncen/` | Downloaded ZIPs and extracted SEC TSVs |
| `NCEN_POLARS_OUT_DIR` | `output_ncen_polars/` | Raw, normalized, latest-only, and Stata outputs |
| `NCEN_BASH` | auto-detected | Bash executable path |

## Examples

One quarter end-to-end:

```bash
uv run python run_ncen_pipeline.py --quarter 2026q1 --email you@institution.edu
```

Two quarters, in chronological order:

```bash
uv run python run_ncen_pipeline.py --quarter 2018q3 --quarter 2026q1 --email you@institution.edu
```

Fresh checkout without validation/baseline refresh:

```bash
uv run python run_ncen_pipeline.py --quarter 2026q1 --email you@institution.edu --no-verify
```

## CLI Flags

| Flag | Behavior |
|---|---|
| `--raw-only` | Download/extract if needed, load raw TSVs to Parquet, and stop before normalized outputs. |
| `--normalized-only` | Rebuild normalized outputs from existing raw Parquet; no download or raw reload. |
| `--latest-only` | Build latest-only Parquet views from existing normalized outputs under `output_ncen_polars/latest/`. |
| `--skip-download` | Use already extracted SEC TSVs under `raw_ncen/`. |
| `--no-verify` | Skip raw validation and baseline JSON refresh. Normalized build-time checks still run. |
| `--timing` | Print per-step wall-clock timings. |
| `--dta` | Opt-in Stata `.dta` export of every normalized table. Default is Parquet-only. |

`--raw-only`, `--normalized-only`, and `--latest-only` are mutually exclusive.

## Outputs

| Path | Purpose |
|---|---|
| `output_ncen_polars/raw_tables/<quarter>/` | One all-string Parquet file per SEC TSV. |
| `output_ncen_polars/normalized/<quarter>/` | Full normalized N-CEN tables. |
| `output_ncen_polars/latest/<quarter>/` | Latest-only filtered normalized tables, when requested. |
| `output_ncen_polars/dta/<quarter>/` | Opt-in Stata exports, when `--dta` is supplied. |
| `benchmark/ncen_<quarter>_baseline.json` | Raw row counts and SEC-declared PK uniqueness flags. |

## Latest Flags

N-CEN uses two latest flags because accession-level and fund-level amendment
semantics can differ:

- `latest_filing_flag_accession` appears on accession-grain outputs.
- `latest_filing_flag_fund` appears on fund-grain outputs.

Rows are never dropped from the full normalized outputs. Use `--latest-only` to
write filtered views.

## Stata Export

`.dta` export is opt-in:

```bash
uv run python run_ncen_pipeline.py --quarter 2026q1 --skip-download --normalized-only --dta
```

Parquet column names are preserved in the main outputs. Stata exports use
Stata-safe variable names and store the original Parquet column names as Stata
variable labels.
