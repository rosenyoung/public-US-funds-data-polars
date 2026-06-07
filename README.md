# Public US Funds Data — Polars Pipeline

Polars-based pipelines for building research-ready datasets from SEC quarterly filings. Currently supports two form types:

| Form | What it contains | Pipeline | Data available from |
|---|---|---|---|
| **N-PORT** | Quarterly portfolio holdings (every security held by every registered fund) | `run_pipeline.py` | 2019-Q4 |
| **N-CEN** | Annual fund census (registrant info, service providers, brokers, ETF details, credit facilities, securities lending) | `run_ncen_pipeline.py` | 2018-Q3 |

Both pipelines download SEC DERA quarterly data-set ZIPs, load TSVs with Polars (lazy scans, all-string raw preservation), validate and normalize, and write Parquet outputs with optional Stata `.dta` exports. No Stata or pandas is required to build.

This project started as a Polars port of [global-capital-allocation-project/public-US-funds-data](https://github.com/global-capital-allocation-project/public-US-funds-data). The N-PORT pipeline is parity-verified bit-for-bit against the original pandas + Stata output — and ~24× faster (see [benchmark/results.md](benchmark/results.md)).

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

Both download scripts (`A_download_nport.sh`, `A_download_ncen.sh`) use `bash` + `curl` + `unzip`.

- **macOS / Linux:** already present.
- **Windows:** install [Git for Windows](https://git-scm.com/download/win) — Git Bash bundles `curl` and `unzip`. The orchestrators auto-detect the standard Git Bash install path; set `NPORT_BASH` / `NCEN_BASH` if you have a non-default location.

## Configuration

### SEC contact email (required)

SEC's fair-access policy requires every automated request to identify itself with a real, monitored contact email in the User-Agent header. **No registration is needed**, but the email is enforced — use something you actually read, not a throwaway. Two ways to provide it:

**Per-invocation flag:**
```bash
uv run python run_pipeline.py --quarter 2024q4 --email you@institution.edu
uv run python run_ncen_pipeline.py --quarter 2026q1 --email you@institution.edu
```

**Or as an environment variable:**
```bash
# Linux / macOS
export NPORT_SEC_EMAIL="you@institution.edu"
export NCEN_SEC_EMAIL="you@institution.edu"

# Windows PowerShell
$env:NPORT_SEC_EMAIL = "you@institution.edu"
$env:NCEN_SEC_EMAIL = "you@institution.edu"
```

### Path overrides (optional)

All runtime paths default to subdirectories of the repo root. Override via env vars (e.g. to point at a shared data drive):

**N-PORT:**

| Variable | Default | Purpose |
|---|---|---|
| `NPORT_RAW_DIR` | `raw/` | Raw SEC TSV directory |
| `NPORT_POLARS_OUT_DIR` | `output_polars/` | Polars output root |
| `NPORT_STATA_OUT_DIR` | `output/` | Optional Stata baseline (for parity-check scripts) |
| `NPORT_BASH` | auto-detected | Path to `bash.exe` on Windows |

**N-CEN:**

| Variable | Default | Purpose |
|---|---|---|
| `NCEN_RAW_DIR` | `raw_ncen/` | Raw SEC TSV directory |
| `NCEN_POLARS_OUT_DIR` | `output_ncen_polars/` | N-CEN output root |
| `NCEN_BASH` | auto-detected | Path to `bash.exe` on Windows |

---

## N-PORT Pipeline

### Quick start

```bash
# One quarter (2024-Q4 portfolio holdings)
uv run python run_pipeline.py --quarter 2024q4 --email you@institution.edu

# Two quarters with cross-quarter dedup
uv run python run_pipeline.py --quarter 2024q4 --quarter 2025q1
```

Quarters must be in **chronological order**. The orchestrator hard-fails on reversed order.

### CLI flags

| Flag | Effect |
|---|---|
| `--no-verify` | Skip parity checks against the Stata baseline (use on fresh machines) |
| `--no-dta` | Skip `.dta` exports (parquet-only) |
| `--timing` | Print per-step wall-clock |

### Outputs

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

SEC names each zip by its *receipt* quarter (when filings were submitted). The dominant *portfolio-report* quarter inside is typically one back, but a single zip can contain multiple report quarters. The pipeline preserves both labelings — `cleaned/` files are named by the dominant portfolio quarter; `masterfile/` files use the zip label and filter rows by `quarter_report`.

### Performance

The Polars rewrite processes the two-quarter parity test (`2024q4 + 2025q1`, 10.9 million unique-holding rows after dedup) in **211.1 seconds** of pipeline wall-clock, vs ~84 minutes for the original pandas + Stata critical path — **~24× faster** on the benchmark machine.

Full per-step table and hardware details: [benchmark/results.md](benchmark/results.md).

### Parity checks

If you have the original pandas + Stata pipeline outputs at `$NPORT_STATA_OUT_DIR`, three scripts compare Polars output against them:

```bash
uv run python compare/compare_unique_holdings.py
uv run python compare/compare_masterfile.py --quarter 2024q4
uv run python compare/compare_masterfile.py --quarter 2025q1
```

Each prints `PARITY: OK` when row counts, schemas, key uniqueness, and every column's values agree.

---

## N-CEN Pipeline

N-CEN is SEC Form N-CEN — an annual operational census filed by registered investment companies. It covers registrant identity, fund characteristics, service providers (advisers, custodians, transfer agents), broker relationships, ETF mechanics, credit facilities, securities lending, directors, and UITs.

### Quick start

```bash
# One quarter
uv run python run_ncen_pipeline.py --quarter 2026q1 --email you@institution.edu

# Two quarters
uv run python run_ncen_pipeline.py --quarter 2018q3 --quarter 2026q1
```

### CLI flags

| Flag | Effect |
|---|---|
| `--raw-only` | Stop after raw Parquet preservation (no normalization) |
| `--normalized-only` | Skip download, run normalization only |
| `--latest-only` | Write only latest-filing rows to normalized outputs |
| `--dta` | Opt-in Stata `.dta` export of all 17 normalized tables |
| `--timing` | Print per-step wall-clock |
| `--skip-download` | Skip download step (use existing raw data) |

### Outputs

N-CEN produces 17 normalized analysis tables per quarter under `output_ncen_polars/normalized/<quarter>/`:

| Table | Grain | Description |
|---|---|---|
| `ncen_submission` | Accession | Filing metadata, dates, type |
| `ncen_registrants` | Accession | Registrant identity, address, governance flags |
| `ncen_funds` | Fund | Fund characteristics, returns, asset totals, fee/NAV fields |
| `ncen_service_providers` | Fund | Advisers, custodians, transfer agents, pricing services, admins |
| `ncen_brokers` | Fund | Broker-dealers, brokers, principal transactions |
| `ncen_etfs` | Fund | ETF mechanics and fee structure |
| `ncen_authorized_participants` | Fund | ETF authorized participants |
| `ncen_security_exchanges` | Fund | Exchange and ticker relationships |
| `ncen_shares_outstanding` | Fund | Class and ticker detail |
| `ncen_lines_of_credit` | Fund | Credit facility details |
| `ncen_line_of_credit_institutions` | Fund | Lending institutions per credit line |
| `ncen_credit_users` | Many-to-many | Borrowers per credit line (line-owner × borrower) |
| `ncen_interfund_lending` | Fund | Interfund lending arrangements |
| `ncen_interfund_borrowing` | Fund | Interfund borrowing arrangements |
| `ncen_securities_lending` | Fund | Securities lending activity and agents |
| `ncen_directors` | Accession | Board directors and CRD numbers |
| `ncen_uit` | Accession | Unit investment trust data |

Raw SEC TSVs are also preserved as all-string Parquet files under `output_ncen_polars/raw_tables/<quarter>/`.

Each normalized table carries a `latest_filing_flag` column (accession-grain or fund-grain as appropriate) for filtering to the most recent filing per registrant-period.

Full details: [docs/ncen.md](docs/ncen.md) | Table dictionary: [docs/ncen_tables.md](docs/ncen_tables.md)

---

## Recovering the original Stata + pandas pipeline

The legacy N-PORT scripts (`B_processing_functions_nport.py`, `C_nport_build.py`, `D_clean_quarters.do`, `E_unique_portfolio_holdings.do`, `F_masterfile_quarters.do`, and `NPORT_Master.do`) are preserved in git history but no longer ship in the working tree. To recover:

```bash
# View a single file at the pre-archive state
git show 3f2750f:legacy/NPORT_Master.do

# Restore the whole legacy/ folder into the working tree
git checkout 3f2750f -- legacy/
```

Commit `3f2750f` is the last point where `legacy/` was committed.
