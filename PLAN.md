# Polars Rewrite — Execution Plan for Codex

You are the executor. A human planner has decomposed the work into 7 steps with explicit verify gates. Do not skip the gates. Treat the existing Stata pipeline output as the **ground truth** — your job is to produce a Polars pipeline that matches it.

---

## 1. Context

This repo has a working Stata + Python pipeline that turns SEC N-PORT TSVs into research-ready Stata masterfiles. The pipeline is documented in `README.md` and orchestrated by `NPORT_Master.do`.

The existing pipeline has already been run for one quarter (`2025q1`, which holds 2024-Q4 portfolio data). The Stata-produced outputs are on disk at the **original** repo path (this is a git worktree — the Stata outputs live in the original workdir, not here):

```
E:/GitHub/public-US-funds-data/raw/2025q1/*.tsv                              <- raw inputs
E:/GitHub/public-US-funds-data/output/processed/2025q1.dta                   <- after Python load+enrich
E:/GitHub/public-US-funds-data/output/cleaned/2024q4.dta                     <- after D_clean_quarters.do
E:/GitHub/public-US-funds-data/output/extra/nport_unique_portfolio_holdings.dta
E:/GitHub/public-US-funds-data/output/extra/nport_unique_report_fund_map.dta
E:/GitHub/public-US-funds-data/output/masterfile/2025q1.dta                  <- THE PARITY TARGET
```

Your task: build `polars_pipeline/` + `compare/` in this worktree, run them against the same raw data, and demonstrate parity with `masterfile/2025q1.dta`.

---

## 2. Rules — apply on every file

These are non-negotiable. They come from the human's coding-style spec.

1. **Polars over pandas.** Use pandas only at I/O boundaries that require it (e.g., reading `.dta` via `pyreadstat` returns a pandas DataFrame which you then convert with `pl.from_pandas`). Never do transformations in pandas.
2. **LazyFrame** for the TSV scans (440 MB of raw input) and the cross-quarter append in step 3. Materialize with `.collect()` only at the end of a logical chunk.
3. **Plain top-to-bottom script flow** inside each module. Do not wrap core transformations in many small functions — intermediate DataFrames must be inspectable in a REPL. Functions are for genuinely repeated utilities only (e.g., the validation regexes).
4. **`.parquet` for intermediates**, `.dta` only when handing off to Stata. The final masterfile is the only `.dta` you write.
5. **Path discipline.** Every path comes from `polars_pipeline/paths.py`. No string literal paths in transformation modules.
6. **`c = pl.col`** alias defined in `polars_pipeline/_utils.py` and imported. Use it throughout.
7. **Validation after every merge**: assert row count, assert key uniqueness on the documented grain, print a one-line summary of `(rows, unique-key count)`.
8. **Holdings cell uniqueness** is `(accession_number, holding_id)` after step 1, and `(fund_key, report_date)` for the "latest filing" reduction in step 3. Enforce these explicitly via `.unique(subset=..., keep="...")` after a deterministic sort, not via implicit `.sum()`.

### Don't do these

- Don't introduce a `myfunctions.py` import. The user's personal toolkit isn't available here; provide a local `_utils.py` equivalent.
- Don't use `pd.read_csv`, `pd.read_stata`, or pandas `merge` anywhere in `polars_pipeline/`. The only pandas you touch is the DataFrame returned by `pyreadstat.read_dta`, immediately converted to Polars.
- Don't write `.dta` for intermediates.
- Don't introduce new dependencies. The locked set is `pandas, polars, pyreadstat` (see `pyproject.toml`).

---

## 3. Path conventions

Implement `polars_pipeline/paths.py` so every directory comes from an env var with a default. This lets the parity run point at the existing Stata outputs in the original workdir.

```python
import os
from pathlib import Path

# Original repo (sibling of this worktree) holds raw inputs and Stata outputs.
SIBLING = Path(r"E:/GitHub/public-US-funds-data")

RAW_DIR        = Path(os.environ.get("NPORT_RAW_DIR",        SIBLING / "raw"))
STATA_OUT_DIR  = Path(os.environ.get("NPORT_STATA_OUT_DIR",  SIBLING / "output"))
POLARS_OUT_DIR = Path(os.environ.get("NPORT_POLARS_OUT_DIR", Path(__file__).resolve().parent.parent / "output_polars"))

PROCESSED_DIR  = POLARS_OUT_DIR / "processed"
CLEANED_DIR    = POLARS_OUT_DIR / "cleaned"
EXTRA_DIR      = POLARS_OUT_DIR / "extra"
MASTERFILE_DIR = POLARS_OUT_DIR / "masterfile"

for d in (PROCESSED_DIR, CLEANED_DIR, EXTRA_DIR, MASTERFILE_DIR):
    d.mkdir(parents=True, exist_ok=True)
```

Polars outputs land at `<worktree>/output_polars/...` so they don't collide with the Stata outputs.

---

## 4. The 7 steps

Each step has a **deliverable** and a **verify gate**. Do not advance to the next step until the gate passes. Print the gate result to stdout in a tagged block:

```
=== STEP N VERIFY ===
rows: <n>          (stata: <m>, delta: <d>)
key: (a, b) unique: <True/False>
extra checks: ...
=====================
```

### Step 0 — Bootstrap

**Deliverable.** Create:
- `polars_pipeline/__init__.py` (empty)
- `polars_pipeline/paths.py` (per §3)
- `polars_pipeline/_utils.py` — defines `c = pl.col`, `NA_VALUES` (copy from `B_processing_functions_nport.py:13-17`), tiny `report_unique(df, keys, name)` helper that asserts uniqueness and prints `(rows, unique-key count)`.

**Verify.** `uv run python -c "from polars_pipeline.paths import RAW_DIR, STATA_OUT_DIR, POLARS_OUT_DIR; from polars_pipeline._utils import c, NA_VALUES; print(RAW_DIR.exists())"` prints `True`.

---

### Step 1 — Port `B_processing_functions_nport.py` + `C_nport_build.py`

**Reference.** Original Python pipeline:
- `B_processing_functions_nport.py` — defines `load_holdings`, `load_submission`, `load_identifiers`, `load_fund_info`, `load_registrant`, `enrich_data`, validators, `validate_and_clean_data`.
- `C_nport_build.py` — orchestrates them for one quarter.

**Deliverable.** `polars_pipeline/load_tsvs.py` — a plain top-to-bottom script that loads the 5 TSVs from `RAW_DIR / quarter`, performs the same joins and validations, and writes `PROCESSED_DIR / f"{quarter}.parquet"`.

Sources to read:
- `RAW_DIR / quarter / "FUND_REPORTED_HOLDING.tsv"` (one row per fund×security)
- `RAW_DIR / quarter / "SUBMISSION.tsv"` (filing metadata; columns: `ACCESSION_NUMBER, SUB_TYPE, REPORT_ENDING_PERIOD, REPORT_DATE, FILING_DATE`)
- `RAW_DIR / quarter / "IDENTIFIERS.tsv"` (multiple rows per holding — consolidate)
- `RAW_DIR / quarter / "FUND_REPORTED_INFO.tsv"` (columns: `ACCESSION_NUMBER, SERIES_NAME, SERIES_ID, SERIES_LEI, TOTAL_ASSETS, NET_ASSETS`)
- `RAW_DIR / quarter / "REGISTRANT.tsv"` (columns: `ACCESSION_NUMBER, CIK, REGISTRANT_NAME, FILE_NUM, LEI`)

Critical behaviors to preserve:

1. **TSV options**: `separator="\t"`, **everything as `pl.Utf8`** (the original uses `dtype=str`). NA handling is **two-mode** — mirror the original's inconsistency:
   - `FUND_REPORTED_HOLDING.tsv` → use `NA_VALUES` (the narrow 18-token list). The original sets `keep_default_na=False` here ([B:23](../public-US-funds-data/B_processing_functions_nport.py:23)).
   - `SUBMISSION.tsv`, `IDENTIFIERS.tsv`, `FUND_REPORTED_INFO.tsv`, `REGISTRANT.tsv` → use `NA_VALUES_PANDAS_DEFAULT` (= pandas' default NA set ∪ `["N/A", "n/a", "", "XXX"]`; adds `"NA"` and `"None"` on top of the narrow list). The original omits `keep_default_na=False` on these, so pandas' defaults apply. **Critical for parity**: literal `"NA"` is a null in these 4 TSVs but a real string in holdings.
2. **`load_identifiers` priority rule** (`B_processing_functions_nport.py:99-139`): for `OTHER_IDENTIFIER`, prefer CUSIP > ISIN > SEDOL > first available within each `HOLDING_ID` group. For `IDENTIFIER_ISIN`, take the unique non-null (raise if multiple distinct values). For `IDENTIFIER_TICKER`, first non-null.
3. **Country fix** (`B:169`): replace `INVESTMENT_COUNTRY == "XX"` with null after the holdings/submission merge.
4. **Date parsing**: `REPORT_DATE`, `FILING_DATE`, `REPORT_ENDING_PERIOD` are formatted `"%d-%b-%Y"` in the TSVs.
5. **Quarter relabel** (`C_nport_build.py:31-36`): the SEC zip name is the *receipt* quarter; the actual portfolio quarter is one back. Add a `QUARTER` column with the **shifted** value (e.g., `2025q1` zip → `QUARTER = "2024q4"`).
6. **Validations** (`B:301-379`):
   - ISIN: 12 alphanumeric, uppercased; else null
   - CUSIP: 9 alphanumeric; else null (applied to `ISSUER_CUSIP`)
   - LEI: 20 alphanumeric, uppercased; else null
   - Country: 2 letters, uppercased; else null
   - Currency: 3 letters, uppercased; else null
   - `ISSUER_NAME`, `ISSUER_TITLE`: NFD-normalize, drop diacritics, uppercase, strip punctuation, collapse whitespace
7. **Lowercase all columns** at the end (the original does `df.rename(columns=str.lower)`).

Polars notes:
- Use `pl.scan_csv` with `infer_schema_length=0` and `schema_overrides` if needed to force all strings.
- The diacritic stripping benefits from `pl.col(...).str.normalize("NFD").str.replace_all(r"\p{M}", "")`. The punctuation strip is `.str.replace_all(r"[^\w\s]", "")`. Then `.str.to_uppercase()` and `.str.replace_all(r"\s+", " ")`.

**Verify.**

```python
import polars as pl, pyreadstat
stata = pl.from_pandas(pyreadstat.read_dta(str(STATA_OUT_DIR / "processed/2025q1.dta"))[0])
polars_df = pl.read_parquet(PROCESSED_DIR / "2025q1.parquet")
assert polars_df.height == stata.height, (polars_df.height, stata.height)
assert set(polars_df.columns) == set(stata.columns), set(polars_df.columns).symmetric_difference(stata.columns)
# Key uniqueness
assert polars_df.select(pl.struct("accession_number", "holding_id").n_unique()).item() == polars_df.height
```

Print the verify block. Move on only if all three assertions pass.

---

### Step 2 — Port `D_clean_quarters.do`

**Reference.** `D_clean_quarters.do` does:

1. Construct `fund_key` from `cik`, `series_id`, `series_lei` with fallbacks for nulls (`D_clean_quarters.do:27-31`).
2. Group by `(fund_key, report_date::day)` to form a `fund_report` identifier.
3. For each `fund_report`, find the latest `filing_date` among `sub_type == "NPORT-P/A"` filings. Call it `max_pa_date`.
4. Drop rows where `sub_type == "NPORT-P" AND filing_date <= max_pa_date` (i.e., the P filing is superseded by a P/A).
5. Drop rows with missing or zero `currency_value`. Destring `currency_value` to numeric.
6. Rename `quarter` → `quarter_reference`, add `quarter_report` = the report's actual calendar quarter.
7. Save as `cleaned/<prev_quarter>.dta` (where `prev_quarter` is the year-quarter one back from the input quarter label).

**Deliverable.** `polars_pipeline/clean_quarter.py` — loads `PROCESSED_DIR / f"{quarter}.parquet"`, applies the supersession + currency filter, writes `CLEANED_DIR / f"{prev_quarter}.parquet"`.

Polars notes:
- `fund_key` is a string concat with `pl.when().then(pl.concat_str(...)).otherwise(...)`.
- The P/A supersession is a `group_by("fund_report").agg(pl.col("filing_date").filter(pl.col("sub_type") == "NPORT-P/A").max().alias("max_pa_date"))` joined back.
- `currency_value` is currently a string from the TSV load — cast with `pl.col("currency_value").cast(pl.Float64, strict=False)` then filter `is_not_null()` and `!= 0`.

**Verify.**

```python
stata_clean = pl.from_pandas(pyreadstat.read_dta(str(STATA_OUT_DIR / "cleaned/2024q4.dta"))[0])
polars_clean = pl.read_parquet(CLEANED_DIR / "2024q4.parquet")
assert polars_clean.height == stata_clean.height
assert set(polars_clean.columns) == set(stata_clean.columns)
```

Plus: print `quarter_report` distinct values — should be the single value `2024q4` (or its date encoding).

---

### Step 3 — Port `E_unique_portfolio_holdings.do`

**Reference.** `E_unique_portfolio_holdings.do` does:

1. Append all files in `cleaned/`. (For single-quarter testing this is just one file. Your code must still scale.)
2. Build `fund_report` from `(fund_key, report_date::day)`.
3. For each `fund_report`, find `latest_filing_date = filing_date.max()`.
4. Keep only rows where `filing_date == latest_filing_date` for that `fund_report`.
5. Save:
   - `EXTRA_DIR / "nport_unique_report_fund_map.parquet"` — keyed on `(accession_number, fund_key, report_date_day, filing_date)`, deduped.
   - `EXTRA_DIR / "nport_unique_portfolio_holdings.parquet"` — projected to `(accession_number, holding_id, currency_value, quarter_reference, quarter_report)`.

**Deliverable.** `polars_pipeline/unique_holdings.py`. Use `pl.scan_parquet(CLEANED_DIR / "*.parquet")` so it generalizes to multiple quarters lazily.

**Verify.**

```python
stata_uniq = pl.from_pandas(pyreadstat.read_dta(str(STATA_OUT_DIR / "extra/nport_unique_portfolio_holdings.dta"))[0])
polars_uniq = pl.read_parquet(EXTRA_DIR / "nport_unique_portfolio_holdings.parquet")
assert polars_uniq.height == stata_uniq.height
```

---

### Step 4 — Port `F_masterfile_quarters.do`

**Reference.** `F_masterfile_quarters.do` does:

1. Load `nport_unique_portfolio_holdings`, filter to current `quarter_report`.
2. For each distinct `quarter_reference` in those rows, load the matching `cleaned/<quarter_reference>.parquet` and **`mmerge type(1:1) update`** on `(accession_number, holding_id)`. The `update` flag means: take values from the cleaned file where the master is null. `unmatch(master)` keeps unmatched master rows.
3. Convert `quarter_reference` from string `"YYYYqQ"` to Stata `%tq` numeric.
4. Compress, save as `masterfile/<quarter>.dta`.

**Deliverable.** `polars_pipeline/masterfile.py` — produces both:
- `MASTERFILE_DIR / f"{quarter}.parquet"` (canonical)
- `MASTERFILE_DIR / f"{quarter}.dta"` (Stata handoff)

The `mmerge ... update` semantics translate to: full-outer join on `(accession_number, holding_id)`, then `coalesce(master_col, cleaned_col)` per overlapping column. For single-quarter input the result equals an `inner` join augmented with masters-only rows.

For `.dta` output use `pyreadstat.write_dta`. Cast object/category columns to strings; cast nullable ints to floats if pyreadstat complains.

**Verify.**

```python
stata_master = pl.from_pandas(pyreadstat.read_dta(str(STATA_OUT_DIR / "masterfile/2025q1.dta"))[0])
polars_master = pl.read_parquet(MASTERFILE_DIR / "2025q1.parquet")
assert polars_master.height == stata_master.height
key = pl.struct("accession_number", "holding_id")
assert polars_master.select(key.n_unique()).item() == polars_master.height
```

Print row count delta and column-set delta. Move on only if both are zero.

---

### Step 5 — Orchestrator

**Deliverable.** `polars_pipeline/run.py` invoked as `uv run python -m polars_pipeline.run --quarter 2025q1`. Chains steps 1→4 and prints each verify block.

CLI parses one arg: `--quarter` (default `2025q1`).

**Verify.** Single end-to-end run completes; all intermediate verify gates pass.

---

### Step 6 — Parity gate

**Deliverable.** `compare/compare_masterfile.py` — the rewrite is "done" when this script prints `PARITY: OK`.

It must:

1. Load both `.dta` files via `pyreadstat.read_dta`:
   - Stata: `STATA_OUT_DIR / "masterfile/2025q1.dta"`
   - Polars: `MASTERFILE_DIR / "2025q1.dta"`
2. Convert both to `pl.DataFrame`.
3. Report:
   - **Row counts:** `stata_rows`, `polars_rows`, delta. Both should be equal.
   - **Schema:** column names symmetric-diff; per-column dtype diff. Allow Stata's int-vs-float quirks but flag string-vs-numeric.
   - **Key invariant:** `(accession_number, holding_id)` unique on both sides.
   - **Inner join on key**, then for every common column:
     - If string: report exact-match rate. Expect 100% on identifiers; allow <1% on free-text fields where Stata's `compress` may have re-encoded.
     - If numeric: report `(stata - polars).abs().max()`. Expect ≤ 1e-6 for currency_value.
     - If date: report exact-match rate. Expect 100%.
4. Exit code 0 if all hard checks pass; non-zero if any fail. Print `PARITY: OK` on success, `PARITY: FAIL` with the failing checks on failure.

Tolerances are declared at the top of the file as a constants block. Keep them visible.

---

## 5. File layout when you're done

```
polars_pipeline/
├── __init__.py
├── paths.py
├── _utils.py
├── load_tsvs.py
├── clean_quarter.py
├── unique_holdings.py
├── masterfile.py
└── run.py
compare/
└── compare_masterfile.py
output_polars/        (created by paths.py; gitignored — add /output_polars/ to .gitignore)
└── ...
PLAN.md               (this file — keep it)
```

Add `/output_polars/` to `.gitignore` at the start of step 0.

---

## 6. Working protocol

- Run `uv run python -m polars_pipeline.run --quarter 2025q1` at every checkpoint.
- Commit after each step's verify gate passes. Commit messages: `feat(step N): <module name> — verify gate passes`.
- If a verify gate fails, stop and write a `STEP_N_DIVERGENCE.md` describing what doesn't match the Stata baseline. Do not paper over divergences with new transformations — the planner needs to decide.
- Do not edit any file outside `polars_pipeline/`, `compare/`, `.gitignore`, or `PLAN.md`. The Stata pipeline is the baseline; don't touch it.
- When done, the final state is: `compare/compare_masterfile.py` exits 0 and prints `PARITY: OK`.

The planner will review at three checkpoints: after step 1, after step 4, and after step 6.
