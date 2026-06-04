# Multi-Quarter Test — Execution Plan for Codex

The single-quarter parity check passed (`PARITY: OK` against `masterfile/2025q1.dta`). This plan stress-tests the one piece of pipeline logic that single-quarter testing cannot exercise: **the cross-quarter dedup in `unique_holdings.py`** (the Polars port of `E_unique_portfolio_holdings.do`).

## 1. Why this test

When two adjacent N-PORT zips are present in `cleaned/`, the same fund may report holdings as of the same `report_date` twice:

- once in the **earlier zip** as an `NPORT-P` (original filing, made within ~60 days of report date), and
- again in the **later zip** as an `NPORT-P/A` (amendment, made after the next quarter starts).

The per-quarter `clean_quarter.py` (D-step) only drops NPORT-P within its own batch when superseded by a P/A in that same batch. It cannot see across batches. The cross-quarter dedup in step E is what removes the orphaned NPORT-P from the earlier batch.

For the chosen pair **`2024q4 + 2025q1`**:
- `2024q4` zip contains NPORT-P filings reporting Q3-2024 holdings (filed Oct–Dec 2024).
- `2025q1` zip contains NPORT-P/A amendments of those same Q3 reports (filed Jan–Mar 2025).
- After both are cleaned, unique_holdings must drop the 2024q4-batch originals where a 2025q1-batch amendment exists for the same `(fund_key, report_date)` with a later `filing_date`.

## 2. Stata baseline

The planner has rerun the Stata pipeline for `2024q4 + 2025q1`. The following ground-truth files exist in the **sibling** repo at `E:/GitHub/public-US-funds-data/output/`:

| Path | Rows / size | What it is |
|---|---|---|
| `processed/2024q4.dta` | 5.2 GB | Python load+enrich for 2024q4 zip |
| `processed/2025q1.dta` | 6.0 GB | Unchanged from prior run |
| `cleaned/2024q3.dta` | 5.3 GB | From 2024q4 zip (relabeled) |
| `cleaned/2024q4.dta` | 6.0 GB | From 2025q1 zip (relabeled) |
| `extra/nport_unique_portfolio_holdings.dta` | 468 MB | **Spans both quarters. E-step dropped 28,906 outdated reports out of 10,928,815 loaded → 10,899,909 kept.** |
| `extra/nport_unique_report_fund_map.dta` | 1.8 MB | Cross-quarter accession map |
| `masterfile/2024q4.dta` | **5,890,680 rows** (5.8 GB) | `quarter_report = 2024q4`. **Both zips contribute**: 1,237,761 rows with quarter_reference=2024q3 + 4,652,919 with quarter_reference=2024q4. |
| `masterfile/2025q1.dta` | **1,190,035 rows** (1.2 GB) | `quarter_report = 2025q1`. **Must match single-quarter prior run** — regression check. |

### Per-step verify gate row counts

When you run the Polars pipeline for both quarters, these numbers are what each step must hit:

- After step 1 (load_tsvs) for each quarter: row count matches the corresponding `processed/{quarter}.dta`.
- After step 2 (clean_quarter) for each quarter: row count matches the corresponding `cleaned/{relabeled}.dta`.
- After step 3 (unique_holdings): **10,899,909 rows** (Stata's value).
- After step 4 (masterfile) for 2024q4: **5,890,680 rows**.
- After step 4 (masterfile) for 2025q1: **1,190,035 rows**.

### Note on quarter labels

Each N-PORT zip contains a *mix* of report quarters, not a single quarter. The 2025q1 zip has ~5M rows reporting Q4-2024 and ~1.2M reporting Q1-2025. The per-quarter masterfile filter (`quarter_report == yq(zip_year, zip_quarter)`) selects only rows matching the zip's name. So `masterfile/2025q1.dta` holds Q1-2025 reports only; the Q4-2024 portion of the same zip lands in `masterfile/2024q4.dta` alongside the 2024q4 zip's Q4-2024 reports.

## 3. Your task

Extend the Polars pipeline to handle multiple quarters, then verify parity on all three artifacts.

### Step A — Extend the orchestrator

Modify `polars_pipeline/run.py` (or add a sibling `run_multi.py`) to accept multiple quarters. Suggested CLI:

```
uv run python -m polars_pipeline.run --quarter 2024q4 --quarter 2025q1
```

or

```
uv run python -m polars_pipeline.run --quarters 2024q4,2025q1
```

Pick whichever is cleaner; document the chosen form at the top of the file. **Single-quarter invocations must still work** (single `--quarter 2025q1` should behave exactly as before).

Execution order when multiple quarters are passed:

1. For each quarter in order: run `load_tsvs.run(quarter)` then `clean_quarter.run(quarter)`. Each module's existing verify gate fires per-quarter.
2. **Once**, after all `cleaned/*.parquet` files are written: run `unique_holdings.run()`. Verify gate compares against the regenerated `extra/nport_unique_portfolio_holdings.dta`.
3. For each quarter in order: run `masterfile.run(quarter)`. Verify gate compares against `masterfile/{quarter}.dta`.

### Step B — Wipe stale single-quarter artifacts

Before the multi-quarter run, delete the existing `output_polars/` tree (or its `extra/` and `masterfile/` contents at minimum). The single-quarter `nport_unique_portfolio_holdings.parquet` is stale by construction. Easiest: `rm -rf output_polars/`. The `paths.py` recreates the dirs.

### Step C — Extend `compare/`

You need two compare scripts:

**1. `compare/compare_masterfile.py` — generalize to a quarter arg.**

Change the script so it takes `--quarter` (default `2025q1`) and runs the existing comparison logic against that quarter's `.dta`. Behavior on `2025q1` must remain identical.

**2. `compare/compare_unique_holdings.py` — new.**

Same structure as `compare_masterfile.py`. Compare:
- Stata: `STATA_OUT_DIR / "extra/nport_unique_portfolio_holdings.dta"`
- Polars: `EXTRA_DIR / "nport_unique_portfolio_holdings.parquet"` (this one we never wrote as `.dta`, so load both and convert to `pl.DataFrame` for comparison)

Key invariants to check:
- Row count delta = 0
- Schema (column set + dtype) matches
- `(accession_number, holding_id)` unique on both
- Inner join on key recovers all rows
- Per-column equality: `currency_value` numeric within 1e-6; `quarter_reference` and `quarter_report` exact; all others (there should only be those 4) exact.

Print `UNIQUE_HOLDINGS PARITY: OK` or `UNIQUE_HOLDINGS PARITY: FAIL` plus the diffing columns.

### Step D — Run the multi-quarter parity gate

Sequence:

```bash
uv run python -m polars_pipeline.run --quarter 2024q4 --quarter 2025q1
uv run python compare/compare_unique_holdings.py
uv run python compare/compare_masterfile.py --quarter 2024q4
uv run python compare/compare_masterfile.py --quarter 2025q1
```

Acceptance: **all three compare scripts print `... PARITY: OK`**.

The third one (`2025q1`) is the regression check: if it fails, the multi-quarter unique_holdings dedup unexpectedly affected Q4-2024 reports, which it shouldn't (Q4-2024 reports only appear in the 2025q1 zip — the 2024q4 zip's reports cover Q3-2024).

## 4. Commit hygiene

- Commit per logical change:
  - `feat(run): multi-quarter orchestration` (Step A)
  - `feat(compare): per-quarter masterfile compare + unique_holdings compare` (Step C)
- The multi-quarter run output goes in `output_polars/` which is gitignored — no need to commit artifacts.
- If any of the three parity checks fail, stop and write `STEP_MULTI_DIVERGENCE.md` describing the divergence. Do not paper over with new transformations.

## 5. Expected pitfalls

- **`unique_holdings.py` uses `scan_parquet("cleaned/*.parquet")`.** If it doesn't (i.e., it hardcodes one quarter), that needs fixing. Review what's there before extending.
- **`cleaned/2024q3.parquet` will be a regular cleaned file, but `quarter_report` for its rows is 2024q3.** The unique_holdings dedup operates on `(fund_key, report_date_day)` — independent of which quarter zip produced the row. This is intentional.
- **`fund_key` construction is fragile when CIK is null** (inherited from Stata). If the 2024q4 batch has any rows with null CIK, you may see a divergence not present in 2025q1. If that fires, write a divergence note — don't silently patch.
- **`compare_masterfile.py`'s tolerance constants** were calibrated for the 2025q1 sample. Most should generalize, but if 2024q4 has e.g. a free-text column with locale-dependent characters that 2025q1 didn't, the exact-match-rate tolerance might need a tiny bump. Document any tolerance change explicitly at the top of the file.

## 6. When you're done

Final state: three `PARITY: OK` prints, two new commits, no uncommitted changes.

The planner will review at one checkpoint: after all three compare scripts pass. Bring back the three OK lines plus the row counts of each artifact.
