# Hardening Plan — Codex Execution

The Polars rewrite is parity-verified and merged to `main`. This plan adds production hardening on a new branch `polars-hardening`. Three independent items, do them in this order to minimize rework:

1. **Item A — Performance baseline.** Instrument and benchmark.
2. **Item B — Retire Stata D/E/F + pandas C from the critical path.** Move to `legacy/`, add a Python orchestrator.
3. **Item C — Robustness improvements** (validation thresholds, curl retry, quarter-range assertion).

All three must end with the parity gates still passing. After each item, re-run the three compare scripts as a regression check.

---

## Repo layout reminder

After the recent merge, `main` is at commit `b222b97`. The Polars pipeline lives at `polars_pipeline/`, comparisons at `compare/`, and the original Stata pipeline files are still at the repo root.

```
.
├── A_download_nport.sh                  <- bash download (keep)
├── B_processing_functions_nport.py      <- legacy
├── C_nport_build.py                     <- legacy
├── D_clean_quarters.do                  <- legacy
├── E_unique_portfolio_holdings.do       <- legacy
├── F_masterfile_quarters.do             <- legacy
├── NPORT_Master.do                      <- legacy
├── polars_pipeline/                     <- the new pipeline
├── compare/
├── PLAN.md
├── PLAN_MULTI_QUARTER.md
├── PLAN_HARDENING.md                    <- this file
├── README.md                            <- needs updates in Items A & B
├── pyproject.toml
└── uv.lock
```

Stata outputs and raw TSVs live in the **same** directory tree as this branch (the merge brought everything together — there's no more sibling). `polars_pipeline/paths.py` still uses a constant called `SIBLING` but it now points at the repo root itself — that's fine logically but confusing; rename it as part of Item B.

---

## Item A — Performance baseline

### Goal

Numbers in the README quantifying that the Polars rewrite is materially faster than the original pandas + Stata combo.

### What we already know (from prior runs, no rerun needed)

| Step | 2024q4 | 2025q1 | Source |
|---|---|---|---|
| Download (~440 MB) | ~30 s | ~30 s | `output/logs/download_nport.log` |
| pandas C-step (`C_nport_build.py`) | **67 min** | ~5 min | Manual run `bs7okfdup` (Dec 4, 17:02→18:09); single-quarter log timestamps |
| Stata D/E/F (multi-quarter, both) | ~12 min total | — | `_resume_pipeline.log` was 22:41→22:48 |

### What you need to measure

Instrument `polars_pipeline/run.py` so it prints per-step wall-clock for each quarter, then the total. Use `time.perf_counter()`, not `time.time()`. Output format:

```
=== TIMING ===
load_tsvs   2024q4: 18.3s
clean_quarter 2024q4: 4.1s
load_tsvs   2025q1: 19.0s
clean_quarter 2025q1: 4.5s
unique_holdings: 12.4s
masterfile 2024q4: 8.7s
masterfile 2025q1: 5.2s
TOTAL: 72.2s
```

Make timing **opt-in** via `--timing` flag (default off — don't pollute the existing terminal-clean output).

Run once with `--timing --quarter 2024q4 --quarter 2025q1`. Capture the output.

### Deliverable

A new file `benchmark/results.md` containing:

- A table of wall-clock per step, Polars vs. legacy
- One-line summary: "Polars pipeline runs the 2-quarter test in X seconds vs ~Y minutes for the pandas + Stata pipeline — ~Z× faster."
- Hardware footnote: CPU, RAM, OS, Python version.

Update `README.md` to add a short "Performance" section linking to `benchmark/results.md` and quoting the speedup.

### Verify

After this item:
- `uv run python -m polars_pipeline.run --quarter 2024q4 --quarter 2025q1` (no `--timing`) still produces identical output.
- All three compare scripts still print `PARITY: OK`.

### Commit

One commit: `feat(bench): add --timing flag to run.py + benchmark/results.md`.

---

## Item B — Retire Stata D/E/F + pandas C from the critical path

### Goal

Repo's critical path becomes: download (bash) → Polars pipeline → `.dta` masterfile. Zero Stata dependency for *building*. Stata-readable `.dta` output is still produced for downstream consumers.

### Steps

#### B.1 Move legacy files

Create `legacy/` and move:

```
B_processing_functions_nport.py
C_nport_build.py
D_clean_quarters.do
E_unique_portfolio_holdings.do
F_masterfile_quarters.do
NPORT_Master.do
```

into it. Use `git mv` so history is preserved.

`A_download_nport.sh` **stays at root** — it's still the download step in the new orchestrator.

#### B.2 Add Python orchestrator `run_pipeline.py`

A single entry point that replaces `NPORT_Master.do`. CLI:

```
uv run python run_pipeline.py --quarter 2024q4 --quarter 2025q1 --email rosenyoung555@gmail.com
```

`--email` falls back to env var `NPORT_SEC_EMAIL`. Hard-fail with a clear message if neither is set.

Behavior, per invocation:

1. Validate each quarter matches `^[0-9]{4}q[1-4]$`. Hard-fail on bad format.
2. For each quarter, shell out: `bash A_download_nport.sh <RAW_DIR_PARENT> <email> <quarter>`. Stream the bash output. Hard-fail on non-zero exit.
3. Call `polars_pipeline.run.run(quarters=...)`. This runs load+clean per quarter, unique_holdings, then masterfile per quarter — with the existing verify gates against Stata baseline. **Make the verify gates opt-out** via `--no-verify` flag, since after this refactor we won't always have the Stata baseline (e.g., on a fresh machine). When `--no-verify` is set, the verify functions should print row counts and key uniqueness but not assert against the Stata files.
4. Print a one-line summary on success: `Built masterfiles for: 2024q4, 2025q1 → output_polars/masterfile/`.

Note: when verification is disabled the script still does internal sanity checks (row count, key uniqueness) — it only skips comparing against `STATA_OUT_DIR/...dta`.

#### B.3 Path cleanup

In `polars_pipeline/paths.py`:

- Rename the misleading `SIBLING` constant to `REPO_ROOT`. Replace all usages.
- The `STATA_OUT_DIR` default should become `REPO_ROOT / "output"` (unchanged in effect).
- Add a docstring at the top explaining the env-var override pattern.

#### B.4 README rewrite

`README.md` currently describes the Stata-centric pipeline. Rewrite to describe the new flow:

- Quick start: `uv sync && uv run python run_pipeline.py --quarter 2024q4 --email you@institution.edu`
- Outputs: `output_polars/masterfile/<quarter>.dta` (Stata-readable for downstream consumers)
- Reference link to `legacy/README_LEGACY.md` (created next)
- Performance section (from Item A)
- Move the existing Stata-centric README content into `legacy/README_LEGACY.md` so it isn't lost.

#### B.5 Adjust `.gitignore`

Currently has `output/` (Stata) and `/output_polars/` (Polars). Keep both — the Stata pipeline in `legacy/` can still be run by users who want to reproduce the original.

### Verify

After this item:
- `uv run python run_pipeline.py --quarter 2025q1 --email <yours> --no-verify` runs end-to-end on a clean repo (no `output/` or `output_polars/`), downloads, and produces `output_polars/masterfile/2025q1.dta`.
- With existing `output/` from Stata baseline in place: `uv run python run_pipeline.py --quarter 2024q4 --quarter 2025q1 --email <yours>` (verify ON, default) — all three compare scripts still print `PARITY: OK`.
- `legacy/NPORT_Master.do` runs to completion if invoked directly with Stata (just to prove we didn't break it).

### Commits

- `refactor(paths): rename SIBLING to REPO_ROOT in polars_pipeline/paths.py`
- `chore: move pandas + Stata pipeline scripts into legacy/`
- `feat: add run_pipeline.py Python orchestrator with --no-verify`
- `docs: rewrite README around the Polars pipeline; archive Stata docs in legacy/`

---

## Item C — Robustness improvements

Small, surgical, independent. Each ~5–15 lines.

### C.1 — curl retry in `A_download_nport.sh`

Add `--retry 3 --retry-delay 5 --retry-max-time 600` to the existing `curl` invocation. SEC's CDN is occasionally flaky on first byte; this lets a transient TCP reset auto-recover.

### C.2 — Validation rejection-rate thresholds in `polars_pipeline/load_tsvs.py`

The validation block currently prints rejection counts. Make it actively gate:

- If rejection rate for ISIN, CUSIP, LEI, country, or currency exceeds **5 %**, print a `WARN:` line.
- If it exceeds **50 %**, raise `ValueError`. A schema break on the SEC end would otherwise silently degrade output quality.

The thresholds belong at the top of `load_tsvs.py` as a constants block:

```python
WARN_REJECTION_RATE = 0.05
ABORT_REJECTION_RATE = 0.50
```

so a future planner can tune them without spelunking.

### C.3 — Quarter-range assertion in `run_pipeline.py` (or `run.py` if Item B not yet done)

If multiple `--quarter` args are passed, assert they're **strictly increasing** (chronologically). Reason: `unique_holdings.py`'s newest-filing dedup is order-independent, but other future steps may not be. Cheap discipline. Implementation:

```python
def _quarter_key(q: str) -> int:
    return int(q[:4]) * 4 + int(q[5])

assert quarters == sorted(quarters, key=_quarter_key), f"Quarters must be in chronological order, got {quarters}"
```

### Verify

After this item:
- All three compare scripts still print `PARITY: OK`.
- Try invoking `run_pipeline.py --quarter 2025q1 --quarter 2024q4` — must hard-fail with the "chronological order" message.
- Try with a malformed quarter (`--quarter 2025-q1`) — must hard-fail with the regex message from B.2.

### Commits

- `feat(download): curl --retry for SEC CDN flakes`
- `feat(load): WARN+ABORT on excessive validation rejection rates`
- `feat(orchestrator): assert quarters passed in chronological order`

---

## Working protocol

- Branch: you're already on `polars-hardening`. Stay there.
- Run the three compare scripts as a regression check after each Item (A, B, C). They must continue to print `PARITY: OK`.
- If any compare regresses, stop and write `STEP_<item>_DIVERGENCE.md`. Don't paper over.
- The planner will review at three checkpoints: after Item A, after Item B, after Item C. Bring back the relevant output (benchmark numbers / a `run_pipeline.py` invocation log / the three `PARITY: OK` lines).

When all three items are done, the branch is ready for `--no-ff` merge into `main`.
