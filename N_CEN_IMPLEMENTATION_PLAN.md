# N-CEN Polars Module Implementation Plan

## Goal

Add an N-CEN module that downloads SEC Form N-CEN quarterly data set ZIP files, extracts every TSV table, preserves the full raw data in Parquet, and builds a small set of normalized analysis outputs. The implementation should follow the current N-PORT pipeline style: SEC DERA ZIP downloads, local raw directories, Polars-first TSV loading, explicit validation checks, Parquet outputs, and a simple CLI orchestrator.

This plan is based on:

- Current N-PORT implementation in `A_download_nport.sh`, `run_pipeline.py`, and `polars_pipeline/`.
- EdgarTools N-CEN reference: the public [EdgarTools repository](https://github.com/dgunning/edgartools), particularly `edgar/funds/ncen.py` and `docs/guides/fundcensus-data-object-guide.md`. Use the public URLs rather than local checkout paths.
- SEC N-CEN data set ZIP structure, including `ncen_metadata.json`, `ncen_readme.htm`, and all included TSV files.

## SEC Source

N-CEN ZIP files use the same SEC DERA data set pattern as N-PORT:

```text
https://www.sec.gov/files/dera/data/form-n-cen-data-sets/{quarter}_ncen.zip
```

Example:

```text
https://www.sec.gov/files/dera/data/form-n-cen-data-sets/2026q1_ncen.zip
```

### Availability and size profile

Verified via HEAD requests against SEC:

- **Earliest available quarter: `2018q3`** (2018q1 and 2018q2 return 404; 2018q3 onward returns 200). **Five quarters earlier than N-PORT** (`2019q4`).
- Size profile reflects N-CEN's phased compliance roll-out:
  - `2018q3_ncen.zip` — **655 KB** (first quarter, very small)
  - `2018q4_ncen.zip` — **4.3 MB**
  - `2019q1_ncen.zip` — **11.0 MB**
  - Recent quarters (`2024q4`, `2025q1`, `2026q1`) — **10–17 MB**
- Roughly 25× smaller than N-PORT zips (240–440 MB) because N-CEN is annual census-level data rather than per-holding portfolio data. Memory pressure is a non-issue; lazy scanning is still recommended for consistency, not for survival.
- **The size gap between the smallest valid zip and a 404 page is much narrower than for N-PORT.** N-PORT's smallest real zip is 240 MB vs SEC's ~53 KB 404 page — a ~4,500× gap, so any naive size threshold works. N-CEN's smallest real zip is 655 KB vs the same ~53 KB 404 — only a ~12× gap. The downloader's size threshold still works at 100 KB (below 655 KB, well above 53 KB), but the margin is tighter and combining it with `unzip -t` plus required-file checks is essential — see the downloader section.

### Contents

Each ZIP contains:

- `ncen_metadata.json`
- `ncen_readme.htm`
- one TSV per SEC N-CEN table

The metadata file uses CSVW-style structure with tab delimiter metadata and table schemas. It stores declared keys under `tableSchema.PrimaryKey` rather than lowercase `primaryKey`, so code should handle the SEC spelling directly.

## Data Model

N-CEN is annual operational census data, not portfolio holdings. The natural unit is a filing/registrant and its reported funds/series.

Core keys:

- `ACCESSION_NUMBER`: submission-level key used by `SUBMISSION.tsv`, `REGISTRANT.tsv`, director, CCO, accountant, UIT, and similar registrant-level tables.
- `FUND_ID`: fund-level key used by many series/provider/ETF tables.
- `SERIES_ID`: fund series identifier, present in `FUND_REPORTED_INFO.tsv`, `ETF.tsv`, `REGISTRANT_REPORTING_SERIES.tsv`, and related tables.
- Sequence columns: several one-to-many tables add sequence fields such as `DIRECTOR_SEQNUM`, `CCO_SEQNUM`, `VALUATION_METHOD_CHANGE_SEQNUM`, `SECURITY_LENDING_SEQNUM`, and `LINE_OF_CREDIT_SEQNUM`.

Minimum principle: never collapse away source information. Preserve every raw SEC table independently, then build curated outputs from those raw Parquet tables.

### Quarter-label semantics differ from N-PORT

For N-PORT we apply a `previous_quarter()` relabel because each zip's *dominant* portfolio quarter is typically one back from the receipt quarter. **N-CEN does not warrant this**: report periods are annual, set per registrant, and have no fixed relationship to the receipt quarter. The pipeline should therefore use the **zip's receipt quarter as the only quarter label**, and carry each row's own `report_ending_period` as its temporal anchor. Do not port the `previous_quarter()` helper.

## Recommended File Layout

Create a separate N-CEN package to avoid disturbing the N-PORT pipeline:

```text
A_download_ncen.sh
run_ncen_pipeline.py
ncen_pipeline/
  __init__.py
  _utils.py
  paths.py
  metadata.py
  download.py              # optional Python downloader if replacing shell later
  load_raw.py
  normalize.py
  run.py
  validate.py
```

Recommended output layout:

```text
raw_ncen/
  ncen_zips/
  2026q1/
    SUBMISSION.tsv
    REGISTRANT.tsv
    ...
output_ncen_polars/
  raw_tables/
    2026q1/
      submission.parquet
      registrant.parquet
      fund_reported_info.parquet
      ...
  normalized/
    2026q1/
      ncen_submission.parquet
      ncen_registrants.parquet
      ncen_funds.parquet
      ncen_service_providers.parquet
      ncen_brokers.parquet
      ncen_directors.parquet
      ncen_etfs.parquet
      ncen_credit.parquet
      ncen_securities_lending.parquet
  metadata/
    2026q1_ncen_metadata.json
```

### Naming decision

The proposed `raw_ncen/` + `output_ncen_polars/` style preserves the existing N-PORT layout (`raw/`, `output_polars/`) and keeps the two pipelines side-by-side without migration cost. **Use this flat-with-prefix layout unless we anticipate adding more SEC forms** (N-MFP, N-LIQUID, etc.) in which case a nested layout (`raw/ncen/`, `output_polars/ncen/`, and a future migration of N-PORT to the same nesting) would be cleaner long-term. Commit to one explicitly here so Codex doesn't have to guess.

Environment variables should mirror the existing N-PORT style:

| Variable | Default | Purpose |
|---|---|---|
| `NCEN_RAW_DIR` | `raw_ncen/` | Raw SEC ZIP and extracted TSV directory |
| `NCEN_POLARS_OUT_DIR` | `output_ncen_polars/` | N-CEN Parquet output root |
| `NCEN_SEC_EMAIL` | none | SEC fair-access email |
| `NCEN_BASH` | same search logic as N-PORT | Optional Bash executable override |

## Downloader

Implement `A_download_ncen.sh` by adapting `A_download_nport.sh`:

- Change base URL to `https://www.sec.gov/files/dera/data/form-n-cen-data-sets`.
- Change ZIP name from `{quarter}_nport.zip` to `{quarter}_ncen.zip`.
- Use the same `curl -fL --retry 3 --retry-delay 5 --retry-max-time 600` pattern and SEC contact headers (User-Agent + From). Do not drop the retry flags — they handle SEC CDN flakes.
- **Carry forward the portable size-check** from `A_download_nport.sh`: `size=$(stat -c%s "$zip_path" 2>/dev/null || stat -f%z "$zip_path" 2>/dev/null)` with the curl exit code captured *before* the next command clobbers `$?`. Without this, the script breaks on Linux (which lacks `stat -f%z`).
- **Minimum-size threshold: keep at `<100000` bytes (100 KB)**. The smallest valid N-CEN zip is `2018q3_ncen.zip` at **655 KB**, and SEC's 404 page is ~53 KB. A 100 KB floor catches the 404 page while leaving room for the smallest real zip. Do *not* use 1 MB — that would reject 2018q3.
- **Validate by content, not just size.** After download:
  - Run `unzip -t "$zip_path"` to test zip integrity (no `-q` so failures are visible).
  - Check the required files `ncen_metadata.json` and `SUBMISSION.tsv` exist after extraction.
  - If either check fails, treat the quarter as failed and clean up partial state.
- Unzip into `raw_ncen/{quarter}/`.
- **Successful-extract sentinel:** after a clean unzip, touch `raw_ncen/{quarter}/.extract_success`. Use the *presence of this file* (not "directory non-empty") as the skip-on-resume signal. This prevents a partially-extracted quarter from being treated as complete on the next run.
- Keep failed or tiny downloads from leaving partial extracted data.

Add `run_ncen_pipeline.py` as the Python orchestrator:

- Validate `YYYYqQ` quarter format.
- Validate chronological order for multiple quarters.
- Require `--email` or `NCEN_SEC_EMAIL`.
- Call the downloader for each quarter.
- Run the N-CEN Polars loader and normalized output builder.

## Raw Table Loader

Implement `ncen_pipeline/load_raw.py` as the first required step.

### Strict raw/normalized split

The raw loader is **string-only** — no date parsing, no numeric casting, no boolean conversion. All typing happens later in `normalize.py`. This makes "raw" unambiguous: every cell is a string (or NA), exactly as SEC delivered it modulo the NA token mapping. Round-trip back to a TSV string should reproduce SEC's input.

Responsibilities:

1. Read `ncen_metadata.json`.
2. Discover all `*.tsv` files in the extracted quarter directory.
3. For every table, `pl.scan_csv(..., separator="\t", infer_schema_length=0, null_values=...)`.
4. Normalize column names to lowercase for Parquet outputs, matching the current N-PORT pipeline convention.
5. Write every table to `output_ncen_polars/raw_tables/{quarter}/{table_name_lower}.parquet` as **all-string columns**.
6. Copy or store `ncen_metadata.json` into `output_ncen_polars/metadata/`.

Typing then happens in `normalize.py`:

- Date columns parsed from SEC `DD-MON-YYYY` format.
- `Y`/`N` flags converted to booleans.
- Monetary/count fields cast to numeric with explicit null-on-failure handling and a logged rejection rate.

This avoids losing source fidelity while still producing usable analysis tables.

## Validation

Add `ncen_pipeline/validate.py` with reusable checks:

- All metadata-listed TSV files exist, or missing files are reported clearly.
- Every present TSV can be scanned and counted.
- Declared primary keys from `tableSchema.PrimaryKey` are unique where SEC declares them.
- Known foreign-key-style relationships are checked:
  - `fund_reported_info.accession_number` exists in `submission.accession_number`.
  - `registrant.accession_number` exists in `submission.accession_number`.
  - provider and operational tables keyed by `fund_id` exist in `fund_reported_info.fund_id`.
  - sequence child tables match their parent sequence keys where practical.
- Row counts before and after joins are reported.
- Validation warnings do not abort unless they indicate structural corruption, missing core tables, or declared-key duplication.

### Empirical PK verification — do not trust SEC declared keys blindly

Phase 1 has confirmed that SEC's `tableSchema.PrimaryKey` declarations do not always hold in the actual data. Concretely, in `2026q1` the `security_related_item` table declares PK `[FUND_ID, SECURITY_RELATED_ITEM_SEQNUM]` but 11 of 655 rows (1.7%) violate uniqueness across 6 PK groups — a confirmed upstream SEC data-quality issue.

The validator must therefore:

1. **Verify every declared PK empirically.** For each table whose metadata declares a PK, compute `n_unique(pk_struct)` and compare to row count.
2. **Record the result in the baseline JSON.** Encode declared-PK uniqueness as a tri-state per table: `true` (unique as declared), `false` (declared but violated), or `null` (no declared PK). This is what `benchmark/ncen_2018q3_baseline.json` and `benchmark/ncen_2026q1_baseline.json` already use — preserve that shape.
3. **Emit a WARN-level log when the declared PK is violated.** Include the table name, duplicate-group count, and total duplicate-row count. Do not abort — the data is still usable, just not on that key.
4. **Never silently downgrade a violated declared PK to a different empirical key.** If the declared PK is broken, downstream code must compose a different key explicitly with a documented justification.

Core tables should be mandatory:

- `SUBMISSION.tsv`
- `REGISTRANT.tsv`
- `FUND_REPORTED_INFO.tsv`

All other tables should be optional but reported, because some quarters can have empty or absent edge-case tables depending on reported activity.

## Normalized Outputs

Use `ncen_pipeline/normalize.py` to build curated tables inspired by EdgarTools, while keeping broader coverage from the SEC TSVs.

> **Note on field lists below.** Each subsection's "Suggested fields" bullets are *descriptive groupings* (e.g. "all fund type flags") rather than literal column lists. Use `ncen_metadata.json` from each quarter as the source of truth for actual column names — they vary slightly by year as SEC revises the schema.

### Grain rule — accession-level vs fund-level

N-CEN tables come in two flavors:

- **Accession-level:** one row per filing (`ACCESSION_NUMBER` is the natural key). Examples: `REGISTRANT.tsv`, `PRINCIPAL_UNDERWRITER.tsv`, `PUBLIC_ACCOUNTANT.tsv`, director / CCO tables. These do **not** reference a `FUND_ID`.
- **Fund-level:** one row per fund (often `FUND_ID` keyed, sometimes with sequence numbers for one-to-many sub-records). Examples: `FUND_REPORTED_INFO.tsv`, `ADVISER.tsv`, `TRANSFER_AGENT.tsv`, `CUSTODIAN.tsv`, `ETF.tsv`.

**Rule:** every normalized output declares its grain explicitly. If a source table is at one grain and the output table is at another, the join must be one of:

1. **Filter** — keep only rows compatible with the output grain (e.g. drop accession-level providers when building fund-level outputs).
2. **Allow null FK** — include the row with `fund_id = NULL` and document that the column is not always populated.
3. **Broadcast** — intentionally replicate the accession-level row across all funds in that accession, explicitly marked with a `_broadcast = true` flag column.

**Do not silently mix grains.** The `ncen_service_providers.parquet` design must decide for each source: e.g. `PRINCIPAL_UNDERWRITER` is accession-level. If kept in a fund-level provider output, it must use rule 2 or 3 — never rule 4 ("just join and hope").

### `ncen_submission.parquet`

Source:

- `SUBMISSION.tsv`

Suggested fields:

- `accession_number`
- `submission_type`
- `cik`
- `filing_date`
- `report_ending_period`
- `is_report_period_lt_12month`
- signature fields
- submission-level yes/no disclosure flags
- `quarter_reference`

### `ncen_registrants.parquet`

Sources:

- `REGISTRANT.tsv`
- optional `REGISTRANT_WEBSITE.tsv`
- optional `LOCATION_BOOKS_RECORD.tsv`
- optional `RELEASE_NUMBER.tsv`
- optional `PRINCIPAL_UNDERWRITER.tsv`
- optional `PUBLIC_ACCOUNTANT.tsv`

Suggested fields:

- registrant identity, CIK, LEI, file number
- address and phone
- investment company type
- total series
- family investment company fields
- legal, support, audit, accounting, NAV, dividend, and governance flags
- public accountant and principal underwriter summary fields

### `ncen_funds.parquet`

Source:

- `FUND_REPORTED_INFO.tsv`

Suggested fields:

- `fund_id`
- `accession_number`
- `fund_name`
- `series_id`
- `lei`
- all fund type flags
- return and standard deviation fields
- securities lending flags and amounts
- exemptive/rule reliance flags
- broker commission and principal totals
- monthly/daily average net assets
- line of credit, interfund lending/borrowing, swing pricing, rights offering, debt default, dividend arrears, fee, NAV, and market price fields

This is the closest SEC TSV equivalent to EdgarTools `series_data()`, but it should preserve far more columns than EdgarTools exposes.

### `ncen_service_providers.parquet`

Sources:

- `ADVISER.tsv`
- `TRANSFER_AGENT.tsv`
- `PRICING_SERVICE.tsv`
- `CUSTODIAN.tsv`
- `SHAREHOLDER_SERVICING_AGENT.tsv`
- `ADMIN.tsv`
- optional `PRINCIPAL_UNDERWRITER.tsv` at accession level
- optional UIT provider tables

Output one row per provider relationship with a normalized schema:

- `fund_id`
- `accession_number`
- `series_id`
- `fund_name`
- `provider_role`
- `provider_name`
- `provider_lei`
- `file_num`
- `crd_num`
- `state`
- `country`
- `is_affiliated`
- role-specific fields such as adviser type, source, sub-provider flags, start date, termination date, custody type

This mirrors EdgarTools `service_providers()` but uses the complete SEC TSV source coverage.

### `ncen_brokers.parquet`

Sources:

- `BROKER_DEALER.tsv`
- `BROKER.tsv`
- `PRINCIPAL_TRANSACTION.tsv`

Output one row per broker/principal relationship:

- `fund_id`
- `accession_number`
- `series_id`
- `fund_name`
- `relationship_type`
- `broker_or_principal_name`
- `file_num`
- `crd_num`
- `lei`
- `state`
- `country`
- `commission`
- `gross_commission`
- `principal_total_purchase_sale`

This mirrors EdgarTools `broker_data()` and extends it to principal transactions.

### `ncen_directors.parquet`

Sources:

- `DIRECTOR.tsv`
- `DIRECTOR_FILE_NUMBER.tsv`

Output:

- `accession_number`
- `director_seqnum`
- `director_name`
- `crd_number`
- `is_interested_person`
- optional exploded `file_number`

This mirrors EdgarTools `director_data()`.

### `ncen_etfs.parquet`

Sources:

- `ETF.tsv`
- `AUTHORIZED_PARTICIPANT.tsv`
- `SECURITY_EXCHANGE.tsv`
- `SHARES_OUTSTANDING.tsv`

Keep ETF mechanics and create a separate authorized participant relationship output if needed:

- `ncen_etfs.parquet`: one row per ETF/fund.
- `ncen_authorized_participants.parquet`: one row per authorized participant.
- `ncen_security_exchanges.parquet`: exchange and ticker relationships.
- `ncen_shares_outstanding.parquet`: class and ticker relationships.

This mirrors EdgarTools `etf_data()` but keeps all SEC ETF fee and basket composition fields.

### `ncen_credit.parquet`

Sources:

- `LINE_OF_CREDIT_DETAIL.tsv`
- `LINE_OF_CREDIT_INSTITUTION.tsv`
- `CREDIT_USER.tsv`
- `INTER_FUND_LENDING_DETAIL.tsv`
- `INTER_FUND_BORROWING_DETAIL.tsv`

Output one or more tables depending on downstream needs:

- `ncen_lines_of_credit.parquet`
- `ncen_line_of_credit_institutions.parquet`
- `ncen_credit_users.parquet`
- `ncen_interfund_lending.parquet`
- `ncen_interfund_borrowing.parquet`

### `ncen_securities_lending.parquet`

Sources:

- `SECURITY_LENDING.tsv`
- `SEC_LENDING_IDEMNITY_PROVIDER.tsv`
- `COLLATERAL_MANAGER.tsv`
- securities lending fields in `FUND_REPORTED_INFO.tsv`

Output:

- fund-level lending authorization/activity
- agent details
- indemnity provider details
- collateral manager details

### `ncen_uit.parquet`

Sources:

- `UIT.tsv`
- `UIT_ADMIN.tsv`
- `DEPOSITOR.tsv`
- `SPONSOR.tsv`
- `TRUSTEE.tsv`
- `CONTRACT_SECURITY.tsv`
- `DIVESTMENT.tsv`
- `REGISTRANT_HELDS_SECURITY.tsv`
- `SERIES_CIK.tsv`

UIT-specific information should stay separate from management-company fund outputs because it is accession-level rather than `FUND_ID`-centric in many tables.

## Amendment and Deduplication Strategy

Do not copy the N-PORT holdings dedup logic blindly. N-CEN is annual census data and has different semantics.

### Why a single accession-level "latest" flag is not enough

A registrant can file N-CEN at the same `report_ending_period` multiple times, each filing covering a different *subset* of series. If we compute "latest" purely at the accession grain and then join that flag outward to fund-level tables by `accession_number`, we'd silently drop series that were reported in earlier filings but not in the latest one. The latest flag has to be computed *at* the grain it's consumed at.

### Two flags, computed independently

Define **two** latest-filing flags, each computed at its consumer grain:

1. **`latest_filing_flag_accession`** — for accession/registrant-level outputs (`ncen_submission`, `ncen_registrants`, `ncen_directors`, accession-grain provider rows). Grain: `(cik, file_num, report_ending_period)`. One winner per group.

2. **`latest_filing_flag_fund`** — for fund/series-level outputs (`ncen_funds`, fund-grain rows in `ncen_service_providers`, `ncen_brokers`, `ncen_etfs`). Grain: `(cik, file_num, report_ending_period, series_id)`. One winner per `(registrant × series × period)`.

Both flags use the same **tie-break order**:

- Filing type: `N-CEN/A` (amendment) supersedes `N-CEN` when both are present
- `filing_date` descending
- `accession_number` descending (deterministic final tie-break)

The two flags **do not collapse to one**. A given accession can win at the accession grain but lose at the fund grain for a particular series — that's the case the single-flag approach silently mishandles. Both flags must be materialized and joined into their respective output tables explicitly.

### Initial behavior

1. Preserve all submissions in raw and normalized outputs.
2. Compute both latest flags as columns on the relevant normalized tables.
3. Produce optional `latest_only` views/outputs later if analysis needs them — but never drop raw rows from the preserved dataset.

### Within-grain orphan policy

Phase 1 surfaced a related but distinct case: a `fund_id` may appear in a dependent table (`etf`, `authorized_participant`, `security_exchange`) but be **absent from `fund_reported_info`**. Concretely, in `2026q1` three fund_ids (`0001410368-26-023904_1`, `0001410368-26-023903_1`, `0000940400-26-009908_1`) appear in all three ETF-related tables but not in `fund_reported_info` (0.15% of ETF rows). These are upstream filing inconsistencies — the ETF section was completed but the fund-level record was omitted.

**Single rule for all such cases:** keep the orphan rows in normalized outputs, mark them with a `_fund_orphan = true` diagnostic column, and log the orphan count per table per quarter. Do not silently drop them via inner join, and do not invent fund-context data to fill the gap.

This rule extends to any future cross-table FK reference where the parent record is missing on the SEC side. Phase 2 implementations of `ncen_etfs`, `ncen_authorized_participants`, `ncen_security_exchanges`, and any other table joining into `ncen_funds` must apply it.

## Polars Implementation Notes

Use lazy scans and explicit checks like the existing N-PORT code:

```python
df = pl.scan_csv(
    table_path,
    separator="\t",
    null_values=NA_VALUES_PANDAS_DEFAULT,
    infer_schema_length=0,
)
```

**`NA_VALUES_PANDAS_DEFAULT` ownership:** the existing constant lives in `polars_pipeline/_utils.py` and was tuned for parity with the original pandas N-PORT loader. For N-CEN, **duplicate it in `ncen_pipeline/_utils.py`** rather than importing across packages. The constant is small (~20 tokens), and keeping the two packages independent avoids hidden coupling. Note that N-CEN has *no* legacy pandas baseline to match, so the two-mode NA convention from N-PORT does not apply here — use the wider list consistently across all N-CEN TSVs.

Recommended helper functions:

- `read_metadata(quarter_dir) -> dict`
- `metadata_tables(metadata) -> list[TableSpec]`
- `scan_tsv(path, *, null_values) -> pl.LazyFrame`
- `normalize_columns(df) -> pl.LazyFrame`
- `parse_sec_date(expr) -> pl.Expr`
- `yn_to_bool(expr) -> pl.Expr`
- `write_raw_table(lf, out_path) -> pl.DataFrame`
- `report_key_uniqueness(df_or_lf, keys, name, strict=True)`
- `left_join_checked(left, right, on, name, expected_rows_preserved=True)`

Keep raw table output lowercased for consistency with N-PORT:

```python
df = df.rename({name: name.lower() for name in df.collect_schema().names()})
```

## Testing Plan

**No cross-pipeline parity gate exists.** Unlike N-PORT, which was developed against a Stata + pandas baseline and verified via `compare/compare_*.py` scripts, N-CEN is greenfield — there is no prior implementation in this repo to diff against. EdgarTools is a useful structural reference but operates at a different abstraction layer (curated DataFrames vs raw SEC TSVs) and is not a row-by-row equivalent. All validation gates are therefore internal: row counts, declared primary-key uniqueness, FK closure, and round-trip schema preservation.

Add tests after the initial implementation has one sample quarter fixture.

Recommended tests:

- Metadata parser reads `ncen_metadata.json` and extracts table names, columns, and `PrimaryKey`.
- Quarter validation accepts `2026q1` and rejects malformed quarters.
- Downloader URL builder produces `{quarter}_ncen.zip`.
- Raw loader writes one Parquet file per TSV present.
- Declared primary keys are unique for sample core tables.
- `FUND_REPORTED_INFO` joins to `SUBMISSION` without row loss.
- `ncen_service_providers` preserves expected row counts from provider source tables.
- `ncen_brokers` equals the sum of broker, broker-dealer, and principal transaction rows after normalization.
- Boolean conversion handles `Y`, `N`, blank, and SEC null sentinels.
- Date conversion handles `DD-MON-YYYY` and blank/null values.

For integration validation, **use two quarters with different schema vintages**:

- An early small quarter (`2018q3`, 655 KB) — surfaces schema-evolution edge cases, missing tables, sparse populations.
- A recent full quarter (`2026q1`, 16 MB) — exercises every table at modern coverage.

Phase 1 row-count baseline files should cover both so phase 2/3 regression checks catch divergences in either vintage.

## Implementation Phases

### Working protocol

- Branch off `main` to `ncen-pipeline` for the entire effort.
- Commit per logical step within each phase (e.g. `feat(ncen): add downloader + portable size-check`).
- After each phase passes its verify gate, merge back to `main` with `--no-ff` so the phase shows up as a topic-branch arc in `git log --graph` — same convention used for the N-PORT rewrite and hardening branches.
- Don't commit straight to `main`.

### Phase 1: Raw Preservation + Table Dictionary

- Add N-CEN paths and env vars.
- Add downloader and orchestrator (with successful-extract sentinel and content-based validity check).
- Parse metadata.
- Load every TSV to raw Parquet as **all-string columns** (no date or numeric typing — that happens in Phase 2).
- Validate required tables, row counts, and declared primary keys.
- **Write the output table dictionary up front.** As part of Phase 1, produce `docs/ncen_tables.md` (or equivalent) listing each *planned* normalized output: its source tables, declared grain (accession-level vs fund-level), key columns, and which grain-mixing rule applies (filter / null-FK / broadcast). This document is the contract Phase 2/3 implement against — writing it after the fact invites grain bugs.
- **Capture row-count baselines** for both an early small quarter (`2018q3`) and a recent full quarter (`2026q1`), written as `benchmark/ncen_<quarter>_baseline.json` keyed by `{table_name: {row_count, declared_pk_unique}}`. Phase 2/3 reuse these to detect regressions in both schema vintages.

Deliverables:
- `output_ncen_polars/raw_tables/{quarter}/*.parquet` (all-string)
- `benchmark/ncen_2018q3_baseline.json`
- `benchmark/ncen_2026q1_baseline.json`
- `docs/ncen_tables.md`

### Phase 2: Core Normalized Tables + Latest-Filing Semantics

- Build `ncen_submission.parquet`.
- Build `ncen_registrants.parquet`.
- Build `ncen_funds.parquet`.
- Add accession/fund key relationship checks.
- Apply typing to dates, numerics, and booleans here (not in raw).
- **Implement BOTH latest-filing flags here**, computed at their consumer grains per the design above:
  - `latest_filing_flag_accession` materialized on `ncen_submission` and `ncen_registrants`.
  - `latest_filing_flag_fund` materialized on `ncen_funds`.
- **Pre-flight design check**: before writing the flag computation code, sanity-check the data. Pick a recent quarter (`2026q1`), count how many `(cik, file_num, report_ending_period)` groups have >1 accession, and how many `(cik, file_num, report_ending_period, series_id)` groups have >1 accession. If the fund-grain count is materially larger than the accession-grain count, that confirms the single-flag approach was wrong and the dual-flag design is necessary. Log both counts in the Phase 2 verify gate.
- Phase 3 relationship tables will inherit these flags via the appropriate-grain join — they don't recompute.

Deliverable: clean filing, registrant, and fund-level tables, each carrying the latest-filing flag(s) appropriate to their grain.

### Phase 3: Relationship Tables

- Build service provider, broker, director, ETF, credit, securities lending, and UIT outputs.
- Each relationship table inherits the latest-filing flag **at its own grain**:
  - Fund-grain rows (service providers, brokers, ETFs by fund) inherit `latest_filing_flag_fund` via `(cik, file_num, report_ending_period, series_id)` join.
  - Accession-grain rows (directors, principal underwriter, public accountant) inherit `latest_filing_flag_accession` via `accession_number` join.
- Do not recompute the flags here.
- Each output respects its declared grain rule from `docs/ncen_tables.md`.
- Add row-count checks from source groups to normalized outputs.

Deliverable: normalized relationship tables suitable for analysis.

### Phase 4: Documentation and CLI Polish

- **README integration:** decide between extending the existing `README.md` with a new top-level "N-CEN Pipeline" section, vs. adding `docs/ncen.md` and linking from the README. The latter is recommended once total N-CEN docs exceed ~30 lines — keeps the README scannable. The table dictionary from Phase 1 lives alongside this.
- Add examples for one quarter and multiple quarters.
- Add `--raw-only`, `--normalized-only`, and `--latest-only` options if needed.
- Add `--timing` output analogous to the N-PORT pipeline.
- **`.dta` exports — opt-in initially.** Add a `--dta` flag (default OFF, not ON). Stata has hard limits on variable name length (32 chars) and string lengths that may bite some N-CEN normalized tables; opting in surfaces those issues as deliberate failures rather than silent truncations. Once each normalized output is verified clean through `pyreadstat.write_dta`, the default can flip to ON in a follow-up. This is the opposite of N-PORT's `--no-dta` (where `.dta` is on by default because we already verified parity through it).

## Risks and Open Questions

- SEC metadata can change across quarters. The loader should discover tables dynamically and not assume a fixed table list.
- Some SEC table names contain misspellings such as `SEC_LENDING_IDEMNITY_PROVIDER.tsv`; code should use exact file names and normalize only output aliases.
- Many tables have no declared primary key. Use row-count preservation and foreign-key checks instead of inventing uniqueness constraints.
- `FUND_ID` appears to be the main bridge for fund-level relationship tables, while some tables are only accession-level. Normalized joins should respect that boundary.
- N-CEN includes annual census data, so N-PORT-style portfolio-quarter deduplication is not appropriate.
- The SEC page has noted schema-version coverage caveats in the past. The implementation should warn if required core tables or metadata are missing rather than assuming a quarter is complete.

## Suggested First Build Command

After implementation, the intended user command should look like:

```bash
uv run python run_ncen_pipeline.py --quarter 2026q1 --email you@institution.edu
```

Expected result:

```text
raw_ncen/2026q1/
output_ncen_polars/raw_tables/2026q1/
output_ncen_polars/normalized/2026q1/
output_ncen_polars/metadata/2026q1_ncen_metadata.json
```
