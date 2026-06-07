# N-CEN Planned Normalized Tables

This document is the Phase 1 contract for N-CEN normalized outputs. Raw Parquet
outputs preserve every SEC TSV independently; the tables below are planned
analysis outputs for Phase 2 and Phase 3.

## Grain Summary

| Grain | Planned tables |
|---|---:|
| Accession-level | 4 |
| Fund-level | 13 |
| Total | 17 |

## Table Dictionary

| Output table | Grain | Key columns | Source tables | Grain-mixing rule |
|---|---|---|---|---|
| `ncen_submission` | Accession-level | `accession_number` | `SUBMISSION.tsv` | Single-grain source; no mixing. |
| `ncen_registrants` | Accession-level | `accession_number` | `REGISTRANT.tsv`, `REGISTRANT_WEBSITE.tsv`, `LOCATION_BOOKS_RECORD.tsv`, `RELEASE_NUMBER.tsv`, `PRINCIPAL_UNDERWRITER.tsv`, `PUBLIC_ACCOUNTANT.tsv` | Accession-level sources only; optional one-to-many sources must aggregate or remain in separate relationship tables. |
| `ncen_directors` | Accession-level | `accession_number`, `director_seqnum` | `DIRECTOR.tsv`, `DIRECTOR_FILE_NUMBER.tsv` | Single-grain accession relationship; file numbers may be aggregated or emitted as repeated rows keyed by source sequence. |
| `ncen_uit` | Accession-level | `accession_number`, source sequence columns where present | `UIT.tsv`, `UIT_ADMIN.tsv`, `DEPOSITOR.tsv`, `SPONSOR.tsv`, `TRUSTEE.tsv`, `CONTRACT_SECURITY.tsv`, `DIVESTMENT.tsv`, `REGISTRANT_HELDS_SECURITY.tsv`, `SERIES_CIK.tsv` | Keep UIT-specific records separate from fund outputs; allow null `fund_id` where source tables do not report one. |
| `ncen_funds` | Fund-level | `fund_id` | `FUND_REPORTED_INFO.tsv` | Single-grain fund source; carries `accession_number` and `series_id` for later joins. |
| `ncen_service_providers` | Fund-level | `fund_id`, `provider_role`, source sequence columns | `ADVISER.tsv`, `TRANSFER_AGENT.tsv`, `PRICING_SERVICE.tsv`, `CUSTODIAN.tsv`, `SHAREHOLDER_SERVICING_AGENT.tsv`, `ADMIN.tsv`, `PRINCIPAL_UNDERWRITER.tsv`, UIT provider tables where compatible | Fund-keyed providers join directly. Accession-only providers must either keep `fund_id = null` or broadcast across funds with `_broadcast = true`; no silent accession-to-fund join. |
| `ncen_brokers` | Fund-level | `fund_id`, `relationship_type`, source sequence columns | `BROKER_DEALER.tsv`, `BROKER.tsv`, `PRINCIPAL_TRANSACTION.tsv` | Fund-keyed sources only; filter out rows missing fund context unless explicitly documented as null-FK rows. |
| `ncen_etfs` | Fund-level | `fund_id` or `series_id` | `ETF.tsv` | Fund/series source; join to `FUND_REPORTED_INFO.tsv` for fund identity without changing row count. |
| `ncen_authorized_participants` | Fund-level | `fund_id`, source sequence columns | `AUTHORIZED_PARTICIPANT.tsv`, `ETF.tsv` | Fund-keyed ETF relationship; filter to ETF-compatible rows. |
| `ncen_security_exchanges` | Fund-level | `fund_id`, source sequence columns | `SECURITY_EXCHANGE.tsv`, `ETF.tsv` | Fund-keyed ETF relationship; filter to ETF-compatible rows. |
| `ncen_shares_outstanding` | Fund-level | `fund_id`, source sequence columns | `SHARES_OUTSTANDING.tsv`, `ETF.tsv` | Fund-keyed ETF class/ticker relationship; preserve one-to-many rows. |
| `ncen_lines_of_credit` | Fund-level | `fund_id`, `line_of_credit_seqnum` | `LINE_OF_CREDIT_DETAIL.tsv` | Fund-keyed credit source; preserve one row per credit line sequence. |
| `ncen_line_of_credit_institutions` | Fund-level | `fund_id`, `line_of_credit_seqnum`, source sequence columns | `LINE_OF_CREDIT_INSTITUTION.tsv`, `LINE_OF_CREDIT_DETAIL.tsv` | Fund-keyed child relationship; parent sequence must match a credit line where practical. |
| `ncen_credit_users` | Many-to-many: (line-owner fund) × (borrower) | `fund_id` (line owner), `line_of_credit_seqnum`, `borrower_row_index` | `CREDIT_USER.tsv`, `LINE_OF_CREDIT_DETAIL.tsv` | **Not "one row per fund."** Each row represents one borrower of one credit line. The borrower has only a name (`fund_name`) and `sec_file_num`, not a fund_id. Top owner-fund had 4,976 borrower rows in 2026q1. Preserve every borrower row; do not aggregate up to fund_id. |
| `ncen_interfund_lending` | Fund-level | `fund_id`, source sequence columns | `INTER_FUND_LENDING_DETAIL.tsv` | Fund-keyed credit source; preserve one-to-many rows. |
| `ncen_interfund_borrowing` | Fund-level | `fund_id`, source sequence columns | `INTER_FUND_BORROWING_DETAIL.tsv` | Fund-keyed credit source; preserve one-to-many rows. |
| `ncen_securities_lending` | Fund-level | `fund_id`, `security_lending_seqnum` | `SECURITY_LENDING.tsv`, `SEC_LENDING_IDEMNITY_PROVIDER.tsv`, `COLLATERAL_MANAGER.tsv`, `FUND_REPORTED_INFO.tsv` | Fund-keyed lending sources join to fund data. Child provider/manager tables must preserve source sequences and validate parent lending keys where practical. |

## Latest-Flag Ownership

Latest-filing flags are deliberately excluded from Phase 1 outputs. Phase 2 must
materialize `latest_filing_flag_accession` only on accession-grain outputs and
`latest_filing_flag_fund` only on fund-grain outputs, using the dual-grain design
in `N_CEN_IMPLEMENTATION_PLAN.md`.
