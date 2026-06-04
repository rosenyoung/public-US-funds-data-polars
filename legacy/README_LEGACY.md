# Legacy Pandas + Stata Pipeline

This directory archives the original N-PORT processing pipeline. It remains useful for reproducing the historical Stata baseline, but it is no longer the primary build path.

## I. INTRODUCTION

This repository contains a full pipeline to download, parse, clean, and assemble SEC N-PORT filings into research-ready datasets. N-PORT forms are quarterly filings from registered investment companies and include detailed portfolio holdings.

The legacy pipeline uses a mix of Bash, Python, and Stata. The legacy directory contains the following files:

- `B_processing_functions_nport.py` -- Python helpers for processing TSVs.
- `C_nport_build.py` -- Python script that orchestrates a single-quarter build.
- `D_clean_quarters.do` -- Stata script that cleans single-quarter processed data.
- `E_unique_portfolio_holdings.do` -- Stata script that standardizes unique holdings across quarters.
- `F_masterfile_quarters.do` -- Stata script that builds standardized and cleaned masterfiles.
- `NPORT_Master.do` -- Stata controller.

The downloader `A_download_nport.sh` remains at the repository root because it is still used by the Polars orchestrator.

## II. ONE-TIME SETUP

You must set paths so outputs are created in the right place.

### Edit `NPORT_Master.do`

The base path refers to the folder containing `NPORT_Master.do`. Data created by the legacy pipeline are automatically saved under that path in new subfolders: `raw`, `processed`, `cleaned`, `extra`, and `masterfile`.

Set a contact email used in SEC request headers before downloading N-PORT TSV files:

```stata
global sec_email "your_email@institution.edu"
```

Specify which quarters to include in `NPORT_Master.do`:

```stata
local startq = "2019q4"
local endq   = "2024q4"
```

If your Stata environment requires user-contributed packages (`egenmore`, `mmerge`, `ftools`, `gtools`), uncomment the corresponding `ssc install` lines near the top of `NPORT_Master.do`.

If Python packages are missing, install them in the environment used by Stata:

```powershell
pip3 install pandas
```

## Running the Legacy Pipeline

From the repository root:

```powershell
stata-mp -b do legacy/NPORT_Master.do
```

Or from this `legacy/` directory:

```powershell
stata-mp -b do NPORT_Master.do
```
