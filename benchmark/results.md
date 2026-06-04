# Polars Pipeline Benchmark

Measured command:

```powershell
uv run python -m polars_pipeline.run --timing --quarter 2024q4 --quarter 2025q1
```

The timing block measures Polars pipeline work only. The surrounding Stata-baseline verification reads still run in this command, but are not included in the per-step totals below.

## Results

| Step | Quarter | Polars wall-clock | Legacy wall-clock |
|---|---:|---:|---:|
| Download | 2024q4 | not measured | ~30 s |
| Download | 2025q1 | not measured | ~30 s |
| Load + enrich | 2024q4 | 31.4 s | 67 min |
| Load + enrich | 2025q1 | 21.1 s | ~5 min |
| Clean quarter | 2024q4 | 7.3 s | included in Stata D/E/F total |
| Clean quarter | 2025q1 | 4.9 s | included in Stata D/E/F total |
| Unique holdings | both | 11.1 s | included in Stata D/E/F total |
| Masterfile | 2024q4 | 104.2 s | included in Stata D/E/F total |
| Masterfile | 2025q1 | 31.1 s | included in Stata D/E/F total |
| Clean + unique + masterfiles | both | 158.6 s | ~12 min |
| Total critical path after download | both | 211.1 s | ~84 min |

Polars pipeline runs the 2-quarter test in 211.1 seconds vs ~84 minutes for the pandas + Stata pipeline -- ~24x faster.

## Hardware

- CPU: 12th Gen Intel(R) Core(TM) i9-12900K, 16 cores / 24 logical processors
- RAM: 63.7 GB
- OS: Windows 11 10.0.26200
- Python: 3.14.3 via `uv`
