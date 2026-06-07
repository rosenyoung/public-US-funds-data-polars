from __future__ import annotations

from pathlib import Path
import shutil

import polars as pl

from ncen_pipeline._utils import NA_VALUES_PANDAS_DEFAULT, ensure_dir
from ncen_pipeline.metadata import read_metadata
from ncen_pipeline.paths import METADATA_DIR, RAW_DIR, RAW_TABLES_DIR


def load_quarter(quarter: str) -> dict[str, int]:
    quarter_dir = RAW_DIR / quarter
    if not quarter_dir.exists():
        raise FileNotFoundError(f"Missing extracted quarter directory: {quarter_dir}")

    read_metadata(quarter_dir)
    _copy_metadata(quarter, quarter_dir)

    output_dir = RAW_TABLES_DIR / quarter
    if output_dir.exists():
        shutil.rmtree(output_dir)
    ensure_dir(output_dir)

    counts: dict[str, int] = {}
    for tsv_path in sorted(quarter_dir.glob("*.tsv")):
        table_name = tsv_path.stem.lower()
        df = _read_tsv_as_strings(tsv_path)
        _assert_string_columns(df, tsv_path)
        df.write_parquet(output_dir / f"{table_name}.parquet")
        counts[table_name] = df.height
    return counts


def _copy_metadata(quarter: str, quarter_dir: Path) -> None:
    ensure_dir(METADATA_DIR)
    shutil.copy2(
        quarter_dir / "ncen_metadata.json",
        METADATA_DIR / f"{quarter}_ncen_metadata.json",
    )


def _read_tsv_as_strings(path: Path) -> pl.DataFrame:
    lf = pl.scan_csv(
        path,
        separator="\t",
        null_values=NA_VALUES_PANDAS_DEFAULT,
        infer_schema_length=0,
    )
    schema = lf.collect_schema()
    lf = lf.rename({name: name.lower() for name in schema.names()})
    return lf.collect()


def _assert_string_columns(df: pl.DataFrame, path: Path) -> None:
    non_string = [
        column
        for column, dtype in zip(df.columns, df.dtypes)
        if dtype != pl.String
    ]
    if non_string:
        raise TypeError(
            f"Raw N-CEN loader expected all-string columns for {path.name}; "
            f"found non-string columns: {non_string}"
        )
