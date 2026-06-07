from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class TableSpec:
    table_name: str
    file_name: str
    columns: list[str]
    primary_key: list[str]

    @property
    def lower_primary_key(self) -> list[str]:
        return [column.lower() for column in self.primary_key]


def read_metadata(quarter_dir: Path) -> dict[str, Any]:
    metadata_path = quarter_dir / "ncen_metadata.json"
    if not metadata_path.exists():
        raise FileNotFoundError(f"Missing metadata file: {metadata_path}")
    with metadata_path.open("r", encoding="utf-8") as fh:
        return json.load(fh)


def metadata_tables(metadata: dict[str, Any]) -> list[TableSpec]:
    return [_table_spec(table) for table in metadata.get("tables", [])]


def metadata_table_map(metadata: dict[str, Any]) -> dict[str, TableSpec]:
    return {table.table_name: table for table in metadata_tables(metadata)}


def _table_spec(table: dict[str, Any]) -> TableSpec:
    file_name = _table_file_name(table)
    schema = table.get("tableSchema", {})
    columns = [_column_name(column) for column in schema.get("columns", [])]
    primary_key = _primary_key(schema)
    return TableSpec(
        table_name=Path(file_name).stem.lower(),
        file_name=file_name,
        columns=columns,
        primary_key=primary_key,
    )


def _table_file_name(table: dict[str, Any]) -> str:
    url = table.get("url") or table.get("tableUrl")
    if url:
        normalized = str(url).replace("\\", "/")
        return Path(normalized).name
    title = _scalar(table.get("titles") or table.get("name") or table.get("title"))
    if title:
        return title if title.lower().endswith(".tsv") else f"{title}.tsv"
    raise ValueError(f"Could not determine table file name from metadata: {table}")


def _column_name(column: dict[str, Any]) -> str:
    value = _scalar(column.get("titles") or column.get("name"))
    if not value:
        raise ValueError(f"Could not determine column name from metadata: {column}")
    return value


def _primary_key(schema: dict[str, Any]) -> list[str]:
    raw = schema.get("PrimaryKey", schema.get("primaryKey", []))
    if raw is None:
        return []
    if isinstance(raw, str):
        return [part.strip() for part in raw.split(",") if part.strip()]
    if isinstance(raw, list):
        values = []
        for item in raw:
            value = _scalar(item)
            if value:
                values.append(value)
        return values
    value = _scalar(raw)
    return [value] if value else []


def _scalar(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, list):
        if not value:
            return None
        return _scalar(value[0])
    if isinstance(value, dict):
        for key in ("value", "name", "titles", "title"):
            result = _scalar(value.get(key))
            if result:
                return result
        return None
    return str(value)
