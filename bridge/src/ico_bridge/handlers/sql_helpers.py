# SPDX-License-Identifier: Apache-2.0
#
# Copyright 2026 Intellibold. All rights reserved.
#
# Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

"""Shared DuckDB SQL quoting, decimal formatting, relation reader, and schema helpers for bridge handlers."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Dict, List, Mapping, Optional, Sequence

import duckdb

from ico_bridge.errors import BridgeIntegrityError, ManifestValidationError
from ico_bridge.models import ResolvedDataset

ZERO = Decimal("0")

_NUMERIC_TYPE_PREFIXES = (
    "TINYINT",
    "SMALLINT",
    "INTEGER",
    "BIGINT",
    "HUGEINT",
    "UTINYINT",
    "USMALLINT",
    "UINTEGER",
    "UBIGINT",
    "FLOAT",
    "DOUBLE",
    "DECIMAL",
)
_TEMPORAL_TYPE_PREFIXES = ("DATE", "TIMESTAMP")

FORMAT_READER_TEMPLATES: Mapping[str, str] = {
    "parquet": "SELECT * FROM read_parquet({paths}, union_by_name=true)",
    "csv": "SELECT * FROM read_csv({paths}, header=true, union_by_name=true, auto_detect=true)",
    "jsonl": "SELECT * FROM read_json_auto({paths}, union_by_name=true)",
}


@dataclass(frozen=True)
class ColumnInfo:
    """Single column entry from DuckDB DESCRIBE output."""

    name: str
    duck_type: str

    @property
    def is_numeric(self) -> bool:
        upper = self.duck_type.upper()
        return any(upper.startswith(prefix) for prefix in _NUMERIC_TYPE_PREFIXES)

    @property
    def is_temporal(self) -> bool:
        upper = self.duck_type.upper()
        return any(upper.startswith(prefix) for prefix in _TEMPORAL_TYPE_PREFIXES)

    @property
    def is_struct(self) -> bool:
        return self.duck_type.upper().startswith("STRUCT")

    @property
    def is_list(self) -> bool:
        upper = self.duck_type.upper()
        return upper.endswith("[]") or "LIST" in upper


class RelationSchema:
    """Case-insensitive schema catalog for a DuckDB input relation."""

    def __init__(self, columns: Mapping[str, ColumnInfo]) -> None:
        self._by_lower: Dict[str, ColumnInfo] = {k.lower(): v for k, v in columns.items()}

    def __contains__(self, name: str) -> bool:
        return name.lower() in self._by_lower

    def get(self, name: str) -> Optional[ColumnInfo]:
        return self._by_lower.get(name.lower())

    def actual_name(self, name: str) -> Optional[str]:
        info = self.get(name)
        return info.name if info is not None else None

    def has_struct(self, name: str) -> bool:
        info = self.get(name)
        return info is not None and info.is_struct

    def has_list(self, name: str) -> bool:
        info = self.get(name)
        return info is not None and info.is_list

    def find_matching_columns(self, aliases: Sequence[str]) -> List[ColumnInfo]:
        found: List[ColumnInfo] = []
        seen: set[str] = set()
        for alias in aliases:
            key = alias.lower()
            info = self._by_lower.get(key)
            if info is not None and key not in seen:
                seen.add(key)
                found.append(info)
        return found


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def quote_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def format_decimal_9(value: Any) -> str:
    if value is None:
        return "0.000000000"
    dec = value if isinstance(value, Decimal) else Decimal(str(value))
    return f"{dec:.9f}"


def to_decimal(value: Any) -> Decimal:
    if value is None:
        return ZERO
    return value if isinstance(value, Decimal) else Decimal(str(value))


def build_reader_sql(datasets: Sequence[ResolvedDataset], *, hyperscaler: str = "") -> str:
    """Build a DuckDB relation reading strictly the manifest-enumerated files for these datasets."""
    by_format: Dict[str, List[str]] = {}
    for ds in datasets:
        for rf in ds.files:
            by_format.setdefault(ds.format, []).append(str(rf.path))

    parts: List[str] = []
    for fmt, paths in by_format.items():
        template = FORMAT_READER_TEMPLATES.get(fmt)
        if template is None:
            label = f"{hyperscaler.upper()} " if hyperscaler else ""
            raise ManifestValidationError(f"Unsupported {label}dataset format: {fmt!r}")
        list_literal = "[" + ", ".join(quote_str(p) for p in paths) + "]"
        parts.append(template.format(paths=list_literal))

    if len(parts) == 1:
        return f"({parts[0]})"
    return "(" + " UNION ALL BY NAME ".join(parts) + ")"


def describe_relation(
    con: duckdb.DuckDBPyConnection,
    relation_sql: str,
    *,
    context: str = "input",
) -> RelationSchema:
    """Inspect a DuckDB relation with DESCRIBE and return a case-insensitive RelationSchema."""
    try:
        rows = con.execute(f"DESCRIBE SELECT * FROM {relation_sql}").fetchall()
    except duckdb.Error as exc:
        raise BridgeIntegrityError(f"Failed to inspect {context} files with DuckDB: {exc}") from exc
    columns: Dict[str, ColumnInfo] = {}
    for row in rows:
        actual_name = str(row[0])
        duck_type = str(row[1])
        columns.setdefault(actual_name.lower(), ColumnInfo(name=actual_name, duck_type=duck_type))
    return RelationSchema(columns)
