"""Flatten nested JSON and split 1-to-many child arrays into relational tables."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from typing import Any

_NON_IDENTIFIER = re.compile(r"[^0-9a-zA-Z_]+")


def sanitize_identifier(value: Any) -> str:
    cleaned = _NON_IDENTIFIER.sub("_", str(value)).strip("_").lower()
    if not cleaned:
        cleaned = "col"
    if cleaned[0].isdigit():
        cleaned = f"_{cleaned}"
    return cleaned


def _is_child_array(value: Any) -> bool:
    return isinstance(value, list) and any(isinstance(item, dict) for item in value)


def flatten(
    data: dict[str, Any],
    *,
    prefix: str = "",
    sep: str = "_",
    include_child_lists: bool = False,
) -> dict[str, Any]:
    """Recursively flatten nested dicts. Lists of dicts are treated as child rows."""

    flat: dict[str, Any] = {}
    for raw_key, value in data.items():
        key = sanitize_identifier(raw_key)
        full_key = f"{prefix}{sep}{key}" if prefix else key
        if isinstance(value, dict):
            flat.update(
                flatten(value, prefix=full_key, sep=sep, include_child_lists=include_child_lists)
            )
        elif _is_child_array(value):
            if include_child_lists:
                flat[full_key] = json.dumps(value, default=str)
        elif isinstance(value, list):
            flat[full_key] = value
        else:
            flat[full_key] = value
    return flat


def extract_children(
    data: dict[str, Any],
    table_name: str,
    *,
    sep: str = "_",
) -> dict[str, list[dict[str, Any]]]:
    """Walk the record and materialise every list-of-dicts as a child table."""

    children: dict[str, list[dict[str, Any]]] = {}

    def walk(node: dict[str, Any], path: str) -> None:
        for raw_key, value in node.items():
            key = sanitize_identifier(raw_key)
            child_path = f"{path}{sep}{key}" if path else key
            if _is_child_array(value):
                child_table = f"{table_name}{sep}{child_path}"
                rows = children.setdefault(child_table, [])
                for item in value:
                    if isinstance(item, dict):
                        rows.append(flatten(item, sep=sep, include_child_lists=True))
            elif isinstance(value, dict):
                walk(value, child_path)

    walk(data, "")
    return children


@dataclass(frozen=True)
class NormalizedRecord:
    parent: dict[str, Any]
    children: dict[str, list[dict[str, Any]]] = field(default_factory=dict)


def normalize_record(
    record: dict[str, Any],
    table_name: str,
    *,
    sep: str = "_",
) -> NormalizedRecord:
    if not isinstance(record, dict):
        raise TypeError(f"record must be a dict, got {type(record)!r}")
    children = extract_children(record, table_name, sep=sep)
    parent = flatten(record, sep=sep, include_child_lists=False)
    return NormalizedRecord(parent=parent, children=children)
