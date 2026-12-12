"""Idempotent, schema-inferring batch loader built on SQLAlchemy Core."""

from __future__ import annotations

import logging
import re
from collections.abc import Sequence
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    DateTime,
    Float,
    JSON,
    MetaData,
    String,
    Table,
    Text,
    inspect,
    text,
)
from sqlalchemy.dialects.mysql import MEDIUMTEXT
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.engine import Engine

from app.core.normalizer import NormalizedRecord

logger = logging.getLogger(__name__)

_ISO_DATETIME = re.compile(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}")


def maybe_parse_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str) and _ISO_DATETIME.match(value):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
    else:
        return None
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
    return parsed


class Loader:
    def __init__(self, engine: Engine, batch_size: int = 500) -> None:
        self.engine = engine
        self.batch_size = max(1, batch_size)

    def _long_text_type(self) -> Any:
        if self.engine.dialect.name == "mysql":
            return MEDIUMTEXT()
        return Text()

    def _infer_type(self, values: Sequence[Any], *, is_pk: bool = False) -> Any:
        for value in values:
            if value is None:
                continue
            if isinstance(value, bool):
                return Boolean()
            if isinstance(value, int):
                return BigInteger()
            if isinstance(value, float):
                return Float()
            if isinstance(value, datetime):
                return DateTime()
            if isinstance(value, (list, dict)):
                return JSON()
            if isinstance(value, str):
                if maybe_parse_datetime(value) is not None:
                    return DateTime()
                return String(255) if is_pk else self._long_text_type()
            return self._long_text_type()
        return String(255) if is_pk else self._long_text_type()

    def ensure_table(
        self,
        table_name: str,
        rows: Sequence[dict[str, Any]],
        pk_columns: Sequence[str],
    ) -> None:
        columns: dict[str, list[Any]] = {}
        for row in rows:
            for name, value in row.items():
                columns.setdefault(name, []).append(value)
        if not columns:
            return

        pk_set = set(pk_columns)
        metadata = MetaData()
        table_columns = []
        for name, values in columns.items():
            is_pk = name in pk_set
            column_type = self._infer_type(values, is_pk=is_pk)
            if is_pk and not isinstance(column_type, (BigInteger, String)):
                column_type = String(255)
            if is_pk and isinstance(column_type, String) and column_type.length is None:
                column_type = String(255)
            table_columns.append(
                Column(name, column_type, primary_key=is_pk, nullable=not is_pk)
            )

        table = Table(table_name, metadata, *table_columns)
        metadata.create_all(self.engine, tables=[table], checkfirst=True)
        self._add_missing_columns(table_name, columns, pk_set)
        self._align_existing_columns(table_name, columns, pk_set)

    def _add_missing_columns(
        self,
        table_name: str,
        columns: dict[str, list[Any]],
        pk_set: set[str],
    ) -> None:
        inspector = inspect(self.engine)
        if not inspector.has_table(table_name):
            return
        existing = {column["name"] for column in inspector.get_columns(table_name)}
        missing = [name for name in columns if name not in existing]
        if not missing:
            return

        preparer = self.engine.dialect.identifier_preparer
        with self.engine.begin() as conn:
            for name in missing:
                column_type = self._infer_type(columns[name], is_pk=name in pk_set)
                compiled = column_type.compile(dialect=self.engine.dialect)
                conn.execute(
                    text(
                        f"ALTER TABLE {preparer.quote(table_name)} "
                        f"ADD COLUMN {preparer.quote(name)} {compiled}"
                    )
                )

    def _align_existing_columns(
        self,
        table_name: str,
        columns: dict[str, list[Any]],
        pk_set: set[str],
    ) -> None:
        inspector = inspect(self.engine)
        if not inspector.has_table(table_name):
            return
        existing = {column["name"]: column for column in inspector.get_columns(table_name)}
        preparer = self.engine.dialect.identifier_preparer

        widen: list[tuple[str, Any]] = []
        for name, values in columns.items():
            if name in pk_set or name not in existing:
                continue
            current_type = existing[name]["type"]
            if not isinstance(current_type, String) or current_type.length is None:
                continue
            longest = max(
                (
                    len(value)
                    for value in values
                    if isinstance(value, str) and maybe_parse_datetime(value) is None
                ),
                default=0,
            )
            if longest > current_type.length:
                widen.append((name, self._long_text_type()))

        if not widen:
            return
        with self.engine.begin() as conn:
            for name, column_type in widen:
                compiled = column_type.compile(dialect=self.engine.dialect)
                conn.execute(
                    text(
                        f"ALTER TABLE {preparer.quote(table_name)} "
                        f"MODIFY {preparer.quote(name)} {compiled}"
                    )
                )

    def _upsert(
        self,
        table_name: str,
        rows: Sequence[dict[str, Any]],
        pk_columns: Sequence[str],
    ) -> int:
        if not rows:
            return 0

        self.ensure_table(table_name, rows, pk_columns)

        table = Table(table_name, MetaData(), autoload_with=self.engine)
        valid_columns = [column.name for column in table.columns]
        effective_pk = [name for name in pk_columns if name in valid_columns]

        prepared: list[dict[str, Any]] = []
        for row in rows:
            clean = {name: row.get(name) for name in valid_columns}
            for name, value in list(clean.items()):
                if isinstance(table.c[name].type, DateTime) and not isinstance(
                    value, datetime
                ):
                    clean[name] = maybe_parse_datetime(value)
            if effective_pk and any(clean.get(name) is None for name in effective_pk):
                continue
            prepared.append(clean)

        if effective_pk:
            deduped: dict[tuple[Any, ...], dict[str, Any]] = {}
            for row in prepared:
                deduped[tuple(row.get(name) for name in effective_pk)] = row
            prepared = list(deduped.values())

        rows_loaded = len(prepared)
        for start in range(0, len(prepared), self.batch_size):
            chunk = prepared[start : start + self.batch_size]
            self._insert_chunk(table, chunk, effective_pk)
        return rows_loaded

    def _insert_chunk(
        self,
        table: Table,
        chunk: Sequence[dict[str, Any]],
        pk_columns: Sequence[str],
    ) -> None:
        if not chunk:
            return

        pk_set = set(pk_columns)
        update_columns = {
            column.name: None
            for column in table.columns
            if column.name not in pk_set
        }

        if self.engine.dialect.name == "mysql":
            statement = mysql_insert(table).values(list(chunk))
            if update_columns:
                statement = statement.on_duplicate_key_update(
                    **{name: statement.inserted[name] for name in update_columns}
                )
            elif pk_columns:
                primary = pk_columns[0]
                statement = statement.on_duplicate_key_update(
                    **{primary: statement.inserted[primary]}
                )
        elif self.engine.dialect.name == "sqlite":
            statement = sqlite_insert(table).values(list(chunk))
            if update_columns:
                statement = statement.on_conflict_do_update(
                    index_elements=[table.c[name] for name in pk_columns],
                    set_={name: getattr(statement.excluded, name) for name in update_columns},
                )
            elif pk_columns:
                statement = statement.on_conflict_do_nothing(
                    index_elements=[table.c[name] for name in pk_columns]
                )
        else:
            statement = table.insert().values(list(chunk))

        with self.engine.begin() as conn:
            conn.execute(statement)

    def load_batch(
        self,
        parent_table: str,
        records: Sequence[NormalizedRecord],
        primary_key: str = "id",
    ) -> int:
        if not records:
            return 0

        parent_rows: list[dict[str, Any]] = []
        children: dict[str, list[dict[str, Any]]] = {}
        foreign_key = f"{parent_table}_id"

        for record in records:
            parent_key_value = record.parent.get(primary_key)
            if parent_key_value is None:
                logger.warning(
                    "Skipping %s record without primary key %r", parent_table, primary_key
                )
                continue
            parent_rows.append(record.parent)
            for child_table, child_rows in record.children.items():
                bucket = children.setdefault(child_table, [])
                for child_row in child_rows:
                    row = dict(child_row)
                    row[foreign_key] = parent_key_value
                    bucket.append(row)

        child_pks: dict[str, list[str]] = {}
        for child_table, child_rows in children.items():
            if all(row.get("id") is not None for row in child_rows):
                child_pks[child_table] = [foreign_key, "id"]
                continue
            counters: dict[Any, int] = {}
            for row in child_rows:
                parent_value = row[foreign_key]
                index = counters.get(parent_value, 0)
                row["_etl_row_index"] = index
                counters[parent_value] = index + 1
            child_pks[child_table] = [foreign_key, "_etl_row_index"]

        loaded = self._upsert(parent_table, parent_rows, [primary_key])
        for child_table, child_rows in children.items():
            loaded += self._upsert(child_table, child_rows, child_pks[child_table])
        return loaded
