"""Persist high-water marks and job status in the ``_etl_sync_state`` table."""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Engine

logger = logging.getLogger(__name__)

STATE_TABLE = "_etl_sync_state"

_CREATE_TABLE = f"""
CREATE TABLE IF NOT EXISTS {STATE_TABLE} (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    source_name VARCHAR(128) NOT NULL,
    stream_name VARCHAR(128) NOT NULL,
    last_cursor VARCHAR(512) NULL,
    last_synced_at DATETIME NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'idle',
    rows_synced BIGINT NOT NULL DEFAULT 0,
    error_message TEXT NULL,
    updated_at DATETIME NOT NULL,
    UNIQUE KEY uq_source_stream (source_name, stream_name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
"""

_CREATE_TABLE_SQLITE = f"""
CREATE TABLE IF NOT EXISTS {STATE_TABLE} (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_name VARCHAR(128) NOT NULL,
    stream_name VARCHAR(128) NOT NULL,
    last_cursor VARCHAR(512) NULL,
    last_synced_at DATETIME NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'idle',
    rows_synced BIGINT NOT NULL DEFAULT 0,
    error_message TEXT NULL,
    updated_at DATETIME NOT NULL,
    UNIQUE (source_name, stream_name)
)
"""

_UPSERT_MYSQL = f"""
INSERT INTO {STATE_TABLE}
    (source_name, stream_name, last_cursor, last_synced_at, status, rows_synced, error_message, updated_at)
VALUES
    (:source_name, :stream_name, :last_cursor, :last_synced_at, :status, :rows_synced, :error_message, :updated_at)
ON DUPLICATE KEY UPDATE
    last_cursor = VALUES(last_cursor),
    last_synced_at = VALUES(last_synced_at),
    status = VALUES(status),
    rows_synced = VALUES(rows_synced),
    error_message = VALUES(error_message),
    updated_at = VALUES(updated_at)
"""

_UPSERT_SQLITE = f"""
INSERT INTO {STATE_TABLE}
    (source_name, stream_name, last_cursor, last_synced_at, status, rows_synced, error_message, updated_at)
VALUES
    (:source_name, :stream_name, :last_cursor, :last_synced_at, :status, :rows_synced, :error_message, :updated_at)
ON CONFLICT (source_name, stream_name) DO UPDATE SET
    last_cursor = excluded.last_cursor,
    last_synced_at = excluded.last_synced_at,
    status = excluded.status,
    rows_synced = excluded.rows_synced,
    error_message = excluded.error_message,
    updated_at = excluded.updated_at
"""


def _utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


class StateManager:
    def __init__(self, engine: Engine) -> None:
        self.engine = engine

    def init_schema(self) -> None:
        ddl = _CREATE_TABLE_SQLITE if self.engine.dialect.name == "sqlite" else _CREATE_TABLE
        with self.engine.begin() as conn:
            conn.execute(text(ddl))

    def _upsert(self, values: dict[str, Any]) -> None:
        sql = _UPSERT_SQLITE if self.engine.dialect.name == "sqlite" else _UPSERT_MYSQL
        with self.engine.begin() as conn:
            conn.execute(text(sql), values)

    def get_state(self, source_name: str, stream_name: str) -> dict[str, Any] | None:
        with self.engine.connect() as conn:
            row = conn.execute(
                text(
                    f"SELECT source_name, stream_name, last_cursor, last_synced_at, "
                    f"status, rows_synced, error_message, updated_at FROM {STATE_TABLE} "
                    f"WHERE source_name = :source_name AND stream_name = :stream_name"
                ),
                {"source_name": source_name, "stream_name": stream_name},
            ).first()
        if row is None:
            return None
        return dict(row._mapping)

    def mark_running(self, source_name: str, stream_name: str) -> None:
        self._upsert(
            {
                "source_name": source_name,
                "stream_name": stream_name,
                "last_cursor": None,
                "last_synced_at": None,
                "status": "running",
                "rows_synced": 0,
                "error_message": None,
                "updated_at": _utcnow(),
            }
        )

    def checkpoint(self, source_name: str, stream_name: str, rows_synced: int) -> None:
        sql = (
            f"UPDATE {STATE_TABLE} SET rows_synced = :rows_synced, status = 'running', "
            f"updated_at = :updated_at WHERE source_name = :source_name AND stream_name = :stream_name"
        )
        with self.engine.begin() as conn:
            conn.execute(
                text(sql),
                {
                    "rows_synced": rows_synced,
                    "updated_at": _utcnow(),
                    "source_name": source_name,
                    "stream_name": stream_name,
                },
            )

    def save_state(
        self,
        source_name: str,
        stream_name: str,
        last_cursor: str | None,
        rows_synced: int,
        status: str,
        error_message: str | None = None,
    ) -> None:
        now = _utcnow()
        if error_message is not None:
            error_message = error_message[:4000]
        self._upsert(
            {
                "source_name": source_name,
                "stream_name": stream_name,
                "last_cursor": last_cursor,
                "last_synced_at": now if status == "success" else None,
                "status": status,
                "rows_synced": rows_synced,
                "error_message": error_message,
                "updated_at": now,
            }
        )

    def list_states(self) -> list[dict[str, Any]]:
        with self.engine.connect() as conn:
            rows = conn.execute(
                text(
                    f"SELECT source_name, stream_name, last_cursor, last_synced_at, status, "
                    f"rows_synced, error_message, updated_at FROM {STATE_TABLE} "
                    f"ORDER BY source_name, stream_name"
                )
            ).fetchall()
        return [dict(row._mapping) for row in rows]
