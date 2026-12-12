"""Abstract connector template that orchestrates incremental, idempotent syncs."""

from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import httpx

from app.core.normalizer import NormalizedRecord, normalize_record
from app.core.state_manager import StateManager
from app.db.loader import Loader


def _max_cursor(current: Any, candidate: Any) -> Any:
    if candidate is None:
        return current
    if current is None:
        return candidate
    try:
        return candidate if candidate > current else current
    except TypeError:
        return candidate if str(candidate) > str(current) else current


@dataclass
class SyncResult:
    source: str
    stream: str
    status: str = "success"
    records_fetched: int = 0
    rows_loaded: int = 0
    pages: int = 0
    cursor_before: str | None = None
    cursor_after: str | None = None
    error: str | None = None
    started_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    finished_at: datetime | None = None

    def as_dict(self) -> dict[str, Any]:
        duration = None
        if self.finished_at is not None:
            duration = (self.finished_at - self.started_at).total_seconds()
        return {
            "source": self.source,
            "stream": self.stream,
            "status": self.status,
            "records_fetched": self.records_fetched,
            "rows_loaded": self.rows_loaded,
            "pages": self.pages,
            "cursor_before": self.cursor_before,
            "cursor_after": self.cursor_after,
            "error": self.error,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "duration_seconds": duration,
        }


class BaseConnector(ABC):
    source_name: str = "base"
    streams: tuple[str, ...] = ()

    def __init__(
        self,
        http: httpx.Client,
        state_manager: StateManager,
        loader: Loader,
    ) -> None:
        self.http = http
        self.state = state_manager
        self.loader = loader
        self._log = logging.getLogger(f"connector.{self.source_name}")
        self._headers = self.authenticate()

    @abstractmethod
    def authenticate(self) -> dict[str, str]:
        """Return request headers used for every call to the SaaS API."""

    @abstractmethod
    def fetch_page(self, stream: str, cursor: Any, page_token: str | None) -> httpx.Response:
        """Fetch one page. ``cursor`` is the persisted high-water mark."""

    @abstractmethod
    def get_records(self, stream: str, response: httpx.Response) -> list[dict[str, Any]]:
        """Extract the list of records from one page response."""

    @abstractmethod
    def extract_next_page_token(self, stream: str, response: httpx.Response) -> str | None:
        """Return the pagination token for the next page, or ``None`` when done."""

    @abstractmethod
    def get_primary_key(self, stream: str) -> str:
        """Return the record field used as the upsert primary key."""

    @abstractmethod
    def get_record_cursor_value(self, stream: str, record: dict[str, Any]) -> Any:
        """Return the incremental value used to advance the high-water mark."""

    def default_cursor(self, stream: str) -> Any:
        return None

    def parse_cursor(self, raw: str | None) -> Any:
        return raw

    def format_cursor(self, value: Any) -> str | None:
        return None if value is None else str(value)

    def table_name(self, stream: str) -> str:
        return f"{self.source_name}_{stream}"

    def prepare_record(self, stream: str, record: dict[str, Any]) -> dict[str, Any]:
        return record

    def _request(self, method: str, url: str, **kwargs: Any) -> httpx.Response:
        headers = dict(kwargs.pop("headers", {}))
        headers.update(self._headers)
        return self.http.request(method, url, headers=headers, **kwargs)

    def run_sync(self, stream: str) -> SyncResult:
        if stream not in self.streams:
            raise ValueError(
                f"{self.source_name!r} does not support stream {stream!r}; "
                f"choose from {self.streams}"
            )

        table = self.table_name(stream)
        result = SyncResult(source=self.source_name, stream=stream)

        existing = self.state.get_state(self.source_name, stream)
        raw_cursor = existing.get("last_cursor") if existing else None
        cursor = (
            self.parse_cursor(raw_cursor)
            if raw_cursor is not None
            else self.default_cursor(stream)
        )
        result.cursor_before = self.format_cursor(cursor)

        self.state.mark_running(self.source_name, stream)
        next_cursor = cursor
        page_token: str | None = None
        seen_tokens: set[str] = set()

        try:
            while True:
                response = self.fetch_page(stream, cursor, page_token)
                records = self.get_records(stream, response)
                next_page_token = self.extract_next_page_token(stream, response)

                if records:
                    normalized: list[NormalizedRecord] = []
                    for record in records:
                        prepared = self.prepare_record(stream, record)
                        normalized.append(normalize_record(prepared, table))
                        next_cursor = _max_cursor(
                            next_cursor, self.get_record_cursor_value(stream, prepared)
                        )
                    result.rows_loaded += self.loader.load_batch(
                        table, normalized, self.get_primary_key(stream)
                    )
                    result.records_fetched += len(records)
                    result.pages += 1
                    self.state.checkpoint(
                        self.source_name, stream, result.rows_loaded
                    )

                if not next_page_token:
                    break
                if next_page_token in seen_tokens:
                    self._log.warning(
                        "Repeated pagination token for %s/%s; stopping",
                        self.source_name,
                        stream,
                    )
                    break
                seen_tokens.add(next_page_token)
                page_token = next_page_token

            result.cursor_after = self.format_cursor(next_cursor)
            result.status = "success"
            self.state.save_state(
                self.source_name,
                stream,
                result.cursor_after,
                result.rows_loaded,
                "success",
            )
            return result
        except Exception as exc:
            result.status = "failed"
            result.error = str(exc)
            try:
                self.state.save_state(
                    self.source_name,
                    stream,
                    result.cursor_before,
                    result.rows_loaded,
                    "failed",
                    error_message=str(exc),
                )
            except Exception:
                self._log.exception(
                    "Could not persist failed state for %s/%s",
                    self.source_name,
                    stream,
                )
            raise
        finally:
            result.finished_at = datetime.now(timezone.utc)

    def close(self) -> None:
        close = getattr(self.http, "close", None)
        if callable(close):
            close()
