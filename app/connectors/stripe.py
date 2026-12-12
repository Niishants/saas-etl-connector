"""Stripe connector: HTTP Basic auth + ``starting_after`` cursor pagination."""

from __future__ import annotations

import base64
from typing import Any

import httpx

from app.core.base_connector import BaseConnector
from app.core.state_manager import StateManager
from app.db.loader import Loader


def next_page_token(payload: dict[str, Any]) -> str | None:
    data = payload.get("data") or []
    if payload.get("has_more") and data:
        return data[-1].get("id")
    return None


class StripeConnector(BaseConnector):
    source_name = "stripe"
    streams = ("charges", "customers")

    def __init__(
        self,
        http: httpx.Client,
        state_manager: StateManager,
        loader: Loader,
        *,
        api_key: str | None,
        api_url: str = "https://api.stripe.com/v1",
        page_size: int = 100,
    ) -> None:
        self.api_key = api_key
        self.api_url = api_url.rstrip("/")
        self.page_size = page_size
        super().__init__(http, state_manager, loader)

    def authenticate(self) -> dict[str, str]:
        if not self.api_key:
            raise ValueError("STRIPE_API_KEY is not configured")
        encoded = base64.b64encode(f"{self.api_key}:".encode()).decode()
        return {
            "Authorization": f"Basic {encoded}",
            "User-Agent": "saas-etl-connector",
        }

    def default_cursor(self, stream: str) -> Any:
        return 0

    def parse_cursor(self, raw: str | None) -> Any:
        return int(raw) if raw not in (None, "") else 0

    def format_cursor(self, value: Any) -> str | None:
        return None if value is None else str(int(value))

    def fetch_page(self, stream: str, cursor: Any, page_token: str | None) -> httpx.Response:
        params: dict[str, Any] = {
            "limit": self.page_size,
            "created[gte]": int(cursor),
        }
        if page_token:
            params["starting_after"] = page_token
        return self._request("GET", f"{self.api_url}/{stream}", params=params)

    def get_records(self, stream: str, response: httpx.Response) -> list[dict[str, Any]]:
        return response.json().get("data") or []

    def extract_next_page_token(
        self, stream: str, response: httpx.Response
    ) -> str | None:
        return next_page_token(response.json())

    def get_primary_key(self, stream: str) -> str:
        return "id"

    def get_record_cursor_value(self, stream: str, record: dict[str, Any]) -> Any:
        created = record.get("created")
        return int(created) if created is not None else None
