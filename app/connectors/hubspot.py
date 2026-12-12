"""HubSpot connector: private-app bearer token + ``paging.next.after`` pagination."""

from __future__ import annotations

from typing import Any

import httpx

from app.core.base_connector import BaseConnector
from app.core.state_manager import StateManager
from app.db.loader import Loader


class HubspotConnector(BaseConnector):
    source_name = "hubspot"
    streams = ("contacts", "deals")

    PROPERTIES: dict[str, list[str]] = {
        "contacts": [
            "firstname",
            "lastname",
            "email",
            "phone",
            "company",
            "lifecyclestage",
            "createdate",
            "hs_lastmodifieddate",
        ],
        "deals": [
            "dealname",
            "amount",
            "dealstage",
            "pipeline",
            "closedate",
            "createdate",
            "hs_lastmodifieddate",
        ],
    }

    def __init__(
        self,
        http: httpx.Client,
        state_manager: StateManager,
        loader: Loader,
        *,
        token: str | None,
        api_url: str = "https://api.hubapi.com",
        page_size: int = 100,
    ) -> None:
        self.token = token
        self.api_url = api_url.rstrip("/")
        self.page_size = page_size
        super().__init__(http, state_manager, loader)

    def authenticate(self) -> dict[str, str]:
        if not self.token:
            raise ValueError("HUBSPOT_TOKEN is not configured")
        return {
            "Authorization": f"Bearer {self.token}",
            "Content-Type": "application/json",
            "User-Agent": "saas-etl-connector",
        }

    def default_cursor(self, stream: str) -> Any:
        return 0

    def parse_cursor(self, raw: str | None) -> Any:
        return int(raw) if raw not in (None, "") else 0

    def format_cursor(self, value: Any) -> str | None:
        return None if value is None else str(int(value))

    def fetch_page(self, stream: str, cursor: Any, page_token: str | None) -> httpx.Response:
        body: dict[str, Any] = {
            "limit": self.page_size,
            "properties": self.PROPERTIES.get(stream, []),
            "filterGroups": [
                {
                    "filters": [
                        {
                            "propertyName": "hs_lastmodifieddate",
                            "operator": "GT",
                            "value": str(int(cursor)),
                        }
                    ]
                }
            ],
            "sorts": [
                {"propertyName": "hs_lastmodifieddate", "direction": "ASCENDING"}
            ],
        }
        if page_token:
            body["after"] = page_token
        return self._request(
            "POST",
            f"{self.api_url}/crm/v3/objects/{stream}/search",
            json=body,
        )

    def get_records(self, stream: str, response: httpx.Response) -> list[dict[str, Any]]:
        return response.json().get("results") or []

    def extract_next_page_token(
        self, stream: str, response: httpx.Response
    ) -> str | None:
        payload = response.json()
        next_page = (payload.get("paging") or {}).get("next") or {}
        return next_page.get("after")

    def get_primary_key(self, stream: str) -> str:
        return "id"

    def get_record_cursor_value(self, stream: str, record: dict[str, Any]) -> Any:
        properties = record.get("properties") or {}
        raw = properties.get("hs_lastmodifieddate") or record.get("updatedAt")
        try:
            return int(raw) if raw is not None else None
        except (TypeError, ValueError):
            return None
