"""GitHub connector: bearer token auth + RFC 5988 Link-header pagination."""

from __future__ import annotations

from typing import Any

import httpx

from app.core.base_connector import BaseConnector
from app.core.state_manager import StateManager
from app.db.loader import Loader


def parse_link_header(header: str | None) -> str | None:
    if not header:
        return None
    for part in header.split(","):
        segments = [segment.strip() for segment in part.split(";")]
        if not segments:
            continue
        url = segments[0].strip()
        if url.startswith("<") and url.endswith(">"):
            url = url[1:-1]
        for segment in segments[1:]:
            if segment.replace(" ", "") in ('rel="next"', "rel=next"):
                return url
    return None


class GithubConnector(BaseConnector):
    source_name = "github"
    streams = ("issues", "commits")

    def __init__(
        self,
        http: httpx.Client,
        state_manager: StateManager,
        loader: Loader,
        *,
        token: str | None,
        owner: str,
        repo: str,
        api_url: str = "https://api.github.com",
        per_page: int = 100,
    ) -> None:
        self.token = token
        self.owner = owner
        self.repo = repo
        self.api_url = api_url.rstrip("/")
        self.per_page = per_page
        super().__init__(http, state_manager, loader)

    def authenticate(self) -> dict[str, str]:
        if not self.token:
            raise ValueError("GITHUB_TOKEN is not configured")
        return {
            "Authorization": f"Bearer {self.token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "saas-etl-connector",
        }

    def default_cursor(self, stream: str) -> Any:
        return "1970-01-01T00:00:00Z"

    def _repo_url(self) -> str:
        return f"{self.api_url}/repos/{self.owner}/{self.repo}"

    def fetch_page(self, stream: str, cursor: Any, page_token: str | None) -> httpx.Response:
        if page_token:
            return self._request("GET", page_token)
        if stream == "issues":
            params = {
                "state": "all",
                "sort": "updated",
                "direction": "asc",
                "per_page": self.per_page,
                "since": cursor,
            }
            return self._request("GET", f"{self._repo_url()}/issues", params=params)
        if stream == "commits":
            params = {"per_page": self.per_page, "since": cursor}
            return self._request("GET", f"{self._repo_url()}/commits", params=params)
        raise ValueError(f"Unsupported GitHub stream {stream!r}")

    def get_records(self, stream: str, response: httpx.Response) -> list[dict[str, Any]]:
        payload = response.json()
        records = payload if isinstance(payload, list) else []
        if stream == "issues":
            records = [
                record for record in records if "pull_request" not in record
            ]
        return records

    def extract_next_page_token(
        self, stream: str, response: httpx.Response
    ) -> str | None:
        return parse_link_header(response.headers.get("Link"))

    def get_primary_key(self, stream: str) -> str:
        return "id" if stream == "issues" else "sha"

    def get_record_cursor_value(self, stream: str, record: dict[str, Any]) -> Any:
        if stream == "issues":
            return record.get("updated_at")
        commit = record.get("commit") or {}
        committer = commit.get("committer") or {}
        author = commit.get("author") or {}
        return committer.get("date") or author.get("date")
