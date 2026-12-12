"""Resilient HTTPX client with Tenacity exponential backoff and Retry-After support."""

from __future__ import annotations

import logging
import random
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any

import httpx
from tenacity import Retrying, RetryCallState, retry_if_exception_type, stop_after_attempt

logger = logging.getLogger(__name__)


class RetryableHttpError(Exception):
    """Raised for HTTP 429 / 5xx responses so Tenacity can retry them."""

    def __init__(self, response: httpx.Response) -> None:
        self.response = response
        self.status_code = response.status_code
        super().__init__(f"Retryable HTTP {self.status_code} for {response.url}")

    @property
    def retry_after(self) -> float | None:
        raw = self.response.headers.get("Retry-After")
        if not raw:
            return None
        try:
            return max(0.0, float(raw))
        except ValueError:
            pass
        try:
            parsed = parsedate_to_datetime(raw)
        except (TypeError, ValueError):
            return None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return max(0.0, (parsed - datetime.now(timezone.utc)).total_seconds())


class ResilientHttpClient:
    def __init__(
        self,
        *,
        base_url: str | None = None,
        headers: dict[str, str] | None = None,
        timeout: float = 30.0,
        max_retries: int = 5,
        backoff_min: float = 2.0,
        backoff_max: float = 60.0,
        jitter: float = 1.0,
        client: httpx.Client | None = None,
    ) -> None:
        self._client = client or httpx.Client(
            base_url=base_url or "",
            headers=headers,
            timeout=timeout,
        )
        self._backoff_min = max(0.0, backoff_min)
        self._backoff_max = max(self._backoff_min, backoff_max)
        self._jitter = max(0.0, jitter)
        self._retryer = Retrying(
            retry=retry_if_exception_type((RetryableHttpError, httpx.TransportError)),
            stop=stop_after_attempt(max_retries + 1),
            wait=self._wait_strategy,
            before_sleep=self._log_retry,
            reraise=True,
        )

    def _wait_strategy(self, retry_state: RetryCallState) -> float:
        outcome = retry_state.outcome
        exc = outcome.exception() if outcome is not None else None
        if isinstance(exc, RetryableHttpError) and exc.retry_after is not None:
            return min(exc.retry_after, self._backoff_max)
        exponent = max(0, retry_state.attempt_number - 1)
        delay = min(self._backoff_max, self._backoff_min * (2 ** exponent))
        return delay + random.uniform(0, self._jitter)

    @staticmethod
    def _log_retry(retry_state: RetryCallState) -> None:
        exc = retry_state.outcome.exception() if retry_state.outcome else None
        logger.warning(
            "Retrying (attempt %s) after %r",
            retry_state.attempt_number,
            exc,
        )

    def _send(self, method: str, url: str, **kwargs: Any) -> httpx.Response:
        response = self._client.request(method, url, **kwargs)
        if response.status_code == 429 or 500 <= response.status_code < 600:
            raise RetryableHttpError(response)
        return response

    def request(self, method: str, url: str, **kwargs: Any) -> httpx.Response:
        response = self._retryer(self._send, method, url, **kwargs)
        response.raise_for_status()
        return response

    def get(self, url: str, **kwargs: Any) -> httpx.Response:
        return self.request("GET", url, **kwargs)

    def post(self, url: str, **kwargs: Any) -> httpx.Response:
        return self.request("POST", url, **kwargs)

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> "ResilientHttpClient":
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()
