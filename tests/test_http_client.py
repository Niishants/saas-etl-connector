import httpx
import pytest
import respx

from app.core.http_client import ResilientHttpClient, RetryableHttpError


def build_client() -> ResilientHttpClient:
    return ResilientHttpClient(
        timeout=5,
        max_retries=3,
        backoff_min=0,
        backoff_max=0,
        jitter=0,
    )


@respx.mock
def test_retries_429_then_succeeds():
    route = respx.get("https://api.example.com/items").mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": "0"}),
            httpx.Response(200, json={"ok": True}),
        ]
    )

    with build_client() as client:
        response = client.get("https://api.example.com/items")

    assert response.status_code == 200
    assert response.json() == {"ok": True}
    assert route.call_count == 2


@respx.mock
def test_retries_5xx_then_succeeds():
    route = respx.get("https://api.example.com/items").mock(
        side_effect=[
            httpx.Response(503),
            httpx.Response(200, json={"ok": True}),
        ]
    )

    with build_client() as client:
        response = client.get("https://api.example.com/items")

    assert response.status_code == 200
    assert route.call_count == 2


@respx.mock
def test_does_not_retry_non_retryable_4xx():
    route = respx.get("https://api.example.com/items").mock(
        return_value=httpx.Response(404)
    )

    with build_client() as client:
        with pytest.raises(httpx.HTTPStatusError):
            client.get("https://api.example.com/items")

    assert route.call_count == 1


@respx.mock
def test_gives_up_after_max_retries():
    route = respx.get("https://api.example.com/items").mock(
        return_value=httpx.Response(500)
    )

    with build_client() as client:
        with pytest.raises(RetryableHttpError):
            client.get("https://api.example.com/items")

    assert route.call_count == 4


def test_retry_after_seconds_is_parsed():
    response = httpx.Response(
        429,
        headers={"Retry-After": "12"},
        request=httpx.Request("GET", "https://api.example.com/items"),
    )
    assert RetryableHttpError(response).retry_after == 12.0


def test_retry_after_http_date_is_parsed():
    response = httpx.Response(
        429,
        headers={"Retry-After": "Wed, 21 Oct 2015 07:28:00 GMT"},
        request=httpx.Request("GET", "https://api.example.com/items"),
    )
    assert RetryableHttpError(response).retry_after == 0.0


class _FakeOutcome:
    def __init__(self, exc: Exception | None = None) -> None:
        self._exc = exc

    def exception(self) -> Exception | None:
        return self._exc


class _FakeRetryState:
    def __init__(self, attempt_number: int, exc: Exception | None = None) -> None:
        self.attempt_number = attempt_number
        self.outcome = _FakeOutcome(exc)


def _retryable_429(retry_after: str) -> RetryableHttpError:
    response = httpx.Response(
        429,
        headers={"Retry-After": retry_after},
        request=httpx.Request("GET", "https://api.example.com/items"),
    )
    return RetryableHttpError(response)


def test_exponential_backoff_schedule():
    with ResilientHttpClient(backoff_min=2, backoff_max=60, jitter=0) as client:
        assert client._wait_strategy(_FakeRetryState(1)) == 2
        assert client._wait_strategy(_FakeRetryState(2)) == 4
        assert client._wait_strategy(_FakeRetryState(3)) == 8
        assert client._wait_strategy(_FakeRetryState(4)) == 16
        assert client._wait_strategy(_FakeRetryState(6)) == 60


def test_retry_after_overrides_exponential_schedule():
    with ResilientHttpClient(backoff_min=2, backoff_max=60, jitter=0) as client:
        assert client._wait_strategy(_FakeRetryState(1, _retryable_429("7"))) == 7
        assert client._wait_strategy(_FakeRetryState(1, _retryable_429("120"))) == 60


def test_jitter_is_bounded():
    with ResilientHttpClient(backoff_min=2, backoff_max=60, jitter=1) as client:
        delay = client._wait_strategy(_FakeRetryState(1))
        assert 2 <= delay <= 3
