"""Official Garmin Personal API adapter against a stub server (httpx.MockTransport).

The stub follows Garmin's documented contract only (see garmin-api-research.md). No real Garmin
calls are made here; see tests/garmin_live for the opt-in test against the real API.
"""

from __future__ import annotations

import base64
import json
import time
from collections.abc import Callable
from datetime import date

import httpx
import pytest

from app.providers.base import (
    InvalidCredentials,
    ProviderResponseError,
    ProviderUnavailable,
    RateLimited,
)
from app.providers.garmin_personal import GarminPersonalApiProvider

BASE = "https://personal.connectapi.garmin.com"
KEY = "test-personal-api-key"
CREDS = {"api_key": KEY}


def jwt(exp: float) -> str:
    def part(data: dict) -> str:
        return base64.urlsafe_b64encode(json.dumps(data).encode()).rstrip(b"=").decode()

    return f"{part({'alg': 'RS256'})}.{part({'exp': exp})}.signature"


class StubGarmin:
    """Programmable Garmin stub. Records every request."""

    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []
        self.activities: list[dict] = []
        self.token_responses: list[httpx.Response] = []
        self.data_responses: list[httpx.Response] = []
        self.token = jwt(time.time() + 86400)

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        path = request.url.path
        if path.endswith("/personal-api-key/token"):
            if self.token_responses:
                return self.token_responses.pop(0)
            if request.headers.get("Authorization") != f"ApiKey {KEY}":
                return httpx.Response(401)
            return httpx.Response(200, text=self.token)
        if request.headers.get("Authorization") != f"Bearer {self.token}":
            return httpx.Response(401)
        if self.data_responses:
            return self.data_responses.pop(0)
        if path == "/activity-service/activity/activityTypes/simple":
            return httpx.Response(
                200,
                json=[
                    {"key": "running", "parent": None},
                    {"key": "trail_running", "parent": "running"},
                    {"key": "cycling", "parent": None},
                ],
            )
        if path == "/activitylist-service/activities/search/activities":
            start, limit = int(request.url.params["start"]), int(request.url.params["limit"])
            return httpx.Response(200, json=self.activities[start : start + limit])
        return httpx.Response(404)

    def calls(self, suffix: str) -> list[httpx.Request]:
        return [r for r in self.requests if r.url.path.endswith(suffix)]


@pytest.fixture
def garmin() -> StubGarmin:
    return StubGarmin()


@pytest.fixture
def sleeps() -> list[float]:
    return []


@pytest.fixture
def provider(garmin: StubGarmin, sleeps: list[float]) -> Callable[..., GarminPersonalApiProvider]:
    def _make(**kwargs: object) -> GarminPersonalApiProvider:
        options = {"max_retries": 2, "page_size": 2, **kwargs}
        return GarminPersonalApiProvider(
            base_url=BASE,
            http_client=httpx.Client(transport=httpx.MockTransport(garmin)),
            sleep=sleeps.append,
            **options,  # type: ignore[arg-type]
        )

    return _make


def test_validation_exchanges_the_key_for_a_token_with_the_documented_header(
    provider: Callable[..., GarminPersonalApiProvider], garmin: StubGarmin
) -> None:
    provider().validate_connection(CREDS)

    (request,) = garmin.calls("/personal-api-key/token")
    assert request.method == "POST"
    assert request.url == f"{BASE}/personalapitoken-service/personal-api/personal-api-key/token"
    assert request.headers["Authorization"] == f"ApiKey {KEY}"


@pytest.mark.parametrize("status", [401, 403])
def test_rejected_key_is_invalid_credentials(
    provider: Callable[..., GarminPersonalApiProvider], garmin: StubGarmin, status: int
) -> None:
    garmin.token_responses.append(httpx.Response(status))

    with pytest.raises(InvalidCredentials):
        provider().validate_connection(CREDS)


def test_missing_key_is_invalid_credentials(
    provider: Callable[..., GarminPersonalApiProvider],
) -> None:
    with pytest.raises(InvalidCredentials):
        provider().validate_connection({})


def test_malformed_token_response_is_a_response_error(
    provider: Callable[..., GarminPersonalApiProvider], garmin: StubGarmin
) -> None:
    garmin.token_responses.append(httpx.Response(200, text="not-a-jwt"))

    with pytest.raises(ProviderResponseError):
        provider().validate_connection(CREDS)


def test_token_is_cached_and_reused(
    provider: Callable[..., GarminPersonalApiProvider], garmin: StubGarmin
) -> None:
    adapter = provider()
    adapter.running_type_keys(CREDS)
    list(adapter.fetch_activities(CREDS, date(2026, 11, 1), date(2026, 12, 1)))

    assert len(garmin.calls("/personal-api-key/token")) == 1


def test_token_close_to_expiry_is_renewed(
    provider: Callable[..., GarminPersonalApiProvider], garmin: StubGarmin
) -> None:
    garmin.token = jwt(time.time() + 600)  # within the 1 h renewal margin
    adapter = provider()
    adapter.running_type_keys(CREDS)
    list(adapter.fetch_activities(CREDS, date(2026, 11, 1), date(2026, 12, 1)))

    assert len(garmin.calls("/personal-api-key/token")) == 2


def test_running_type_keys_include_subtypes_only_of_running(
    provider: Callable[..., GarminPersonalApiProvider],
) -> None:
    assert provider().running_type_keys(CREDS) == {"running", "trail_running"}


def test_fetch_paginates_with_documented_parameters(
    provider: Callable[..., GarminPersonalApiProvider], garmin: StubGarmin
) -> None:
    garmin.activities = [{"activityId": i} for i in range(5)]

    result = list(
        provider(page_size=2).fetch_activities(CREDS, date(2026, 11, 1), date(2026, 12, 1))
    )

    assert [a["activityId"] for a in result] == [0, 1, 2, 3, 4]
    searches = garmin.calls("/activities/search/activities")
    assert [r.url.params["start"] for r in searches] == ["0", "2", "4"]
    params = searches[0].url.params
    assert params["startDate"] == "2026-11-01"
    assert params["endDate"] == "2026-12-01"
    assert params["activityType"] == "running"
    assert params["limit"] == "2"


def test_exact_multiple_of_page_size_requests_one_empty_page(
    provider: Callable[..., GarminPersonalApiProvider], garmin: StubGarmin
) -> None:
    garmin.activities = [{"activityId": i} for i in range(4)]

    result = list(
        provider(page_size=2).fetch_activities(CREDS, date(2026, 11, 1), date(2026, 12, 1))
    )

    assert len(result) == 4
    assert len(garmin.calls("/activities/search/activities")) == 3


def test_partial_data_is_passed_through_for_normalization(
    provider: Callable[..., GarminPersonalApiProvider], garmin: StubGarmin
) -> None:
    garmin.activities = [{"activityId": 1}, "garbage", {"activityId": 2, "distance": None}]

    result = list(
        provider(page_size=10).fetch_activities(CREDS, date(2026, 11, 1), date(2026, 12, 1))
    )

    assert result == [{"activityId": 1}, {"activityId": 2, "distance": None}]


def test_rate_limit_honours_retry_after_then_succeeds(
    provider: Callable[..., GarminPersonalApiProvider], garmin: StubGarmin, sleeps: list[float]
) -> None:
    garmin.data_responses.append(httpx.Response(429, headers={"Retry-After": "7"}))

    keys = provider().running_type_keys(CREDS)

    assert "running" in keys
    assert sleeps == [7.0]


def test_persistent_rate_limit_raises_rate_limited_with_retry_after(
    provider: Callable[..., GarminPersonalApiProvider], garmin: StubGarmin, sleeps: list[float]
) -> None:
    garmin.data_responses.extend(
        [httpx.Response(429, headers={"Retry-After": "5"}) for _ in range(3)]
    )

    with pytest.raises(RateLimited) as excinfo:
        provider(max_retries=2).running_type_keys(CREDS)

    assert excinfo.value.retry_after_seconds == 5.0
    assert len(sleeps) == 2


def test_server_errors_are_retried_with_backoff_then_unavailable(
    provider: Callable[..., GarminPersonalApiProvider], garmin: StubGarmin, sleeps: list[float]
) -> None:
    garmin.data_responses.extend([httpx.Response(503) for _ in range(3)])

    with pytest.raises(ProviderUnavailable):
        provider(max_retries=2).running_type_keys(CREDS)

    assert sleeps == [0.5, 1.0]


def test_timeouts_are_retried_then_unavailable(sleeps: list[float]) -> None:
    def timeout(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out", request=request)

    adapter = GarminPersonalApiProvider(
        base_url=BASE,
        http_client=httpx.Client(transport=httpx.MockTransport(timeout)),
        max_retries=1,
        sleep=sleeps.append,
    )

    with pytest.raises(ProviderUnavailable, match="ReadTimeout"):
        adapter.running_type_keys(CREDS)  # worker path: retried
    assert len(sleeps) == 1


def test_expired_token_is_renewed_once_then_reported_as_invalid(
    provider: Callable[..., GarminPersonalApiProvider], garmin: StubGarmin
) -> None:
    garmin.data_responses.extend([httpx.Response(401), httpx.Response(401)])

    with pytest.raises(InvalidCredentials):
        provider().running_type_keys(CREDS)

    assert len(garmin.calls("/personal-api-key/token")) == 2


def test_bad_request_is_a_non_retryable_response_error(
    provider: Callable[..., GarminPersonalApiProvider], garmin: StubGarmin, sleeps: list[float]
) -> None:
    garmin.data_responses.append(httpx.Response(400, text="secret echo"))

    with pytest.raises(ProviderResponseError) as excinfo:
        provider().running_type_keys(CREDS)

    assert "secret echo" not in str(excinfo.value)
    assert sleeps == []


def test_api_key_never_appears_in_error_messages(
    provider: Callable[..., GarminPersonalApiProvider], garmin: StubGarmin
) -> None:
    garmin.token_responses.append(httpx.Response(401))

    with pytest.raises(InvalidCredentials) as excinfo:
        provider().validate_connection(CREDS)

    assert KEY not in str(excinfo.value)


def test_connection_validation_does_not_retry_so_it_fits_the_gateway_timeout(
    provider: Callable[..., GarminPersonalApiProvider], garmin: StubGarmin, sleeps: list[float]
) -> None:
    garmin.token_responses.extend([httpx.Response(503), httpx.Response(200, text=garmin.token)])

    with pytest.raises(ProviderUnavailable):
        provider(max_retries=3).validate_connection(CREDS)

    assert sleeps == []
    assert len(garmin.calls("/personal-api-key/token")) == 1
