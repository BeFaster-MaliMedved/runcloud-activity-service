"""Official adapter for the Garmin Connect Personal API.

Only functionality verified in Garmin's official documentation is used (see
runcloud-infrastructure/docs/integrations/garmin-api-research.md):

- Token: POST {base}/personalapitoken-service/personal-api/personal-api-key/token with
  `Authorization: ApiKey <key>`. The response body is the access token (a JWT). Access tokens are
  valid for 24 h or until the key expires; there are no refresh tokens: a new token is requested
  with the key.
- Data: `Authorization: Bearer <token>`.
  - GET /activitylist-service/activities/search/activities (start, limit, startDate, endDate,
    activityType, sortOrder): paginated SummarizedActivityDTO list.
  - GET /activity-service/activity/activityTypes/simple: [{key, parent}].
  - GET /activity-service/activity/{activityId}: activity details.

Rate limits are not documented: 429 responses are handled defensively (Retry-After honoured,
bounded retries). Garmin documents no key-revocation endpoint: the user deletes the key in
Garmin Connect.
"""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import threading
import time
from collections.abc import Callable, Iterator
from datetime import date
from typing import Any

import httpx

from app.providers.base import (
    ConnectionInfo,
    Credentials,
    InvalidCredentials,
    ProviderResponseError,
    ProviderUnavailable,
    RateLimited,
    RawActivity,
)

logger = logging.getLogger(__name__)

TOKEN_PATH = "/personalapitoken-service/personal-api/personal-api-key/token"
SEARCH_PATH = "/activitylist-service/activities/search/activities"
TYPES_PATH = "/activity-service/activity/activityTypes/simple"
DETAIL_PATH = "/activity-service/activity/{activity_id}"

TOKEN_RENEW_BEFORE_SECONDS = 3600  # same margin as Garmin's reference client
MAX_RETRY_AFTER_SECONDS = 60.0
MAX_PAGES = 50
TYPES_CACHE_SECONDS = 48 * 3600


def _jwt_expiry(token: str) -> float:
    """`exp` of the access token, read without verification (only to know when to renew)."""
    try:
        payload = token.split(".")[1]
        claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
        return float(claims["exp"])
    except (IndexError, KeyError, TypeError, ValueError):
        raise ProviderResponseError(
            "Garmin returned an access token in an unexpected format."
        ) from None


def _api_key(credentials: Credentials) -> str:
    key = credentials.get("api_key")
    if not isinstance(key, str) or not key.strip():
        raise InvalidCredentials("No Garmin Personal API key is stored for this connection.")
    return key.strip()


class GarminPersonalApiProvider:
    name = "garmin_personal"
    source = "garmin"

    def __init__(
        self,
        *,
        base_url: str,
        http_client: httpx.Client,
        max_retries: int = 3,
        page_size: int = 100,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._http = http_client
        self._max_retries = max_retries
        self._page_size = page_size
        self._sleep = sleep
        self._clock = clock
        self._lock = threading.Lock()
        # In-memory only: sha256(key) -> (access token, expiry). Tokens are never persisted.
        self._tokens: dict[str, tuple[str, float]] = {}
        self._types: tuple[frozenset[str], float] | None = None

    # ------------------------------------------------------------------ authentication
    def _token(self, api_key: str, *, force: bool = False, retries: int | None = None) -> str:
        fingerprint = hashlib.sha256(api_key.encode()).hexdigest()
        with self._lock:
            cached = self._tokens.get(fingerprint)
        if cached and not force and cached[1] - self._clock() > TOKEN_RENEW_BEFORE_SECONDS:
            return cached[0]
        response = self._send(
            "POST",
            TOKEN_PATH,
            retries=retries,
            headers={"Authorization": f"ApiKey {api_key}", "Accept": "*/*"},
        )
        if response.status_code in (401, 403):
            raise InvalidCredentials(
                "Garmin rejected the Personal API key (wrong, expired or deleted). "
                "Create a new key in Garmin Connect and reconnect."
            )
        self._raise_for_status(response, "token request")
        token = response.text.strip()
        expiry = _jwt_expiry(token)
        with self._lock:
            self._tokens[fingerprint] = (token, expiry)
        return token

    def validate_connection(self, credentials: Credentials) -> ConnectionInfo:
        # Called inside an API request (behind Kong's 30 s upstream timeout): one attempt only.
        # Transient failures surface as "try again later"; the worker's calls do retry.
        self._token(_api_key(credentials), force=True, retries=0)
        return ConnectionInfo(external_account_id=None)

    # ------------------------------------------------------------------ data
    def running_type_keys(self, credentials: Credentials) -> frozenset[str]:
        if self._types and self._types[1] > self._clock():
            return self._types[0]
        data = self._get_json(credentials, TYPES_PATH)
        if not isinstance(data, list):
            raise ProviderResponseError("Garmin returned activity types in an unexpected format.")
        keys = frozenset(
            item["key"]
            for item in data
            if isinstance(item, dict)
            and isinstance(item.get("key"), str)
            and (item["key"] == "running" or item.get("parent") == "running")
        )
        if "running" not in keys:
            raise ProviderResponseError("Garmin's activity types do not include 'running'.")
        self._types = (keys, self._clock() + TYPES_CACHE_SECONDS)
        return keys

    def fetch_activities(
        self, credentials: Credentials, start: date, end: date
    ) -> Iterator[RawActivity]:
        for page in range(MAX_PAGES):
            params = {
                "start": page * self._page_size,
                "limit": self._page_size,
                "startDate": start.isoformat(),
                "endDate": end.isoformat(),
                "activityType": "running",
                "sortOrder": "asc",
            }
            data = self._get_json(credentials, SEARCH_PATH, params=params)
            if not isinstance(data, list):
                raise ProviderResponseError("Garmin returned activities in an unexpected format.")
            yield from (item for item in data if isinstance(item, dict))
            if len(data) < self._page_size:
                return
        # Never end "successfully" with a partial result: a complete fetch is what allows
        # activities missing from it to be treated as deleted.
        raise ProviderResponseError(
            f"Garmin returned more than {MAX_PAGES} pages of activities for one range."
        )

    def get_activity(self, credentials: Credentials, external_id: str) -> RawActivity | None:
        if not external_id.isdigit():
            return None
        try:
            data = self._get_json(credentials, DETAIL_PATH.format(activity_id=int(external_id)))
        except ProviderResponseError as exc:
            if "404" in exc.message:
                return None
            raise
        return data if isinstance(data, dict) else None

    def disconnect(self, credentials: Credentials) -> None:
        # No revocation endpoint is documented; forget cached tokens for this key.
        try:
            fingerprint = hashlib.sha256(_api_key(credentials).encode()).hexdigest()
        except InvalidCredentials:
            return
        with self._lock:
            self._tokens.pop(fingerprint, None)

    # ------------------------------------------------------------------ HTTP helpers
    def _get_json(
        self, credentials: Credentials, path: str, params: dict[str, Any] | None = None
    ) -> Any:
        api_key = _api_key(credentials)
        response = self._send(
            "GET", path, params=params, headers={"Authorization": f"Bearer {self._token(api_key)}"}
        )
        if response.status_code == 401:
            # Token revoked or expired early: get a new one once, then give up.
            response = self._send(
                "GET",
                path,
                params=params,
                headers={"Authorization": f"Bearer {self._token(api_key, force=True)}"},
            )
            if response.status_code == 401:
                raise InvalidCredentials(
                    "Garmin no longer accepts this connection. Reconnect Garmin."
                )
        if response.status_code == 403:
            raise InvalidCredentials("Garmin denied access to this data for the connected key.")
        self._raise_for_status(response, f"GET {path}")
        try:
            return response.json() if response.content else None
        except ValueError:
            raise ProviderResponseError("Garmin returned invalid JSON.") from None

    def _send(
        self, method: str, path: str, *, retries: int | None = None, **kwargs: Any
    ) -> httpx.Response:
        """One request with bounded retries and exponential backoff for transient failures."""
        max_retries = self._max_retries if retries is None else retries
        attempt = 0
        while True:
            try:
                response = self._http.request(method, f"{self._base_url}{path}", **kwargs)
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                if attempt >= max_retries:
                    raise ProviderUnavailable(
                        f"Garmin did not respond ({type(exc).__name__})."
                    ) from None
                self._sleep(min(0.5 * 2**attempt, 8.0))
                attempt += 1
                continue
            if response.status_code == 429:
                retry_after = _retry_after(response)
                if attempt >= max_retries:
                    raise RateLimited("Garmin rate limit reached.", retry_after)
                self._sleep(min(retry_after or 2.0 * 2**attempt, MAX_RETRY_AFTER_SECONDS))
                attempt += 1
                continue
            if response.status_code >= 500:
                if attempt >= max_retries:
                    raise ProviderUnavailable(f"Garmin answered HTTP {response.status_code}.")
                self._sleep(min(0.5 * 2**attempt, 8.0))
                attempt += 1
                continue
            return response

    @staticmethod
    def _raise_for_status(response: httpx.Response, what: str) -> None:
        if response.status_code >= 400:
            # The response body is deliberately not included: it is untrusted and may echo input.
            raise ProviderResponseError(f"Garmin {what} failed with HTTP {response.status_code}.")


def _retry_after(response: httpx.Response) -> float | None:
    value = response.headers.get("Retry-After")
    try:
        return max(0.0, float(value)) if value is not None else None
    except ValueError:
        return None
