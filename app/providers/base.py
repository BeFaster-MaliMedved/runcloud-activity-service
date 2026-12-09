"""Activity provider interface shared by the official Garmin adapter and the demo (mock) adapter.

Both adapters return raw activities in the shape of Garmin's `SummarizedActivityDTO`
(Personal API, `GET /activitylist-service/activities/search/activities`), so one normalization
and synchronization pipeline handles real and demo data alike.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date
from typing import Any, Protocol

Credentials = dict[str, Any]
RawActivity = dict[str, Any]


@dataclass(frozen=True)
class ConnectionInfo:
    external_account_id: str | None = None


class ProviderError(Exception):
    """Base class. `code` is a stable machine-readable reason; messages never contain secrets."""

    code = "provider_error"
    retryable = False

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


class InvalidCredentials(ProviderError):
    """Rejected, expired or revoked credentials. Permanent: the user must reconnect."""

    code = "invalid_credentials"


class RateLimited(ProviderError):
    code = "rate_limited"
    retryable = True

    def __init__(self, message: str, retry_after_seconds: float | None = None) -> None:
        super().__init__(message)
        self.retry_after_seconds = retry_after_seconds


class ProviderUnavailable(ProviderError):
    """Timeouts, connection errors and 5xx responses. Transient."""

    code = "provider_unavailable"
    retryable = True


class ProviderResponseError(ProviderError):
    """Unexpected or malformed response (e.g. 400). Not retried."""

    code = "provider_response_error"


class ActivityProvider(Protocol):
    #: Connection provider name stored in garmin_connections.provider.
    name: str
    #: RunningActivity.source for activities from this provider.
    source: str

    def validate_connection(self, credentials: Credentials) -> ConnectionInfo:
        """Check that the credentials work. Raises InvalidCredentials if not."""
        ...

    def running_type_keys(self, credentials: Credentials) -> frozenset[str]:
        """Activity type keys that count as running (parent `running` and its subtypes)."""
        ...

    def fetch_activities(
        self, credentials: Credentials, start: date, end: date
    ) -> Iterator[RawActivity]:
        """Running activities whose local start date is within [start, end], all pages."""
        ...

    def get_activity(self, credentials: Credentials, external_id: str) -> RawActivity | None:
        """Details of one activity, when supported."""
        ...

    def disconnect(self, credentials: Credentials) -> None:
        """Release provider-side resources, when supported."""
        ...
