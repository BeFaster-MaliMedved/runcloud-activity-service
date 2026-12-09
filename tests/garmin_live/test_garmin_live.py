"""OPT-IN test against the REAL Garmin Connect Personal API. Read-only.

Skipped unless both are set in the environment (never in CI, never committed):

    RUNCLOUD_GARMIN_LIVE_TESTS=1
    GARMIN_PERSONAL_API_KEY=<your own Personal API key from Garmin Connect>

Run: RUNCLOUD_GARMIN_LIVE_TESTS=1 GARMIN_PERSONAL_API_KEY=... uv run pytest -m garmin_live -s

It exchanges the key for an access token, reads the activity types and searches the last 30 days
of running activities, then normalizes them. Nothing is written to Garmin or stored anywhere.
Output contains counts only: no activity data, key or token is printed.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from app.domain.normalization import NormalizedActivity, normalize_garmin_activity
from app.providers.garmin_personal import GarminPersonalApiProvider

pytestmark = [
    pytest.mark.garmin_live,
    pytest.mark.skipif(
        os.environ.get("RUNCLOUD_GARMIN_LIVE_TESTS") != "1"
        or not os.environ.get("GARMIN_PERSONAL_API_KEY"),
        reason="opt-in: set RUNCLOUD_GARMIN_LIVE_TESTS=1 and GARMIN_PERSONAL_API_KEY",
    ),
]


def test_real_personal_api_key_lists_and_normalizes_recent_runs() -> None:
    credentials = {"api_key": os.environ["GARMIN_PERSONAL_API_KEY"]}
    base_url = os.environ.get("GARMIN_API_BASE_URL", "https://personal.connectapi.garmin.com")
    with httpx.Client(timeout=30) as client:
        provider = GarminPersonalApiProvider(base_url=base_url, http_client=client, max_retries=1)

        provider.validate_connection(credentials)
        running_keys = provider.running_type_keys(credentials)
        today = datetime.now(UTC).date()
        raw = list(provider.fetch_activities(credentials, today - timedelta(days=30), today))

    normalized = [normalize_garmin_activity(item, running_keys) for item in raw]
    kept = [n for n in normalized if isinstance(n, NormalizedActivity)]
    print(
        f"\nGarmin live: {len(running_keys)} running type keys, {len(raw)} activities fetched, "
        f"{len(kept)} normalized, {len(raw) - len(kept)} skipped"
    )
    assert "running" in running_keys
    assert all(n.distance_m > 0 for n in kept)
