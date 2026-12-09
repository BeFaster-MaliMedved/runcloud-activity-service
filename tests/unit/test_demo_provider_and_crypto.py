from __future__ import annotations

from datetime import date

import pytest
from cryptography.fernet import Fernet

from app.core.crypto import CredentialCipher, CredentialDecryptionError
from app.domain.normalization import NormalizedActivity, normalize_garmin_activity
from app.providers.base import InvalidCredentials, ProviderUnavailable, RateLimited
from app.providers.demo import RUNNING_KEYS, DemoGarminProvider

TODAY = date(2026, 12, 9)
START = date(2026, 11, 9)


def fetch(scenario: str = "normal", seed: str = "abc") -> list[dict]:
    provider = DemoGarminProvider(today=TODAY)
    return list(provider.fetch_activities({"scenario": scenario, "seed": seed}, START, TODAY))


def test_demo_data_is_deterministic_per_seed() -> None:
    assert fetch(seed="a") == fetch(seed="a")
    assert fetch(seed="a") != fetch(seed="b")


def test_demo_data_contains_runs_other_sports_and_edge_cases() -> None:
    activities = fetch()
    types = {a["activityType"]["typeKey"] for a in activities}
    normalized = [normalize_garmin_activity(a, RUNNING_KEYS, today=TODAY) for a in activities]
    ids = [a["activityId"] for a in activities]

    assert "running" in types
    assert types - RUNNING_KEYS  # non-running activities to filter out
    assert len(ids) != len(set(ids))  # duplicate within one response
    assert sum(isinstance(n, NormalizedActivity) for n in normalized) >= 10
    assert any(
        a.get("averageHR") is None
        for a in activities
        if a["activityType"]["typeKey"] in RUNNING_KEYS
    )


def test_demo_never_returns_future_activities() -> None:
    provider = DemoGarminProvider(today=TODAY)
    activities = list(
        provider.fetch_activities({"scenario": "normal", "seed": "x"}, START, date(2027, 1, 31))
    )

    assert max(a["startTimeLocal"][:10] for a in activities) <= TODAY.isoformat()


def test_empty_scenario_returns_nothing() -> None:
    assert fetch("empty") == []


@pytest.mark.parametrize(
    ("scenario", "error"),
    [
        ("expired_credentials", InvalidCredentials),
        ("rate_limited", RateLimited),
        ("unavailable", ProviderUnavailable),
    ],
)
def test_failure_scenarios_raise_the_matching_provider_error(scenario: str, error: type) -> None:
    with pytest.raises(error):
        fetch(scenario)


def test_invalid_scenario_rejects_the_connection() -> None:
    with pytest.raises(InvalidCredentials):
        DemoGarminProvider().validate_connection({"scenario": "invalid"})


def test_credentials_round_trip_and_are_not_plaintext() -> None:
    cipher = CredentialCipher([Fernet.generate_key().decode()])

    token = cipher.encrypt({"api_key": "super-secret-key"})

    assert b"super-secret-key" not in token
    assert cipher.decrypt(token) == {"api_key": "super-secret-key"}


def test_key_rotation_old_key_still_decrypts_new_key_encrypts() -> None:
    old, new = Fernet.generate_key().decode(), Fernet.generate_key().decode()
    token = CredentialCipher([old]).encrypt({"api_key": "k"})
    rotated_cipher = CredentialCipher([new, old])

    assert rotated_cipher.decrypt(token) == {"api_key": "k"}
    assert CredentialCipher([new]).decrypt(rotated_cipher.rotate(token)) == {"api_key": "k"}


def test_wrong_key_raises_a_clear_error() -> None:
    token = CredentialCipher([Fernet.generate_key().decode()]).encrypt({"api_key": "k"})

    with pytest.raises(CredentialDecryptionError):
        CredentialCipher([Fernet.generate_key().decode()]).decrypt(token)
