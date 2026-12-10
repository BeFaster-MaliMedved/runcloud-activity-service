"""Activity Service against a real PostgreSQL database (set TEST_DATABASE_URL).

Covers the API, the synchronization engine as the worker runs it, deduplication, retries,
crash recovery, user isolation, the internal trigger and the outbox publisher (fake producer).
Garmin is a stub that follows the documented Personal API contract; no real Garmin calls.
"""

from __future__ import annotations

import json
import os
import uuid
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from alembic.config import Config
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import func, select, text, update

from alembic import command
from app.db.models import GarminConnection, OutboxEvent, RunningActivity, SyncJob
from app.domain.normalization import NormalizedActivity
from app.main import create_app
from app.messaging.publisher import publish_pending
from app.providers.demo import DemoGarminProvider
from app.services import activities as activity_service
from app.services import sync
from runcloud_auth.testing import TestIdentityProvider
from tests.conftest import TEST_INTERNAL_TOKEN, SettingsFactory
from tests.unit.test_garmin_personal import KEY, StubGarmin

pytestmark = pytest.mark.integration

PROJECT_ROOT = Path(__file__).resolve().parents[2]
Headers = Callable[..., dict[str, str]]
TABLES = "outbox_events, sync_jobs, running_activities, garmin_connections"


@pytest.fixture(scope="module")
def database_url() -> str:
    url = os.environ.get("TEST_DATABASE_URL")
    if not url:
        pytest.skip("TEST_DATABASE_URL is not set")
    config = Config(str(PROJECT_ROOT / "alembic.ini"))
    config.set_main_option("sqlalchemy.url", url.replace("%", "%%"))
    command.upgrade(config, "head")
    return url


@pytest.fixture
def garmin() -> StubGarmin:
    stub = StubGarmin()
    today = datetime.now(UTC).date()
    stub.activities = [
        _garmin_activity(1001, today - timedelta(days=3), "running", 10000, 3000),
        _garmin_activity(1002, today - timedelta(days=2), "trail_running", 8000, 3200),
        _garmin_activity(1003, today - timedelta(days=1), "cycling", 30000, 3600),
    ]
    return stub


def _garmin_activity(
    activity_id: int, day: date, type_key: str, distance: float, duration: float
) -> dict[str, Any]:
    return {
        "activityId": activity_id,
        "activityName": f"Activity {activity_id}",
        "startTimeLocal": f"{day.isoformat()} 08:00:00",
        "startTimeGMT": f"{day.isoformat()} 07:00:00",
        "activityType": {"typeKey": type_key},
        "distance": distance,
        "duration": duration,
        "elapsedDuration": duration + 60,
        "movingDuration": duration,
        "averageHR": 150.0,
    }


@pytest.fixture
def app(
    database_url: str, make_settings: SettingsFactory, idp: TestIdentityProvider, garmin: StubGarmin
) -> Iterator[FastAPI]:
    settings = make_settings(
        database_url=database_url,
        garmin_api_base_url="https://personal.connectapi.garmin.com",
        garmin_max_retries=0,
        sync_max_retries=2,
    )
    application = create_app(
        settings, auth_transport=idp.transport(), garmin_transport=httpx.MockTransport(garmin)
    )
    with application.state.session_factory() as session:
        session.execute(text(f"TRUNCATE {TABLES}"))
        session.commit()
    yield application


@pytest.fixture
def api(app: FastAPI) -> Iterator[TestClient]:
    with TestClient(app) as client:
        yield client


@pytest.fixture
def as_user(idp: TestIdentityProvider) -> Headers:
    def _headers(object_id: str | None = None) -> dict[str, str]:
        token = idp.issue_token(object_id=object_id or str(uuid.uuid4()))
        return {"Authorization": f"Bearer {token}"}

    return _headers


def run_worker(app: FastAPI, *, rounds: int = 10) -> list[str]:
    """Run queued jobs exactly as the worker does (claim + run), ignoring backoff delays."""
    statuses = []
    for _ in range(rounds):
        with app.state.session_factory() as session:
            session.execute(update(SyncJob).values(next_attempt_at=func.now()))
            session.commit()
            job_id = sync.claim_next(session, app.state.settings)
            if job_id is None:
                break
            statuses.append(
                sync.run_job(
                    session, app.state.settings, job_id, app.state.providers, app.state.cipher
                )
            )
    return statuses


def outbox(app: FastAPI, event_type: str | None = None) -> list[OutboxEvent]:
    with app.state.session_factory() as session:
        query = select(OutboxEvent).order_by(OutboxEvent.created_at)
        if event_type:
            query = query.where(OutboxEvent.event_type == event_type)
        return list(session.scalars(query))


def connect_demo(api: TestClient, headers: dict[str, str], scenario: str = "normal") -> dict:
    response = api.post(
        "/v1/connection", json={"provider": "demo", "scenario": scenario}, headers=headers
    )
    assert response.status_code == 200, response.text
    return response.json()


# ------------------------------------------------------------------------------- security
@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("GET", "/v1/activities"),
        ("POST", "/v1/activities/manual"),
        ("GET", f"/v1/activities/{uuid.uuid4()}"),
        ("PATCH", f"/v1/activities/{uuid.uuid4()}"),
        ("DELETE", f"/v1/activities/{uuid.uuid4()}"),
        ("GET", "/v1/connection"),
        ("POST", "/v1/connection"),
        ("DELETE", "/v1/connection"),
        ("POST", "/v1/sync"),
        ("GET", "/v1/sync/history"),
        ("GET", f"/v1/sync/{uuid.uuid4()}"),
    ],
)
def test_every_user_endpoint_requires_authentication(
    api: TestClient, method: str, path: str
) -> None:
    assert api.request(method, path, json={}).status_code == 401


@pytest.mark.parametrize("token", [None, "wrong-token-wrong-token-wrong-token", ""])
def test_internal_trigger_rejects_missing_or_wrong_token(
    api: TestClient, token: str | None
) -> None:
    headers = {"X-Internal-Token": token} if token is not None else {}

    assert api.post("/internal/v1/sync/scheduled", headers=headers).status_code == 401


def test_internal_trigger_rejects_user_access_tokens(api: TestClient, as_user: Headers) -> None:
    assert api.post("/internal/v1/sync/scheduled", headers=as_user()).status_code == 401


# ------------------------------------------------------------------------------- demo flow
def test_new_user_is_not_connected_and_has_no_activities(api: TestClient, as_user: Headers) -> None:
    headers = as_user()

    assert api.get("/v1/connection", headers=headers).json()["status"] == "not_connected"
    assert api.get("/v1/activities", headers=headers).json()["total"] == 0


def test_demo_connection_queues_initial_sync_and_imports_labelled_demo_data(
    api: TestClient, app: FastAPI, as_user: Headers
) -> None:
    headers = as_user()

    connection = connect_demo(api, headers)
    assert connection["status"] == "connected"
    assert connection["demo"] is True
    assert connection["active_job_id"]
    job = api.get(f"/v1/sync/{connection['active_job_id']}", headers=headers).json()
    assert (job["status"], job["sync_type"]) == ("queued", "initial")

    assert run_worker(app) == ["completed"]

    job = api.get(f"/v1/sync/{connection['active_job_id']}", headers=headers).json()
    assert job["status"] == "completed"
    assert job["imported_count"] > 5
    assert job["skipped_count"] > 0  # non-running, zero-distance and the in-response duplicate
    page = api.get("/v1/activities?page_size=100", headers=headers).json()
    assert page["total"] == job["imported_count"]
    assert {a["source"] for a in page["items"]} == {"demo"}
    assert all(not a["editable"] for a in page["items"])
    assert api.get("/v1/connection", headers=headers).json()["last_successful_sync_at"]


def test_events_use_the_shared_envelope_with_aggregate_and_correlation_ids(
    api: TestClient, app: FastAPI, as_user: Headers
) -> None:
    connect_demo(api, as_user())
    run_worker(app)

    imported = outbox(app, "activity.imported")
    completed = outbox(app, "activity.sync.completed")
    assert imported and len(completed) == 1
    envelope = imported[0].envelope
    assert envelope["envelope_version"] == 1
    assert envelope["producer"] == "activity-service"
    assert envelope["aggregate_id"] == envelope["payload"]["activity"]["activity_id"]
    assert envelope["user_id"].count(":") == 1
    assert envelope["correlation_id"] == completed[0].envelope["correlation_id"]
    assert completed[0].envelope["payload"]["imported"] == len(imported)
    assert "name" not in envelope["payload"]["activity"]  # no free text / PII in events


def test_resynchronization_creates_no_duplicates_and_no_events(
    api: TestClient, app: FastAPI, as_user: Headers
) -> None:
    headers = as_user()
    connect_demo(api, headers)
    run_worker(app)
    total = api.get("/v1/activities", headers=headers).json()["total"]
    events_before = len(outbox(app, "activity.imported")) + len(outbox(app, "activity.updated"))

    result = api.post("/v1/sync", headers=headers).json()
    assert result["created"] is True
    run_worker(app)

    job = api.get(f"/v1/sync/{result['job']['id']}", headers=headers).json()
    assert (job["imported_count"], job["updated_count"]) == (0, 0)
    assert api.get("/v1/activities", headers=headers).json()["total"] == total
    events_after = len(outbox(app, "activity.imported")) + len(outbox(app, "activity.updated"))
    assert events_after == events_before


def test_duplicate_sync_requests_return_the_active_job(
    api: TestClient, app: FastAPI, as_user: Headers
) -> None:
    headers = as_user()
    initial_job = connect_demo(api, headers)["active_job_id"]

    with ThreadPoolExecutor(max_workers=5) as pool:
        results = list(pool.map(lambda _: api.post("/v1/sync", headers=headers), range(5)))

    assert {r.status_code for r in results} == {202}
    assert {r.json()["job"]["id"] for r in results} == {initial_job}
    assert not any(r.json()["created"] for r in results)


def test_manual_sync_is_rate_limited_per_connection(
    database_url: str,
    make_settings: SettingsFactory,
    idp: TestIdentityProvider,
    as_user: Headers,
) -> None:
    app = create_app(
        make_settings(database_url=database_url, manual_sync_min_interval_seconds=60),
        auth_transport=idp.transport(),
    )
    headers = as_user()
    with TestClient(app) as api:
        connect_demo(api, headers)
        run_worker(app)
        assert api.post("/v1/sync", headers=headers).status_code == 202
        run_worker(app)

        response = api.post("/v1/sync", headers=headers)

    assert response.status_code == 429
    assert int(response.headers["Retry-After"]) > 0


def test_sync_without_connection_is_404(api: TestClient, as_user: Headers) -> None:
    assert api.post("/v1/sync", headers=as_user()).status_code == 404


# ------------------------------------------------------------------------------- failures
def test_expired_credentials_fail_permanently_and_require_reconnection(
    api: TestClient, app: FastAPI, as_user: Headers
) -> None:
    headers = as_user()
    connect_demo(api, headers, "expired_credentials")

    assert run_worker(app) == ["failed"]

    connection = api.get("/v1/connection", headers=headers).json()
    assert connection["status"] == "reauthorization_required"
    assert "expired" in connection["last_error"]
    response = api.post("/v1/sync", headers=headers)
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "reauthorization_required"
    (failed,) = outbox(app, "activity.sync.failed")
    assert failed.envelope["payload"]["error_code"] == "invalid_credentials"


def test_transient_errors_are_retried_with_backoff_then_fail(
    api: TestClient, app: FastAPI, as_user: Headers
) -> None:
    headers = as_user()
    job_id = connect_demo(api, headers, "rate_limited")["active_job_id"]

    with app.state.session_factory() as session:
        claimed = sync.claim_next(session, app.state.settings)
        status = sync.run_job(
            session, app.state.settings, claimed, app.state.providers, app.state.cipher
        )
    job = api.get(f"/v1/sync/{job_id}", headers=headers).json()
    assert status == "retry_pending"
    assert job["retry_count"] == 1
    assert datetime.fromisoformat(job["next_attempt_at"]) > datetime.now(UTC)
    assert api.get("/v1/connection", headers=headers).json()["status"] == "connected"

    assert run_worker(app) == ["retry_pending", "failed"]  # sync_max_retries=2

    job = api.get(f"/v1/sync/{job_id}", headers=headers).json()
    assert job["status"] == "failed"
    assert "gave up after 2 retries" in job["error_summary"]
    assert api.get("/v1/connection", headers=headers).json()["status"] == "error"
    assert len(outbox(app, "activity.sync.failed")) == 1


def test_interrupted_job_is_recovered_after_its_lease_expires(
    api: TestClient, app: FastAPI, as_user: Headers
) -> None:
    headers = as_user()
    job_id = connect_demo(api, headers)["active_job_id"]
    with app.state.session_factory() as session:
        sync.claim_next(session, app.state.settings)
        # Simulate a crashed worker: the job stays "running" with an expired lease.
        session.execute(
            update(SyncJob).values(locked_until=datetime.now(UTC) - timedelta(seconds=1))
        )
        session.commit()
        assert sync.recover_expired(session, app.state.settings) == 1

    job = api.get(f"/v1/sync/{job_id}", headers=headers).json()
    assert (job["status"], job["retry_count"]) == ("retry_pending", 1)
    assert run_worker(app) == ["completed"]


def test_job_for_disconnected_source_fails_cleanly(
    api: TestClient, app: FastAPI, as_user: Headers
) -> None:
    headers = as_user()
    job_id = connect_demo(api, headers)["active_job_id"]

    assert api.delete("/v1/connection", headers=headers).status_code == 204

    assert run_worker(app) == []
    job = api.get(f"/v1/sync/{job_id}", headers=headers).json()
    assert job["status"] == "failed"
    assert "disconnected" in job["error_summary"]


# ------------------------------------------------------------------------------- official adapter
def test_garmin_key_is_validated_encrypted_and_never_returned(
    api: TestClient, app: FastAPI, as_user: Headers, garmin: StubGarmin
) -> None:
    headers = as_user()

    response = api.post(
        "/v1/connection", json={"provider": "garmin_personal", "api_key": KEY}, headers=headers
    )

    assert response.status_code == 200, response.text
    assert KEY not in response.text
    assert response.json()["demo"] is False
    with app.state.session_factory() as session:
        stored = session.scalars(select(GarminConnection)).one()
    assert KEY.encode() not in stored.encrypted_credentials
    assert app.state.cipher.decrypt(stored.encrypted_credentials) == {"api_key": KEY}
    assert KEY not in api.get("/v1/connection", headers=headers).text

    assert run_worker(app) == ["completed"]
    items = api.get("/v1/activities", headers=headers).json()["items"]
    assert sorted(a["external_id"] for a in items) == ["1001", "1002"]  # cycling filtered out
    assert {a["source"] for a in items} == {"garmin"}


def test_rejected_garmin_key_is_not_stored(api: TestClient, app: FastAPI, as_user: Headers) -> None:
    response = api.post(
        "/v1/connection",
        json={"provider": "garmin_personal", "api_key": "wrong-key-123"},
        headers=as_user(),
    )

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "garmin_invalid_credentials"
    with app.state.session_factory() as session:
        assert session.scalar(select(func.count()).select_from(GarminConnection)) == 0


def test_connection_request_rejects_unknown_fields_and_providers(
    api: TestClient, as_user: Headers
) -> None:
    headers = as_user()
    extra = {"provider": "demo", "scenario": "normal", "password": "x"}

    assert api.post("/v1/connection", json=extra, headers=headers).status_code == 422
    assert (
        api.post("/v1/connection", json={"provider": "strava"}, headers=headers).status_code == 422
    )


def test_changed_garmin_activity_is_updated_with_an_event(
    api: TestClient, app: FastAPI, as_user: Headers, garmin: StubGarmin
) -> None:
    headers = as_user()
    api.post(
        "/v1/connection", json={"provider": "garmin_personal", "api_key": KEY}, headers=headers
    )
    run_worker(app)
    garmin.activities[0] = {**garmin.activities[0], "activityName": "Renamed", "distance": 10500}

    job_id = api.post("/v1/sync", headers=headers).json()["job"]["id"]
    run_worker(app)

    job = api.get(f"/v1/sync/{job_id}", headers=headers).json()
    assert (job["imported_count"], job["updated_count"]) == (0, 1)
    (updated,) = outbox(app, "activity.updated")
    assert updated.envelope["payload"]["activity"]["distance_m"] == 10500


def test_disconnect_deletes_credentials_but_keeps_activities(
    api: TestClient, app: FastAPI, as_user: Headers
) -> None:
    headers = as_user()
    api.post(
        "/v1/connection", json={"provider": "garmin_personal", "api_key": KEY}, headers=headers
    )
    run_worker(app)

    assert api.delete("/v1/connection", headers=headers).status_code == 204

    with app.state.session_factory() as session:
        assert session.scalar(select(func.count()).select_from(GarminConnection)) == 0
    assert api.get("/v1/activities", headers=headers).json()["total"] == 2
    assert api.get("/v1/connection", headers=headers).json()["status"] == "not_connected"
    assert api.delete("/v1/connection", headers=headers).status_code == 404


# ------------------------------------------------------------------------------- manual activities
def manual(api: TestClient, headers: dict[str, str], **overrides: Any) -> Any:
    body = {
        "local_date": (datetime.now(UTC).date() - timedelta(days=1)).isoformat(),
        "start_time": "18:30",
        "utc_offset_minutes": 60,
        "distance_m": 5000,
        "duration_s": 1500,
        "name": "Lunch loop",
        **overrides,
    }
    return api.post("/v1/activities/manual", json=body, headers=headers)


def test_manual_activity_lifecycle_with_events(
    api: TestClient, app: FastAPI, as_user: Headers
) -> None:
    headers = as_user()

    created = manual(api, headers)
    assert created.status_code == 201, created.text
    activity = created.json()
    assert activity["source"] == "manual"
    assert activity["editable"] is True
    assert activity["average_pace_s_per_km"] == 300.0
    assert activity["start_time"].startswith(activity["local_date"])  # 18:30+01:00 = 17:30Z

    patched = api.patch(
        f"/v1/activities/{activity['id']}", json={"duration_s": 1800}, headers=headers
    )
    assert patched.status_code == 200
    assert patched.json()["average_pace_s_per_km"] == 360.0

    assert api.delete(f"/v1/activities/{activity['id']}", headers=headers).status_code == 204
    assert api.get(f"/v1/activities/{activity['id']}", headers=headers).status_code == 404
    types = [e.event_type for e in outbox(app)]
    assert types == ["activity.imported", "activity.updated", "activity.deleted"]
    assert outbox(app)[0].envelope["payload"]["activity"]["source"] == "manual"


@pytest.mark.parametrize(
    "overrides",
    [
        {"distance_m": 0},
        {"distance_m": -1},
        {"duration_s": 0},
        {"distance_m": 10000, "duration_s": 600},  # 1:00/km
        {"average_heart_rate": 300},
        {"utc_offset_minutes": 2000},
        {"local_date": "2999-01-01"},
        {"source": "garmin"},
        {"user_key": "someone-else"},
    ],
)
def test_invalid_manual_activities_are_rejected(
    api: TestClient, as_user: Headers, overrides: dict
) -> None:
    assert manual(api, as_user(), **overrides).status_code == 422


def test_imported_activities_are_read_only(api: TestClient, app: FastAPI, as_user: Headers) -> None:
    headers = as_user()
    connect_demo(api, headers)
    run_worker(app)
    activity_id = api.get("/v1/activities", headers=headers).json()["items"][0]["id"]

    patch = api.patch(f"/v1/activities/{activity_id}", json={"name": "x"}, headers=headers)
    delete = api.delete(f"/v1/activities/{activity_id}", headers=headers)

    assert (patch.status_code, delete.status_code) == (409, 409)
    assert patch.json()["error"]["code"] == "activity_read_only"


def test_users_cannot_see_or_change_each_others_activities(
    api: TestClient, as_user: Headers
) -> None:
    alice, bob = as_user(), as_user()
    activity_id = manual(api, alice).json()["id"]

    assert api.get("/v1/activities", headers=bob).json()["total"] == 0
    assert api.get(f"/v1/activities/{activity_id}", headers=bob).status_code == 404
    assert api.patch(f"/v1/activities/{activity_id}", json={}, headers=bob).status_code == 404
    assert api.delete(f"/v1/activities/{activity_id}", headers=bob).status_code == 404
    assert api.get(f"/v1/activities/{activity_id}", headers=alice).status_code == 200


def test_users_cannot_see_each_others_sync_jobs(api: TestClient, as_user: Headers) -> None:
    alice, bob = as_user(), as_user()
    job_id = connect_demo(api, alice)["active_job_id"]

    assert api.get(f"/v1/sync/{job_id}", headers=bob).status_code == 404
    assert api.get("/v1/sync/history", headers=bob).json() == []
    assert len(api.get("/v1/sync/history", headers=alice).json()) == 1


# ------------------------------------------------------------------------------- listing
def test_list_supports_pagination_sorting_and_date_filters(
    api: TestClient, as_user: Headers
) -> None:
    headers = as_user()
    today = datetime.now(UTC).date()
    for days_ago, distance in [(1, 5000), (2, 12000), (3, 8000)]:
        manual(
            api,
            headers,
            local_date=(today - timedelta(days=days_ago)).isoformat(),
            distance_m=distance,
            duration_s=distance * 0.3,
        )

    first = api.get("/v1/activities?page=1&page_size=2", headers=headers).json()
    second = api.get("/v1/activities?page=2&page_size=2", headers=headers).json()
    by_distance = api.get("/v1/activities?sort_by=distance&order=desc", headers=headers).json()
    filtered = api.get(
        f"/v1/activities?date_from={(today - timedelta(days=2)).isoformat()}", headers=headers
    ).json()

    assert first["total"] == 3 and len(first["items"]) == 2 and len(second["items"]) == 1
    assert first["items"][0]["local_date"] == (today - timedelta(days=1)).isoformat()
    assert [a["distance_m"] for a in by_distance["items"]] == [12000, 8000, 5000]
    assert filtered["total"] == 2


@pytest.mark.parametrize(
    "query",
    [
        "page=0",
        "page_size=101",
        "sort_by=name",
        "date_from=2026-02-01&date_to=2026-01-01",
        "date_from=2020-01-01&date_to=2026-01-01",
        "source=strava",
    ],
)
def test_invalid_list_parameters_are_rejected(
    api: TestClient, as_user: Headers, query: str
) -> None:
    assert api.get(f"/v1/activities?{query}", headers=as_user()).status_code == 422


# ------------------------------------------------------------------------------- dedup at DB level
def test_concurrent_imports_of_the_same_activity_create_one_row(app: FastAPI) -> None:
    normalized = NormalizedActivity(
        external_id="777",
        name="Race",
        activity_type="running",
        start_time=datetime(2026, 12, 1, 8, tzinfo=UTC),
        local_start_time=datetime(2026, 12, 1, 9),
        local_date=date(2026, 12, 1),
        utc_offset_minutes=60,
        distance_m=21097.5,
        moving_duration_s=6000.0,
        elapsed_duration_s=6100.0,
        average_pace_s_per_km=284.4,
        average_heart_rate=165,
        max_heart_rate=182,
        elevation_gain_m=40.0,
        calories=1400.0,
    )

    def import_once(_: int) -> str:
        with app.state.session_factory() as session:
            result = activity_service.upsert_imported(session, "t:u", "garmin", normalized, "c")
            session.commit()
            return result

    with ThreadPoolExecutor(max_workers=6) as pool:
        results = list(pool.map(import_once, range(6)))

    assert results.count("imported") == 1
    assert results.count("unchanged") == 5
    with app.state.session_factory() as session:
        assert session.scalar(select(func.count()).select_from(RunningActivity)) == 1
        assert session.scalar(select(func.count()).select_from(OutboxEvent)) == 1


def test_same_external_id_from_different_sources_or_users_is_not_a_duplicate(
    app: FastAPI,
) -> None:
    base = dict(
        external_id="1",
        name=None,
        activity_type="running",
        start_time=datetime(2026, 12, 1, 8, tzinfo=UTC),
        local_start_time=datetime(2026, 12, 1, 9),
        local_date=date(2026, 12, 1),
        utc_offset_minutes=60,
        distance_m=5000.0,
        moving_duration_s=None,
        elapsed_duration_s=1500.0,
        average_pace_s_per_km=300.0,
        average_heart_rate=None,
        max_heart_rate=None,
        elevation_gain_m=None,
        calories=None,
    )
    with app.state.session_factory() as session:
        for user, source in [("a:1", "garmin"), ("a:1", "demo"), ("b:2", "garmin")]:
            assert (
                activity_service.upsert_imported(
                    session, user, source, NormalizedActivity(**base), "c"
                )
                == "imported"
            )
        session.commit()


# ------------------------------------------------------------------------------- scheduled + outbox
def test_scheduled_trigger_queues_incremental_jobs_for_healthy_connections(
    api: TestClient, app: FastAPI, as_user: Headers
) -> None:
    healthy, broken = as_user(), as_user()
    connect_demo(api, healthy)
    connect_demo(api, broken, "expired_credentials")
    run_worker(app)
    token = {"X-Internal-Token": TEST_INTERNAL_TOKEN}

    first = api.post("/internal/v1/sync/scheduled", headers=token).json()
    second = api.post("/internal/v1/sync/scheduled", headers=token).json()

    assert first == {"queued": 1, "already_active": 0, "skipped": 1}
    assert second == {"queued": 0, "already_active": 1, "skipped": 1}
    job = api.get("/v1/sync/history", headers=healthy).json()[0]
    assert job["sync_type"] == "scheduled"
    # Incremental: from the last successful sync minus the overlap, not the full initial window.
    assert date.fromisoformat(job["range_start"]) >= datetime.now(UTC).date() - timedelta(days=3)


class FakeProducer:
    def __init__(self, fail_event_ids: set[str] | None = None) -> None:
        self.sent: list[dict[str, Any]] = []
        self.fail = fail_event_ids or set()
        self._pending: list[tuple[Any, Any]] = []

    def produce(self, topic, value, key, headers, on_delivery) -> None:
        # Like librdkafka: a delivery report does not carry the message headers.
        message = _Message(None)
        event_id = dict(headers)["event_id"].decode()
        error = "broker unavailable" if event_id in self.fail else None
        if error is None:
            self.sent.append({"topic": topic, "value": value, "key": key, "headers": headers})
        self._pending.append((on_delivery, (error, message)))

    def flush(self, timeout: float) -> int:
        for callback, args in self._pending:
            callback(*args)
        self._pending.clear()
        return 0


class _Message:
    def __init__(self, headers: list[tuple[str, bytes]] | None) -> None:
        self._headers = headers

    def headers(self) -> list[tuple[str, bytes]] | None:
        return self._headers


def test_outbox_publisher_marks_acknowledged_events_and_retries_the_rest(
    api: TestClient, app: FastAPI, as_user: Headers
) -> None:
    headers = as_user()
    first = manual(api, headers).json()["id"]
    second = manual(api, headers).json()["id"]
    failing = str(outbox(app)[0].id)
    producer = FakeProducer(fail_event_ids={failing})

    published, failed = publish_pending(
        app.state.session_factory, producer, "runcloud.activities", 100
    )

    assert (published, failed) == (1, 1)
    rows = {str(e.id): e for e in outbox(app)}
    assert rows[failing].status == "pending"
    assert rows[failing].attempts == 1
    assert rows[failing].next_attempt_at > datetime.now(UTC)
    (message,) = producer.sent
    assert message["topic"] == "runcloud.activities"
    assert message["key"].decode().count(":") == 1  # keyed by user
    delivered = json.loads(message["value"])
    assert delivered["event_id"] != failing
    assert delivered["event_type"] == "activity.imported"
    assert {delivered["aggregate_id"], rows[failing].envelope["aggregate_id"]} == {first, second}

    # Nothing is due yet (backoff), then the failed event is delivered on a later attempt.
    assert publish_pending(
        app.state.session_factory, FakeProducer(), "runcloud.activities", 100
    ) == (0, 0)
    with app.state.session_factory() as session:
        session.execute(update(OutboxEvent).values(next_attempt_at=func.now()))
        session.commit()
    assert publish_pending(
        app.state.session_factory, FakeProducer(), "runcloud.activities", 100
    ) == (1, 0)
    assert {e.status for e in outbox(app)} == {"published"}


def test_worker_loop_runs_jobs_and_publishes_their_events(
    api: TestClient, app: FastAPI, as_user: Headers
) -> None:
    from app.worker import Worker

    headers = as_user()
    job_id = connect_demo(api, headers)["active_job_id"]
    producer = FakeProducer()
    worker = Worker(app.state.settings, producer=producer)
    try:
        for _ in range(50):
            worker.tick()
            for future in list(worker.running):
                future.result(timeout=10)
            if api.get(f"/v1/sync/{job_id}", headers=headers).json()["status"] == "completed":
                worker.tick()  # publish the events written by the finished job
                break
    finally:
        worker.close()

    assert api.get(f"/v1/sync/{job_id}", headers=headers).json()["status"] == "completed"
    types = {dict(m["headers"])["event_type"].decode() for m in producer.sent}
    assert types == {"activity.imported", "activity.sync.completed"}
    assert {e.status for e in outbox(app)} == {"published"}


# ------------------------------------------------------------------------------- source deletions
def connect_garmin_and_sync(api: TestClient, app: FastAPI, headers: dict[str, str]) -> None:
    response = api.post(
        "/v1/connection", json={"provider": "garmin_personal", "api_key": KEY}, headers=headers
    )
    assert response.status_code == 200, response.text
    assert run_worker(app) == ["completed"]


def test_activity_deleted_in_garmin_is_removed_with_an_event(
    api: TestClient, app: FastAPI, as_user: Headers, garmin: StubGarmin
) -> None:
    headers = as_user()
    connect_garmin_and_sync(api, app, headers)
    removed = next(
        a["id"]
        for a in api.get("/v1/activities", headers=headers).json()["items"]
        if a["external_id"] == "1001"
    )
    garmin.activities = [a for a in garmin.activities if a["activityId"] != 1001]

    job_id = api.post("/v1/sync", headers=headers).json()["job"]["id"]
    run_worker(app)

    job = api.get(f"/v1/sync/{job_id}", headers=headers).json()
    assert job["deleted_count"] == 1
    remaining = api.get("/v1/activities", headers=headers).json()["items"]
    assert [a["external_id"] for a in remaining] == ["1002"]
    (deleted,) = outbox(app, "activity.deleted")
    assert deleted.envelope["aggregate_id"] == removed
    assert deleted.envelope["payload"]["reason"] == "removed_at_source"
    completed = outbox(app, "activity.sync.completed")[-1]
    assert completed.envelope["payload"]["deleted"] == 1


def test_empty_answer_from_the_source_deletes_nothing(
    api: TestClient, app: FastAPI, as_user: Headers, garmin: StubGarmin
) -> None:
    headers = as_user()
    connect_garmin_and_sync(api, app, headers)
    garmin.activities = []

    job_id = api.post("/v1/sync", headers=headers).json()["job"]["id"]
    run_worker(app)

    assert api.get(f"/v1/sync/{job_id}", headers=headers).json()["deleted_count"] == 0
    assert api.get("/v1/activities", headers=headers).json()["total"] == 2


def test_manual_and_other_source_activities_are_never_reconciled(
    api: TestClient, app: FastAPI, as_user: Headers, garmin: StubGarmin
) -> None:
    headers = as_user()
    manual(api, headers)
    connect_garmin_and_sync(api, app, headers)
    garmin.activities = garmin.activities[1:]  # 1001 gone in Garmin, 1002 and cycling stay

    api.post("/v1/sync", headers=headers)
    run_worker(app)

    sources = sorted(
        a["source"] for a in api.get("/v1/activities", headers=headers).json()["items"]
    )
    assert sources == ["garmin", "manual"]


# ------------------------------------------------------------------------------- job ownership
class HookedDemo(DemoGarminProvider):
    """Demo provider that runs `hook` once, while the worker is in the middle of fetching."""

    def __init__(self, hook: Callable[[], None]) -> None:
        super().__init__()
        self.hook = hook

    def fetch_activities(self, credentials, start, end):
        iterator = super().fetch_activities(credentials, start, end)
        first = next(iterator, None)
        self.hook()
        if first is not None:
            yield first
        yield from iterator


def take_over(app: FastAPI) -> None:
    """Another worker: the lease expires, the job is recovered and claimed again."""
    with app.state.session_factory() as other:
        other.execute(update(SyncJob).values(locked_until=datetime.now(UTC) - timedelta(seconds=1)))
        other.commit()
        sync.recover_expired(other, app.state.settings)
        other.execute(update(SyncJob).values(next_attempt_at=func.now()))
        other.commit()
        assert sync.claim_next(other, app.state.settings) is not None


def test_slow_worker_whose_job_was_taken_over_writes_nothing(
    api: TestClient, app: FastAPI, as_user: Headers
) -> None:
    headers = as_user()
    job_id = connect_demo(api, headers)["active_job_id"]
    app.state.providers = {**app.state.providers, "demo": HookedDemo(lambda: take_over(app))}

    with app.state.session_factory() as session:
        claimed = sync.claim_next(session, app.state.settings)
        status = sync.run_job(
            session, app.state.settings, claimed, app.state.providers, app.state.cipher
        )

    assert status == "lost"
    assert api.get("/v1/activities", headers=headers).json()["total"] == 0
    job = api.get(f"/v1/sync/{job_id}", headers=headers).json()
    assert (job["status"], job["retry_count"]) == ("running", 1)  # now owned by the other worker

    # The new owner finishes the job normally.
    app.state.providers = {**app.state.providers, "demo": DemoGarminProvider()}
    with app.state.session_factory() as session:
        assert (
            sync.run_job(
                session, app.state.settings, claimed, app.state.providers, app.state.cipher
            )
            == "completed"
        )
    assert api.get("/v1/activities", headers=headers).json()["total"] > 0


def test_disconnect_during_a_running_sync_stops_it(
    api: TestClient, app: FastAPI, as_user: Headers
) -> None:
    headers = as_user()
    job_id = connect_demo(api, headers)["active_job_id"]

    def disconnect() -> None:
        assert api.delete("/v1/connection", headers=headers).status_code == 204

    app.state.providers = {**app.state.providers, "demo": HookedDemo(disconnect)}

    assert run_worker(app) == ["lost"]
    assert api.get("/v1/activities", headers=headers).json()["total"] == 0
    job = api.get(f"/v1/sync/{job_id}", headers=headers).json()
    assert job["status"] == "failed"
    assert "disconnected" in job["error_summary"]
    assert outbox(app, "activity.sync.completed") == []


def test_lease_is_renewed_while_a_slow_fetch_runs(
    api: TestClient, app: FastAPI, as_user: Headers, monkeypatch: pytest.MonkeyPatch
) -> None:
    headers = as_user()
    connect_demo(api, headers)
    ticks = iter(range(0, 10_000_000, 1000))  # every clock reading is 1000 s later
    monkeypatch.setattr(sync.time, "monotonic", lambda: next(ticks))
    leases: list[datetime] = []

    def record_lease() -> None:
        with app.state.session_factory() as other:
            leases.append(other.scalars(select(SyncJob.locked_until)).one())

    class SlowDemo(DemoGarminProvider):
        def fetch_activities(self, credentials, start, end):
            for item in list(super().fetch_activities(credentials, start, end))[:3]:
                record_lease()
                yield item

    app.state.providers = {**app.state.providers, "demo": SlowDemo()}

    assert run_worker(app) == ["completed"]
    assert len(leases) == 3
    assert leases[0] < leases[1] < leases[2]


# ------------------------------------------------------------------------------- outbox ordering
def test_a_retried_event_is_not_overtaken_by_later_events_of_the_same_user(
    api: TestClient, app: FastAPI, as_user: Headers
) -> None:
    alice, bob = as_user(), as_user()
    first = manual(api, alice).json()["id"]
    first_event = str(outbox(app)[0].id)
    factory = app.state.session_factory
    assert publish_pending(factory, FakeProducer({first_event}), "t", 100) == (0, 1)

    second = manual(api, alice).json()["id"]
    bob_activity = manual(api, bob).json()["id"]
    producer = FakeProducer()
    assert publish_pending(factory, producer, "t", 100) == (1, 0)
    assert [json.loads(m["value"])["aggregate_id"] for m in producer.sent] == [bob_activity]

    with factory() as session:
        session.execute(update(OutboxEvent).values(next_attempt_at=func.now()))
        session.commit()
    producer = FakeProducer()
    assert publish_pending(factory, producer, "t", 100) == (2, 0)
    assert [json.loads(m["value"])["aggregate_id"] for m in producer.sent] == [first, second]


def test_only_one_publisher_runs_at_a_time(api: TestClient, app: FastAPI, as_user: Headers) -> None:
    from app.messaging.publisher import OUTBOX_LOCK_KEY

    manual(api, as_user())
    with app.state.session_factory() as holder:
        holder.execute(text("SELECT pg_advisory_xact_lock(:k)"), {"k": OUTBOX_LOCK_KEY})
        assert publish_pending(app.state.session_factory, FakeProducer(), "t", 100) == (0, 0)
        holder.rollback()
    assert publish_pending(app.state.session_factory, FakeProducer(), "t", 100) == (1, 0)
