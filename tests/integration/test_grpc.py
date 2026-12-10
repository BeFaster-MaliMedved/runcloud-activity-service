"""gRPC ActivityService against a real PostgreSQL database and a real gRPC server/channel.

Covers retrieval, date-range filtering, pagination and response limits, summaries, user-key
listing, invalid requests, caller authentication, delegated vs granted authorization, user
isolation and database outages.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import grpc
import httpx
import pytest
from alembic.config import Config
from sqlalchemy import text

from alembic import command
from app.core.security import create_token_validator
from app.db.models import RunningActivity
from app.db.session import create_db_engine, create_session_factory
from app.rpc.server import create_server
from runcloud_auth.testing import TEST_TENANT_ID, TestIdentityProvider
from runcloud_proto import activity_service_pb2 as pb
from runcloud_proto import activity_service_pb2_grpc as pb_grpc
from tests.conftest import SettingsFactory

pytestmark = pytest.mark.integration

PROJECT_ROOT = Path(__file__).resolve().parents[2]
PROGRESS_TOKEN = "progress-grpc-token-0123456789abcdef0123"
COACH_TOKEN = "coach-grpc-token-0123456789abcdef012345"
ALICE = f"{TEST_TENANT_ID}:aaaaaaaa-0000-0000-0000-000000000001"
BOB = f"{TEST_TENANT_ID}:bbbbbbbb-0000-0000-0000-000000000002"


@pytest.fixture(scope="module")
def database_url() -> str:
    url = os.environ.get("TEST_DATABASE_URL")
    if not url:
        pytest.skip("TEST_DATABASE_URL is not set")
    config = Config(str(PROJECT_ROOT / "alembic.ini"))
    config.set_main_option("sqlalchemy.url", url.replace("%", "%%"))
    command.upgrade(config, "head")
    return url


def _settings(make_settings: SettingsFactory, database_url: str):
    return make_settings(
        database_url=database_url,
        grpc_client_tokens=f"progress-service={PROGRESS_TOKEN},coach-service={COACH_TOKEN}",
        grpc_client_grants="progress-service=read_any_user",
    )


@pytest.fixture
def server(
    database_url: str, make_settings: SettingsFactory, idp: TestIdentityProvider
) -> Iterator[tuple[str, TestIdentityProvider]]:
    settings = _settings(make_settings, database_url)
    engine = create_db_engine(settings)
    with engine.begin() as connection:
        connection.execute(text("TRUNCATE outbox_events, sync_jobs, running_activities CASCADE"))
    session_factory = create_session_factory(engine)
    with session_factory() as session:
        start = date(2026, 1, 1)
        for i in range(12):  # Alice: one run every 3 days from 2026-01-01
            day = start + timedelta(days=3 * i)
            session.add(_activity(ALICE, day, 5000 + 100 * i, moving=1500 + 10 * i))
        session.add(_activity(ALICE, date(2025, 6, 1), 0.0, moving=None))  # zero distance
        session.add(_activity(BOB, date(2026, 1, 2), 10000, moving=3000))
        session.commit()
    http = httpx.Client(transport=idp.transport())
    grpc_server, port = create_server(
        settings, session_factory, create_token_validator(settings, http), port=0
    )
    grpc_server.start()
    try:
        yield f"127.0.0.1:{port}", idp
    finally:
        grpc_server.stop(grace=None)
        http.close()
        engine.dispose()


def _activity(user: str, day: date, distance: float, moving: float | None) -> RunningActivity:
    start = datetime(day.year, day.month, day.day, 7, 0, tzinfo=UTC)
    return RunningActivity(
        id=uuid.uuid4(),
        user_key=user,
        source="manual",
        activity_type="running",
        start_time=start,
        local_start_time=start.replace(tzinfo=None) + timedelta(hours=1),
        local_date=day,
        utc_offset_minutes=60,
        distance_m=distance,
        moving_duration_s=moving,
        elapsed_duration_s=(moving or 600) + 60,
        average_pace_s_per_km=(moving / distance * 1000) if moving and distance else None,
    )


def _d(value: date) -> pb.LocalDate:
    return pb.LocalDate(year=value.year, month=value.month, day=value.day)


def _stub(target: str) -> pb_grpc.ActivityServiceStub:
    return pb_grpc.ActivityServiceStub(grpc.insecure_channel(target))


def _service(
    purpose: str = "backfill", token: str = PROGRESS_TOKEN, name: str = "progress-service"
):
    return (
        ("x-service-name", name),
        ("x-service-token", token),
        ("x-purpose", purpose),
        ("x-request-id", "test-req-1"),
    )


def _code(call) -> grpc.StatusCode:
    with pytest.raises(grpc.RpcError) as error:
        call()
    return error.value.code()


def test_list_filters_by_range_and_paginates(server) -> None:
    target, _ = server
    stub = _stub(target)
    request = pb.ListActivitiesRequest(
        user_key=ALICE, from_date=_d(date(2026, 1, 1)), to_date=_d(date(2026, 1, 31)), page_size=4
    )
    seen: list[pb.Activity] = []
    pages = 0
    while True:
        response = stub.ListActivities(request, metadata=_service(), timeout=5)
        pages += 1
        seen.extend(response.activities)
        if not response.next_page_token:
            break
        request.page_token = response.next_page_token
    assert pages == 3
    days = [date(a.local_date.year, a.local_date.month, a.local_date.day) for a in seen]
    assert days == sorted(days) and days[0] == date(2026, 1, 1) and days[-1] == date(2026, 1, 31)
    assert len(seen) == 11 and len({a.activity_id for a in seen}) == 11
    first = seen[0]
    assert first.distance_m == 5000 and first.moving_duration_s == 1500
    assert first.source == pb.ACTIVITY_SOURCE_MANUAL and first.HasField("average_pace_s_per_km")
    assert not first.HasField("average_heart_rate")  # missing stays missing, not 0


def test_get_and_summary(server) -> None:
    target, _ = server
    stub = _stub(target)
    listed = stub.ListActivities(
        pb.ListActivitiesRequest(
            user_key=ALICE, from_date=_d(date(2025, 1, 1)), to_date=_d(date(2026, 12, 31))
        ),
        metadata=_service(),
    )
    assert len(listed.activities) == 13
    one = stub.GetActivity(
        pb.GetActivityRequest(user_key=ALICE, activity_id=listed.activities[0].activity_id),
        metadata=_service(),
    )
    assert one.activity_id == listed.activities[0].activity_id
    summary = stub.GetActivitySummary(
        pb.GetActivitySummaryRequest(
            user_key=ALICE, from_date=_d(date(2025, 1, 1)), to_date=_d(date(2026, 12, 31))
        ),
        metadata=_service("verification"),
    )
    assert summary.activity_count == 13
    assert summary.total_distance_m == sum(5000 + 100 * i for i in range(12))
    assert summary.activities_with_moving_duration == 12
    assert (summary.first_date.year, summary.first_date.month) == (2025, 6)
    empty = stub.GetActivitySummary(
        pb.GetActivitySummaryRequest(
            user_key=ALICE, from_date=_d(date(2020, 1, 1)), to_date=_d(date(2020, 12, 31))
        ),
        metadata=_service("verification"),
    )
    assert empty.activity_count == 0 and not empty.HasField("first_date")


def test_list_user_keys_needs_the_grant(server) -> None:
    target, _ = server
    stub = _stub(target)
    first = stub.ListUserKeys(pb.ListUserKeysRequest(page_size=1), metadata=_service())
    second = stub.ListUserKeys(
        pb.ListUserKeysRequest(page_size=1, page_token=first.next_page_token), metadata=_service()
    )
    assert list(first.user_keys) + list(second.user_keys) == sorted([ALICE, BOB])
    assert second.next_page_token == ""
    coach = _service(token=COACH_TOKEN, name="coach-service")
    assert _code(lambda: stub.ListUserKeys(pb.ListUserKeysRequest(), metadata=coach)) == (
        grpc.StatusCode.PERMISSION_DENIED
    )


def test_invalid_requests(server) -> None:
    target, _ = server
    stub = _stub(target)
    md = _service()
    cases = [
        pb.ListActivitiesRequest(user_key=ALICE),  # no range
        pb.ListActivitiesRequest(
            user_key=ALICE, from_date=_d(date(2026, 2, 1)), to_date=_d(date(2026, 1, 1))
        ),
        pb.ListActivitiesRequest(
            user_key=ALICE, from_date=_d(date(2020, 1, 1)), to_date=_d(date(2026, 1, 1))
        ),  # > 3 years
        pb.ListActivitiesRequest(
            user_key=ALICE,
            from_date=_d(date(2026, 1, 1)),
            to_date=_d(date(2026, 1, 2)),
            page_size=501,
        ),
        pb.ListActivitiesRequest(
            user_key=ALICE,
            from_date=_d(date(2026, 1, 1)),
            to_date=_d(date(2026, 1, 2)),
            page_token="garbage",
        ),
        pb.ListActivitiesRequest(
            user_key=ALICE,
            from_date=pb.LocalDate(year=2026, month=2, day=30),
            to_date=_d(date(2026, 3, 1)),
        ),
        pb.ListActivitiesRequest(
            user_key="", from_date=_d(date(2026, 1, 1)), to_date=_d(date(2026, 1, 2))
        ),
    ]
    for request in cases:
        assert _code(lambda r=request: stub.ListActivities(r, metadata=md)) == (
            grpc.StatusCode.INVALID_ARGUMENT
        )
    bad_id = pb.GetActivityRequest(user_key=ALICE, activity_id="nope")
    assert _code(lambda: stub.GetActivity(bad_id, metadata=md)) == grpc.StatusCode.INVALID_ARGUMENT


def test_callers_must_authenticate(server) -> None:
    target, _ = server
    stub = _stub(target)
    request = pb.ListActivitiesRequest(
        user_key=ALICE, from_date=_d(date(2026, 1, 1)), to_date=_d(date(2026, 1, 2))
    )
    for metadata in (
        (),
        _service(token="wrong-token-0123456789abcdef0123456789"),
        _service(name="unknown-service"),
        (("x-service-name", "progress-service"),),
    ):
        assert _code(lambda m=metadata: stub.ListActivities(request, metadata=m)) == (
            grpc.StatusCode.UNAUTHENTICATED
        )


def test_user_id_alone_is_not_authorization(server) -> None:
    """Without a grant, a caller must present the user's own access token."""
    target, idp = server
    stub = _stub(target)
    coach = (("x-service-name", "coach-service"), ("x-service-token", COACH_TOKEN))
    alice_oid = ALICE.split(":")[1]
    request = pb.ListActivitiesRequest(
        user_key=ALICE, from_date=_d(date(2026, 1, 1)), to_date=_d(date(2026, 1, 31))
    )
    # A user_key without the user's token: denied.
    assert _code(lambda: stub.ListActivities(request, metadata=coach)) == (
        grpc.StatusCode.PERMISSION_DENIED
    )
    # The user's own token: allowed (delegated).
    alice = idp.issue_token(object_id=alice_oid)
    ok = stub.ListActivities(request, metadata=(*coach, ("authorization", f"Bearer {alice}")))
    assert len(ok.activities) == 11
    # Bob's token for Alice's data: denied; a forged token: unauthenticated.
    bob = idp.issue_token(object_id=BOB.split(":")[1])
    assert (
        _code(
            lambda: stub.ListActivities(
                request, metadata=(*coach, ("authorization", f"Bearer {bob}"))
            )
        )
        == grpc.StatusCode.PERMISSION_DENIED
    )
    forged = (*coach, ("authorization", "Bearer not.a.jwt"))
    assert _code(lambda: stub.ListActivities(request, metadata=forged)) == (
        grpc.StatusCode.UNAUTHENTICATED
    )
    # Even the granted caller must state a purpose.
    no_purpose = (("x-service-name", "progress-service"), ("x-service-token", PROGRESS_TOKEN))
    assert _code(lambda: stub.ListActivities(request, metadata=no_purpose)) == (
        grpc.StatusCode.PERMISSION_DENIED
    )


def test_other_users_activities_are_not_found(server) -> None:
    target, _ = server
    stub = _stub(target)
    bobs = stub.ListActivities(
        pb.ListActivitiesRequest(
            user_key=BOB, from_date=_d(date(2026, 1, 1)), to_date=_d(date(2026, 1, 31))
        ),
        metadata=_service(),
    )
    request = pb.GetActivityRequest(user_key=ALICE, activity_id=bobs.activities[0].activity_id)
    assert _code(lambda: stub.GetActivity(request, metadata=_service())) == (
        grpc.StatusCode.NOT_FOUND
    )


def test_database_outage_is_unavailable(make_settings: SettingsFactory, idp) -> None:
    settings = _settings(make_settings, "postgresql+psycopg://x:y@127.0.0.1:1/none")
    engine = create_db_engine(settings)
    http = httpx.Client(transport=idp.transport())
    grpc_server, port = create_server(
        settings, create_session_factory(engine), create_token_validator(settings, http), port=0
    )
    grpc_server.start()
    try:
        stub = _stub(f"127.0.0.1:{port}")
        request = pb.GetActivitySummaryRequest(
            user_key=ALICE, from_date=_d(date(2026, 1, 1)), to_date=_d(date(2026, 1, 2))
        )
        assert _code(lambda: stub.GetActivitySummary(request, metadata=_service(), timeout=10)) == (
            grpc.StatusCode.UNAVAILABLE
        )
    finally:
        grpc_server.stop(grace=None)
        http.close()
        engine.dispose()
