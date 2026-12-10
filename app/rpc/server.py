"""gRPC API of the Activity Service (runcloud.activity.v1.ActivityService), Milestone 6.

Served by the API process next to REST (started and stopped with the application); internal
only, never routed through Kong. Contract: runcloud-infrastructure/contracts/proto, generated
code in runcloud_proto/ (scripts/sync-proto.sh, do not edit).

Every call is authenticated and authorized here:
1. Service identity: metadata x-service-name + x-service-token must match a configured caller
   (GRPC_CLIENT_TOKENS, constant-time comparison) -> otherwise UNAUTHENTICATED.
2. Access to a user's data, one of:
   - delegated: "authorization: Bearer <user access token>", validated like every REST request;
     its user_key must equal the requested user_key (otherwise PERMISSION_DENIED);
   - service grant: the caller has the read_any_user grant (GRPC_CLIENT_GRANTS) and states an
     x-purpose (backfill, reconciliation, verification); the access is logged.
   A user_key alone is never sufficient. ListUserKeys needs the grant.
Requests are validated (INVALID_ARGUMENT), responses bounded (page sizes, 3-year ranges), and
database outages answer UNAVAILABLE so clients can retry.
"""

from __future__ import annotations

import base64
import hmac
import logging
import uuid
from collections.abc import Callable
from concurrent import futures
from datetime import UTC, date, datetime
from typing import Any, TypeVar

import grpc
from google.protobuf.timestamp_pb2 import Timestamp
from sqlalchemy import and_, func, or_, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session, sessionmaker

from app.core.config import Settings
from app.db.models import RunningActivity
from runcloud_auth import TokenValidator
from runcloud_auth.errors import AuthError, IdentityProviderUnavailable
from runcloud_proto import activity_service_pb2 as pb
from runcloud_proto import activity_service_pb2_grpc as pb_grpc

logger = logging.getLogger(__name__)

READ_ANY_USER = "read_any_user"
PURPOSES = frozenset({"backfill", "reconciliation", "verification"})
MAX_RANGE_DAYS = 3 * 366
MAX_PAGE_SIZE = 500
DEFAULT_PAGE_SIZE = 100
MAX_USER_PAGE_SIZE = 1000
DEFAULT_USER_PAGE_SIZE = 500
SOURCES = {
    "garmin": pb.ACTIVITY_SOURCE_GARMIN,
    "manual": pb.ACTIVITY_SOURCE_MANUAL,
    "demo": pb.ACTIVITY_SOURCE_DEMO,
}
T = TypeVar("T")


class Abort(Exception):
    def __init__(self, code: grpc.StatusCode, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


# ----------------------------------------------------------------------------- conversions
def _date(value: pb.LocalDate, field: str) -> date:
    try:
        return date(value.year, value.month, value.day)
    except ValueError:
        raise Abort(grpc.StatusCode.INVALID_ARGUMENT, f"{field} is not a valid date.") from None


def _local_date(value: date) -> pb.LocalDate:
    return pb.LocalDate(year=value.year, month=value.month, day=value.day)


def _timestamp(value: datetime) -> Timestamp:
    stamp = Timestamp()
    stamp.FromDatetime(value.astimezone(UTC))
    return stamp


def to_message(row: RunningActivity) -> pb.Activity:
    message = pb.Activity(
        activity_id=str(row.id),
        source=SOURCES.get(row.source, pb.ACTIVITY_SOURCE_UNSPECIFIED),
        activity_type=row.activity_type,
        start_time=_timestamp(row.start_time),
        local_date=_local_date(row.local_date),
        utc_offset_minutes=row.utc_offset_minutes,
        distance_m=row.distance_m,
        elapsed_duration_s=row.elapsed_duration_s,
        updated_at=_timestamp(row.updated_at),
    )
    optional = {
        "external_id": row.external_id,
        "moving_duration_s": row.moving_duration_s,
        "average_pace_s_per_km": row.average_pace_s_per_km,
        "average_heart_rate": row.average_heart_rate,
        "max_heart_rate": row.max_heart_rate,
        "elevation_gain_m": row.elevation_gain_m,
        "calories": row.calories,
    }
    for name, value in optional.items():
        if value is not None:
            setattr(message, name, value)
    return message


def _range(request: Any) -> tuple[date, date]:
    if not request.HasField("from_date") or not request.HasField("to_date"):
        raise Abort(grpc.StatusCode.INVALID_ARGUMENT, "from_date and to_date are required.")
    start, end = _date(request.from_date, "from_date"), _date(request.to_date, "to_date")
    if end < start:
        raise Abort(grpc.StatusCode.INVALID_ARGUMENT, "to_date must be on or after from_date.")
    if (end - start).days > MAX_RANGE_DAYS:
        raise Abort(
            grpc.StatusCode.INVALID_ARGUMENT, f"The range can span at most {MAX_RANGE_DAYS} days."
        )
    return start, end


def _page_size(value: int, default: int, maximum: int) -> int:
    if value == 0:
        return default
    if not 1 <= value <= maximum:
        raise Abort(grpc.StatusCode.INVALID_ARGUMENT, f"page_size must be 1..{maximum}.")
    return value


def _encode_token(*parts: str) -> str:
    return base64.urlsafe_b64encode("|".join(parts).encode()).decode()


def _decode_token(token: str, count: int) -> list[str]:
    try:
        parts = base64.urlsafe_b64decode(token.encode()).decode().split("|")
    except (ValueError, UnicodeDecodeError):
        parts = []
    if len(parts) != count:
        raise Abort(grpc.StatusCode.INVALID_ARGUMENT, "page_token is invalid.")
    return parts


# ----------------------------------------------------------------------------- servicer
class ActivityServicer(pb_grpc.ActivityServiceServicer):
    def __init__(
        self,
        settings: Settings,
        session_factory: sessionmaker[Session],
        token_validator: TokenValidator,
    ) -> None:
        self.clients = {
            name.strip(): secret.strip().encode() for name, secret in settings.grpc_clients.items()
        }
        self.grants = settings.grpc_grants
        self.session_factory = session_factory
        self.token_validator = token_validator

    # --------------------------------------------------------------------------- auth
    def _caller(self, metadata: dict[str, str]) -> str:
        name = metadata.get("x-service-name", "")
        token = metadata.get("x-service-token", "").encode()
        expected = self.clients.get(name)
        # Compare even for unknown callers so timing does not reveal configured names.
        if not hmac.compare_digest(token, expected or b"\0" * 32) or expected is None:
            raise Abort(grpc.StatusCode.UNAUTHENTICATED, "Unknown service or invalid credentials.")
        return name

    def _authorize(self, metadata: dict[str, str], user_key: str | None) -> str:
        """Returns the caller name; raises Abort unless this call may read user_key's data."""
        caller = self._caller(metadata)
        bearer = metadata.get("authorization", "")
        if bearer:
            if not bearer.lower().startswith("bearer "):
                raise Abort(grpc.StatusCode.UNAUTHENTICATED, "Malformed authorization metadata.")
            try:
                principal = self.token_validator.validate(bearer[7:].strip())
            except IdentityProviderUnavailable:
                raise Abort(
                    grpc.StatusCode.UNAVAILABLE, "Token signing keys are unavailable."
                ) from None
            except AuthError:
                raise Abort(grpc.StatusCode.UNAUTHENTICATED, "Invalid user token.") from None
            if user_key is None or principal.user_key != user_key:
                raise Abort(
                    grpc.StatusCode.PERMISSION_DENIED,
                    "The user token does not belong to the requested user.",
                )
            return caller
        if READ_ANY_USER not in self.grants.get(caller, frozenset()):
            raise Abort(
                grpc.StatusCode.PERMISSION_DENIED,
                "This caller needs the user's access token for this request.",
            )
        purpose = metadata.get("x-purpose", "")
        if purpose not in PURPOSES:
            raise Abort(
                grpc.StatusCode.PERMISSION_DENIED,
                f"Service access needs x-purpose ({', '.join(sorted(PURPOSES))}).",
            )
        logger.info(
            "gRPC service access by %s for %s (request %s)",
            caller,
            purpose,
            metadata.get("x-request-id", "-"),
        )
        return caller

    def _run(
        self,
        context: grpc.ServicerContext,
        name: str,
        user_key: str | None,
        handler: Callable[[Session], T],
    ) -> T:
        metadata = {k.lower(): v for k, v in context.invocation_metadata() if isinstance(v, str)}
        request_id = metadata.get("x-request-id", "-")[:128]
        try:
            if user_key is not None and not 3 <= len(user_key) <= 160:
                raise Abort(grpc.StatusCode.INVALID_ARGUMENT, "user_key is required.")
            self._authorize(metadata, user_key)
            with self.session_factory() as session:
                return handler(session)
        except Abort as exc:
            logger.info("gRPC %s -> %s (request %s)", name, exc.code.name, request_id)
            context.abort(exc.code, exc.message)
        except OperationalError:
            logger.warning("gRPC %s: database unavailable (request %s)", name, request_id)
            context.abort(grpc.StatusCode.UNAVAILABLE, "The activity database is unavailable.")
        raise AssertionError("unreachable")  # pragma: no cover (abort raises)

    # --------------------------------------------------------------------------- methods
    def ListActivities(self, request, context):
        def handle(session: Session) -> pb.ListActivitiesResponse:
            start, end = _range(request)
            size = _page_size(request.page_size, DEFAULT_PAGE_SIZE, MAX_PAGE_SIZE)
            conditions = [
                RunningActivity.user_key == request.user_key,
                RunningActivity.local_date >= start,
                RunningActivity.local_date <= end,
            ]
            if request.page_token:
                started, last_id = _decode_token(request.page_token, 2)
                try:
                    after_time, after_id = datetime.fromisoformat(started), uuid.UUID(last_id)
                except ValueError:
                    raise Abort(
                        grpc.StatusCode.INVALID_ARGUMENT, "page_token is invalid."
                    ) from None
                conditions.append(
                    or_(
                        RunningActivity.start_time > after_time,
                        and_(
                            RunningActivity.start_time == after_time,
                            RunningActivity.id > after_id,
                        ),
                    )
                )
            rows = list(
                session.scalars(
                    select(RunningActivity)
                    .where(*conditions)
                    .order_by(RunningActivity.start_time, RunningActivity.id)
                    .limit(size + 1)
                )
            )
            more = len(rows) > size
            rows = rows[:size]
            token = _encode_token(rows[-1].start_time.isoformat(), str(rows[-1].id)) if more else ""
            return pb.ListActivitiesResponse(
                activities=[to_message(r) for r in rows], next_page_token=token
            )

        return self._run(context, "ListActivities", request.user_key, handle)

    def GetActivity(self, request, context):
        def handle(session: Session) -> pb.Activity:
            try:
                activity_id = uuid.UUID(request.activity_id)
            except ValueError:
                raise Abort(
                    grpc.StatusCode.INVALID_ARGUMENT, "activity_id is not a UUID."
                ) from None
            row = session.get(RunningActivity, activity_id)
            if row is None or row.user_key != request.user_key:
                raise Abort(grpc.StatusCode.NOT_FOUND, "Activity not found.")
            return to_message(row)

        return self._run(context, "GetActivity", request.user_key, handle)

    def GetActivitySummary(self, request, context):
        def handle(session: Session) -> pb.ActivitySummary:
            start, end = _range(request)
            moving = RunningActivity.moving_duration_s
            row = session.execute(
                select(
                    func.count(),
                    func.coalesce(func.sum(RunningActivity.distance_m), 0.0),
                    func.coalesce(func.sum(RunningActivity.elapsed_duration_s), 0.0),
                    func.coalesce(func.sum(moving), 0.0),
                    func.count(moving),
                    func.min(RunningActivity.local_date),
                    func.max(RunningActivity.local_date),
                ).where(
                    RunningActivity.user_key == request.user_key,
                    RunningActivity.local_date >= start,
                    RunningActivity.local_date <= end,
                )
            ).one()
            summary = pb.ActivitySummary(
                activity_count=row[0],
                total_distance_m=row[1],
                total_elapsed_duration_s=row[2],
                total_moving_duration_s=row[3],
                activities_with_moving_duration=row[4],
            )
            if row[5] is not None:
                summary.first_date.CopyFrom(_local_date(row[5]))
                summary.last_date.CopyFrom(_local_date(row[6]))
            return summary

        return self._run(context, "GetActivitySummary", request.user_key, handle)

    def ListUserKeys(self, request, context):
        def handle(session: Session) -> pb.ListUserKeysResponse:
            size = _page_size(request.page_size, DEFAULT_USER_PAGE_SIZE, MAX_USER_PAGE_SIZE)
            query = select(RunningActivity.user_key).distinct().order_by(RunningActivity.user_key)
            if request.page_token:
                (after,) = _decode_token(request.page_token, 1)
                query = query.where(RunningActivity.user_key > after)
            keys = list(session.scalars(query.limit(size + 1)))
            more = len(keys) > size
            keys = keys[:size]
            return pb.ListUserKeysResponse(
                user_keys=keys, next_page_token=_encode_token(keys[-1]) if more else ""
            )

        return self._run(context, "ListUserKeys", None, handle)


def create_server(
    settings: Settings,
    session_factory: sessionmaker[Session],
    token_validator: TokenValidator,
    *,
    port: int | None = None,
) -> tuple[grpc.Server, int]:
    """A started-later server and the port it is bound to (port 0 = any free port, for tests).

    Plain-text inside the private network for local development; on AKS the channel is meant to
    be protected by the cluster (network policies, mTLS of a service mesh) - see
    docs/api/activity-grpc.md. Application-level caller authentication is always enforced.
    """
    server = grpc.server(
        futures.ThreadPoolExecutor(
            max_workers=settings.grpc_max_workers, thread_name_prefix="grpc"
        ),
        options=[
            ("grpc.max_receive_message_length", 1 * 1024 * 1024),
            ("grpc.max_send_message_length", 8 * 1024 * 1024),
        ],
    )
    pb_grpc.add_ActivityServiceServicer_to_server(
        ActivityServicer(settings, session_factory, token_validator), server
    )
    bound = server.add_insecure_port(f"0.0.0.0:{settings.grpc_port if port is None else port}")
    return server, bound
