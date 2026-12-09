"""Normalization of provider activities into RunCloud's running-activity model.

Units: distance m, durations s, pace s/km, heart rate bpm, elevation m, energy kcal.
Instants are UTC. The local wall-clock start and its UTC offset are kept so the activity is shown
on the athlete's local date. Missing metrics stay missing: nothing is estimated or invented.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any

MAX_DISTANCE_M = 1_000_000  # 1000 km
MAX_DURATION_S = 7 * 24 * 3600
MIN_PLAUSIBLE_PACE_S_PER_KM = 120  # faster than 2:00/km is not a human run: data error
GARMIN_TIME_FORMAT = "%Y-%m-%d %H:%M:%S"
MIN_DATE = date(1990, 1, 1)


@dataclass(frozen=True)
class NormalizedActivity:
    external_id: str
    name: str | None
    activity_type: str
    start_time: datetime  # aware, UTC
    local_start_time: datetime  # naive, athlete's local time
    local_date: date
    utc_offset_minutes: int
    distance_m: float
    moving_duration_s: float | None
    elapsed_duration_s: float
    average_pace_s_per_km: float | None
    average_heart_rate: int | None
    max_heart_rate: int | None
    elevation_gain_m: float | None
    calories: float | None

    def values(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class Skipped:
    reason: str


def _number(value: Any, *, minimum: float = 0, maximum: float = float("inf")) -> float | None:
    """A finite number within [minimum, maximum], else None (missing or invalid)."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    number = float(value)
    if number != number or not (minimum <= number <= maximum):  # NaN or out of range
        return None
    return number


def _heart_rate(value: Any) -> int | None:
    number = _number(value, minimum=25, maximum=250)
    return round(number) if number is not None else None


def _parse(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        return datetime.strptime(value, GARMIN_TIME_FORMAT)
    except ValueError:
        return None


def pace_s_per_km(distance_m: float, duration_s: float | None) -> float | None:
    if not duration_s or distance_m <= 0:
        return None
    return round(duration_s / (distance_m / 1000), 1)


def normalize_garmin_activity(
    raw: dict[str, Any], running_keys: frozenset[str], *, today: date | None = None
) -> NormalizedActivity | Skipped:
    activity_id = raw.get("activityId")
    if (
        isinstance(activity_id, bool)
        or not isinstance(activity_id, int | str)
        or not str(activity_id).strip()
    ):
        return Skipped("missing activity id")

    activity_type = raw.get("activityType")
    type_key = activity_type.get("typeKey") if isinstance(activity_type, dict) else None
    if not isinstance(type_key, str) or type_key not in running_keys:
        return Skipped("not a running activity")

    gmt = _parse(raw.get("startTimeGMT"))
    if gmt is None and isinstance(raw.get("beginTimestamp"), int):
        gmt = datetime.fromtimestamp(raw["beginTimestamp"] / 1000, UTC).replace(tzinfo=None)
    local = _parse(raw.get("startTimeLocal"))
    if gmt is None:
        return Skipped("invalid start time")
    if local is None:
        local = gmt  # time zone unknown: show the UTC date rather than guess
    latest = (today or datetime.now(UTC).date()) + timedelta(days=2)
    if not (MIN_DATE <= gmt.date() <= latest):
        return Skipped("start time out of range")
    offset_minutes = round((local - gmt).total_seconds() / 60)
    if not -840 <= offset_minutes <= 840:
        return Skipped("invalid time zone offset")

    distance = _number(raw.get("distance"), maximum=MAX_DISTANCE_M)
    if distance is None:
        return Skipped("missing distance")
    if distance == 0:
        return Skipped("zero distance")

    moving = _number(raw.get("movingDuration"), maximum=MAX_DURATION_S) or None
    elapsed = (
        _number(raw.get("elapsedDuration"), maximum=MAX_DURATION_S)
        or _number(raw.get("duration"), maximum=MAX_DURATION_S)
        or None
    )
    if elapsed is None:
        return Skipped("missing duration")
    if moving is not None and moving > elapsed:
        moving = None  # inconsistent: keep only the reliable elapsed time

    pace = pace_s_per_km(distance, moving or elapsed)
    if pace is not None and pace < MIN_PLAUSIBLE_PACE_S_PER_KM:
        return Skipped("implausible pace")

    name = raw.get("activityName")
    return NormalizedActivity(
        external_id=str(activity_id).strip()[:64],
        name=name.strip()[:200] or None if isinstance(name, str) else None,
        activity_type=type_key[:64],
        start_time=gmt.replace(tzinfo=UTC),
        local_start_time=local,
        local_date=local.date(),
        utc_offset_minutes=offset_minutes,
        distance_m=round(distance, 1),
        moving_duration_s=moving,
        elapsed_duration_s=elapsed,
        average_pace_s_per_km=pace,
        average_heart_rate=_heart_rate(raw.get("averageHR")),
        max_heart_rate=_heart_rate(raw.get("maxHR")),
        elevation_gain_m=_number(raw.get("elevationGain"), maximum=20000),
        calories=_number(raw.get("calories"), maximum=50000),
    )
