from __future__ import annotations

from datetime import UTC, date, datetime

import pytest

from app.domain.normalization import NormalizedActivity, Skipped, normalize_garmin_activity

RUNNING = frozenset({"running", "trail_running", "treadmill_running"})
TODAY = date(2026, 12, 9)


def raw(**overrides: object) -> dict:
    """A SummarizedActivityDTO as documented by Garmin (only the fields we use)."""
    activity = {
        "activityId": 12345678901,
        "activityName": "Morning Run",
        "startTimeLocal": "2026-12-01 07:30:00",
        "startTimeGMT": "2026-12-01 06:30:00",
        "activityType": {"typeId": 1, "typeKey": "running", "parentTypeId": 17},
        "distance": 10000.0,
        "duration": 3000.0,
        "elapsedDuration": 3100.0,
        "movingDuration": 3000.0,
        "averageHR": 150.0,
        "maxHR": 172.0,
        "elevationGain": 55.5,
        "calories": 640.0,
    }
    activity.update(overrides)
    return activity


def normalize(**overrides: object) -> NormalizedActivity | Skipped:
    return normalize_garmin_activity(raw(**overrides), RUNNING, today=TODAY)


def test_complete_running_activity_is_normalized_to_si_units_and_utc() -> None:
    result = normalize()

    assert isinstance(result, NormalizedActivity)
    assert result.external_id == "12345678901"
    assert result.start_time == datetime(2026, 12, 1, 6, 30, tzinfo=UTC)
    assert result.local_start_time == datetime(2026, 12, 1, 7, 30)
    assert result.local_date == date(2026, 12, 1)
    assert result.utc_offset_minutes == 60
    assert result.distance_m == 10000.0
    assert result.moving_duration_s == 3000.0
    assert result.elapsed_duration_s == 3100.0
    assert result.average_pace_s_per_km == 300.0  # moving time / km
    assert (result.average_heart_rate, result.max_heart_rate) == (150, 172)
    assert result.elevation_gain_m == 55.5


def test_local_date_follows_the_athletes_time_zone_not_utc() -> None:
    # 23:30 on the 1st in New York is already the 2nd in UTC.
    result = normalize(startTimeLocal="2026-12-01 23:30:00", startTimeGMT="2026-12-02 04:30:00")

    assert isinstance(result, NormalizedActivity)
    assert result.local_date == date(2026, 12, 1)
    assert result.start_time.date() == date(2026, 12, 2)
    assert result.utc_offset_minutes == -300


@pytest.mark.parametrize("type_key", ["cycling", "walking", "lap_swimming", None])
def test_non_running_activities_are_skipped(type_key: str | None) -> None:
    result = normalize(activityType={"typeKey": type_key} if type_key else None)

    assert result == Skipped("not a running activity")


def test_running_subtypes_are_kept() -> None:
    result = normalize(activityType={"typeKey": "trail_running"})

    assert isinstance(result, NormalizedActivity)
    assert result.activity_type == "trail_running"


def test_missing_optional_metrics_stay_missing() -> None:
    result = normalize(
        averageHR=None, maxHR=None, movingDuration=None, elevationGain=None, calories=None
    )

    assert isinstance(result, NormalizedActivity)
    assert result.average_heart_rate is None
    assert result.moving_duration_s is None
    assert result.elevation_gain_m is None
    assert result.average_pace_s_per_km == 310.0  # from elapsed time when moving time is missing


def test_elapsed_falls_back_to_duration() -> None:
    result = normalize(elapsedDuration=None, movingDuration=None)

    assert isinstance(result, NormalizedActivity)
    assert result.elapsed_duration_s == 3000.0


def test_implausible_heart_rate_is_dropped_not_stored() -> None:
    result = normalize(averageHR=0, maxHR=400)

    assert isinstance(result, NormalizedActivity)
    assert result.average_heart_rate is None
    assert result.max_heart_rate is None


def test_moving_time_longer_than_elapsed_is_discarded() -> None:
    result = normalize(movingDuration=4000.0)

    assert isinstance(result, NormalizedActivity)
    assert result.moving_duration_s is None


@pytest.mark.parametrize(
    ("overrides", "reason"),
    [
        ({"activityId": None}, "missing activity id"),
        ({"activityId": True}, "missing activity id"),
        ({"startTimeGMT": "yesterday", "beginTimestamp": None}, "invalid start time"),
        ({"startTimeGMT": "2031-01-01 10:00:00"}, "start time out of range"),
        ({"distance": None}, "missing distance"),
        ({"distance": -5}, "missing distance"),
        ({"distance": 0.0}, "zero distance"),
        ({"elapsedDuration": None, "duration": None, "movingDuration": None}, "missing duration"),
        (
            {"distance": 10000.0, "elapsedDuration": 600.0, "movingDuration": None},
            "implausible pace",
        ),
        (
            {"startTimeLocal": "2026-12-03 06:30:00", "startTimeGMT": "2026-12-01 06:30:00"},
            "invalid time zone offset",
        ),
    ],
)
def test_invalid_activities_are_skipped_with_a_reason(overrides: dict, reason: str) -> None:
    assert normalize(**overrides) == Skipped(reason)


def test_begin_timestamp_is_used_when_gmt_string_is_missing() -> None:
    timestamp = int(datetime(2026, 12, 1, 6, 30, tzinfo=UTC).timestamp() * 1000)
    result = normalize(startTimeGMT=None, beginTimestamp=timestamp)

    assert isinstance(result, NormalizedActivity)
    assert result.start_time == datetime(2026, 12, 1, 6, 30, tzinfo=UTC)


def test_long_names_are_truncated_and_blank_names_dropped() -> None:
    long_name = normalize(activityName="x" * 500)
    blank = normalize(activityName="   ")

    assert isinstance(long_name, NormalizedActivity) and len(long_name.name or "") == 200
    assert isinstance(blank, NormalizedActivity) and blank.name is None
