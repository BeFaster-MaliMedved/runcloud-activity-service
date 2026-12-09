"""Demo (mock) Garmin adapter: deterministic sample data in Garmin's SummarizedActivityDTO shape.

Activities are stored with source `demo`, so they are always distinguishable from real Garmin
data. The data for a user depends only on a seed (derived from the user's identity) and the date,
so repeated synchronizations return the same activities with the same IDs. That allows
incremental and duplicate scenarios to be demonstrated without an API.

Scenarios (chosen when connecting):
- `normal`: about 4 runs a week, plus cycling/walking that must be filtered out, runs with
  missing heart rate or moving time, a treadmill run without GPS, an occasional zero-distance
  recording (skipped), a run in another time zone, and the latest run returned twice
  (duplicate in one response).
- `empty`: a connected account without activities.
- `expired_credentials`: connects, then every sync fails as if the key had expired.
- `rate_limited`: every request is rate limited (transient: the job is retried, then fails).
- `unavailable`: every request times out (transient).
- `invalid`: the connection is rejected immediately.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta

from app.providers.base import (
    ConnectionInfo,
    Credentials,
    InvalidCredentials,
    ProviderUnavailable,
    RateLimited,
    RawActivity,
)

SCENARIOS = ("normal", "empty", "expired_credentials", "rate_limited", "unavailable", "invalid")
RUNNING_KEYS = frozenset(
    {
        "running",
        "trail_running",
        "treadmill_running",
        "track_running",
        "indoor_running",
        "virtual_run",
    }
)
NAMES = {
    "running": ["Morning Run", "Easy Run", "Tempo Run", "Evening Run", "Recovery Run"],
    "trail_running": ["Trail Run", "Hill Trail"],
    "treadmill_running": ["Treadmill Run"],
    "track_running": ["Track Intervals"],
}


def _rand(seed: str, *parts: object) -> float:
    """Deterministic number in [0, 1) for (seed, parts)."""
    digest = hashlib.sha256("|".join([seed, *map(str, parts)]).encode()).digest()
    return int.from_bytes(digest[:8], "big") / 2**64


def _activity_id(seed: str, day: date, slot: int) -> int:
    digest = hashlib.sha256(f"{seed}|{day.isoformat()}|{slot}".encode()).digest()
    return 10_000_000_000 + int.from_bytes(digest[:6], "big") % 89_999_999_999


class DemoGarminProvider:
    name = "demo"
    source = "demo"

    def __init__(self, today: date | None = None) -> None:
        self._today = today

    @staticmethod
    def _scenario(credentials: Credentials) -> str:
        scenario = credentials.get("scenario", "normal")
        return scenario if scenario in SCENARIOS else "normal"

    def _check(self, credentials: Credentials) -> None:
        scenario = self._scenario(credentials)
        if scenario == "expired_credentials":
            raise InvalidCredentials("Demo: the Garmin credentials have expired. Reconnect Garmin.")
        if scenario == "rate_limited":
            raise RateLimited("Demo: Garmin rate limit reached.", retry_after_seconds=30)
        if scenario == "unavailable":
            raise ProviderUnavailable("Demo: Garmin did not respond (timeout).")

    def validate_connection(self, credentials: Credentials) -> ConnectionInfo:
        if self._scenario(credentials) == "invalid":
            raise InvalidCredentials("Demo: Garmin rejected the credentials.")
        seed = str(credentials.get("seed", "demo"))
        return ConnectionInfo(
            external_account_id=f"demo-{hashlib.sha256(seed.encode()).hexdigest()[:10]}"
        )

    def running_type_keys(self, credentials: Credentials) -> frozenset[str]:
        self._check(credentials)
        return RUNNING_KEYS

    def fetch_activities(
        self, credentials: Credentials, start: date, end: date
    ) -> Iterator[RawActivity]:
        self._check(credentials)
        if self._scenario(credentials) == "empty":
            return
        seed = str(credentials.get("seed", "demo"))
        today = self._today or datetime.now(UTC).date()
        latest: RawActivity | None = None
        day = start
        while day <= min(end, today):
            for activity in self._activities_for(seed, day):
                latest = activity if activity["activityType"]["typeKey"] in RUNNING_KEYS else latest
                yield activity
            day += timedelta(days=1)
        if latest is not None:
            yield dict(latest)  # duplicate in the same response

    def get_activity(self, credentials: Credentials, external_id: str) -> RawActivity | None:
        self._check(credentials)
        return None

    def disconnect(self, credentials: Credentials) -> None:
        return None

    # ------------------------------------------------------------------ generator
    def _activities_for(self, seed: str, day: date) -> list[RawActivity]:
        activities: list[RawActivity] = []
        roll = _rand(seed, day, "run")
        if roll < 0.57:
            kind = (
                "trail_running"
                if _rand(seed, day, "kind") < 0.12
                else "treadmill_running"
                if _rand(seed, day, "kind2") < 0.1
                else "track_running"
                if _rand(seed, day, "kind3") < 0.06
                else "running"
            )
            activities.append(self._run(seed, day, kind))
        if _rand(seed, day, "other") < 0.18:
            activities.append(
                self._other(seed, day, "cycling" if _rand(seed, day, "o2") < 0.6 else "walking")
            )
        return activities

    def _run(self, seed: str, day: date, kind: str) -> RawActivity:
        r = lambda name: _rand(seed, day, name)  # noqa: E731
        long_run = day.weekday() == 6 and kind in ("running", "trail_running")
        distance = round((14000 + r("dist") * 8000) if long_run else (4000 + r("dist") * 8000), 1)
        pace = 290 + r("pace") * 110  # 4:50 - 6:40 min/km
        moving = round(distance / 1000 * pace, 1)
        elapsed = round(moving + r("pause") * 180, 1)
        # Mostly Central European time; about one day in twelve "travelling" at UTC-5.
        offset_minutes = -300 if r("tz") < 0.08 else 60
        local_start = datetime.combine(day, datetime.min.time()) + timedelta(
            hours=6 + int(r("hour") * 13), minutes=int(r("minute") * 60)
        )
        gmt_start = local_start - timedelta(minutes=offset_minutes)
        has_hr = r("hr") > 0.15
        has_moving = r("moving") > 0.1
        zero_distance = kind == "treadmill_running" and r("zero") < 0.3
        avg_hr = 135 + int(r("avg_hr") * 30)
        activity: RawActivity = {
            "activityId": _activity_id(seed, day, 0),
            "activityName": NAMES.get(kind, NAMES["running"])[
                int(r("name") * len(NAMES.get(kind, NAMES["running"])))
            ],
            "startTimeLocal": local_start.strftime("%Y-%m-%d %H:%M:%S"),
            "startTimeGMT": gmt_start.strftime("%Y-%m-%d %H:%M:%S"),
            "beginTimestamp": int(gmt_start.replace(tzinfo=UTC).timestamp() * 1000),
            "activityType": {
                "typeId": 1,
                "typeKey": kind,
                "parentTypeId": 17 if kind == "running" else 1,
            },
            "distance": 0.0 if zero_distance else distance,
            "duration": moving,
            "elapsedDuration": elapsed,
            "movingDuration": moving if has_moving else None,
            "averageHR": float(avg_hr) if has_hr else None,
            "maxHR": float(avg_hr + 12 + int(r("max_hr") * 15)) if has_hr else None,
            "elevationGain": None
            if kind in ("treadmill_running", "track_running")
            else round(r("elev") * (400 if kind == "trail_running" else 90), 1),
            "calories": round(distance / 1000 * 62, 0),
            "averageSpeed": round(distance / moving, 3) if moving else None,
            "manualActivity": False,
        }
        if kind not in ("treadmill_running", "track_running"):
            activity["startLatitude"] = 46.05 + r("lat") / 100
            activity["startLongitude"] = 14.5 + r("lon") / 100
        return activity

    def _other(self, seed: str, day: date, kind: str) -> RawActivity:
        start = datetime.combine(day, datetime.min.time()) + timedelta(hours=17)
        return {
            "activityId": _activity_id(seed, day, 1),
            "activityName": "Commute Ride" if kind == "cycling" else "Walk",
            "startTimeLocal": start.strftime("%Y-%m-%d %H:%M:%S"),
            "startTimeGMT": (start - timedelta(hours=1)).strftime("%Y-%m-%d %H:%M:%S"),
            "activityType": {
                "typeId": 2 if kind == "cycling" else 9,
                "typeKey": kind,
                "parentTypeId": 17,
            },
            "distance": 12000.0 if kind == "cycling" else 3000.0,
            "duration": 2400.0,
            "elapsedDuration": 2500.0,
        }
