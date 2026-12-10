import datetime

from google.protobuf import timestamp_pb2 as _timestamp_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class ActivitySource(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    ACTIVITY_SOURCE_UNSPECIFIED: _ClassVar[ActivitySource]
    ACTIVITY_SOURCE_GARMIN: _ClassVar[ActivitySource]
    ACTIVITY_SOURCE_MANUAL: _ClassVar[ActivitySource]
    ACTIVITY_SOURCE_DEMO: _ClassVar[ActivitySource]
ACTIVITY_SOURCE_UNSPECIFIED: ActivitySource
ACTIVITY_SOURCE_GARMIN: ActivitySource
ACTIVITY_SOURCE_MANUAL: ActivitySource
ACTIVITY_SOURCE_DEMO: ActivitySource

class LocalDate(_message.Message):
    __slots__ = ("year", "month", "day")
    YEAR_FIELD_NUMBER: _ClassVar[int]
    MONTH_FIELD_NUMBER: _ClassVar[int]
    DAY_FIELD_NUMBER: _ClassVar[int]
    year: int
    month: int
    day: int
    def __init__(self, year: _Optional[int] = ..., month: _Optional[int] = ..., day: _Optional[int] = ...) -> None: ...

class ListActivitiesRequest(_message.Message):
    __slots__ = ("user_key", "from_date", "to_date", "page_size", "page_token")
    USER_KEY_FIELD_NUMBER: _ClassVar[int]
    FROM_DATE_FIELD_NUMBER: _ClassVar[int]
    TO_DATE_FIELD_NUMBER: _ClassVar[int]
    PAGE_SIZE_FIELD_NUMBER: _ClassVar[int]
    PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    user_key: str
    from_date: LocalDate
    to_date: LocalDate
    page_size: int
    page_token: str
    def __init__(self, user_key: _Optional[str] = ..., from_date: _Optional[_Union[LocalDate, _Mapping]] = ..., to_date: _Optional[_Union[LocalDate, _Mapping]] = ..., page_size: _Optional[int] = ..., page_token: _Optional[str] = ...) -> None: ...

class ListActivitiesResponse(_message.Message):
    __slots__ = ("activities", "next_page_token")
    ACTIVITIES_FIELD_NUMBER: _ClassVar[int]
    NEXT_PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    activities: _containers.RepeatedCompositeFieldContainer[Activity]
    next_page_token: str
    def __init__(self, activities: _Optional[_Iterable[_Union[Activity, _Mapping]]] = ..., next_page_token: _Optional[str] = ...) -> None: ...

class GetActivityRequest(_message.Message):
    __slots__ = ("user_key", "activity_id")
    USER_KEY_FIELD_NUMBER: _ClassVar[int]
    ACTIVITY_ID_FIELD_NUMBER: _ClassVar[int]
    user_key: str
    activity_id: str
    def __init__(self, user_key: _Optional[str] = ..., activity_id: _Optional[str] = ...) -> None: ...

class Activity(_message.Message):
    __slots__ = ("activity_id", "source", "external_id", "activity_type", "start_time", "local_date", "utc_offset_minutes", "distance_m", "moving_duration_s", "elapsed_duration_s", "average_pace_s_per_km", "average_heart_rate", "max_heart_rate", "elevation_gain_m", "calories", "updated_at")
    ACTIVITY_ID_FIELD_NUMBER: _ClassVar[int]
    SOURCE_FIELD_NUMBER: _ClassVar[int]
    EXTERNAL_ID_FIELD_NUMBER: _ClassVar[int]
    ACTIVITY_TYPE_FIELD_NUMBER: _ClassVar[int]
    START_TIME_FIELD_NUMBER: _ClassVar[int]
    LOCAL_DATE_FIELD_NUMBER: _ClassVar[int]
    UTC_OFFSET_MINUTES_FIELD_NUMBER: _ClassVar[int]
    DISTANCE_M_FIELD_NUMBER: _ClassVar[int]
    MOVING_DURATION_S_FIELD_NUMBER: _ClassVar[int]
    ELAPSED_DURATION_S_FIELD_NUMBER: _ClassVar[int]
    AVERAGE_PACE_S_PER_KM_FIELD_NUMBER: _ClassVar[int]
    AVERAGE_HEART_RATE_FIELD_NUMBER: _ClassVar[int]
    MAX_HEART_RATE_FIELD_NUMBER: _ClassVar[int]
    ELEVATION_GAIN_M_FIELD_NUMBER: _ClassVar[int]
    CALORIES_FIELD_NUMBER: _ClassVar[int]
    UPDATED_AT_FIELD_NUMBER: _ClassVar[int]
    activity_id: str
    source: ActivitySource
    external_id: str
    activity_type: str
    start_time: _timestamp_pb2.Timestamp
    local_date: LocalDate
    utc_offset_minutes: int
    distance_m: float
    moving_duration_s: float
    elapsed_duration_s: float
    average_pace_s_per_km: float
    average_heart_rate: int
    max_heart_rate: int
    elevation_gain_m: float
    calories: float
    updated_at: _timestamp_pb2.Timestamp
    def __init__(self, activity_id: _Optional[str] = ..., source: _Optional[_Union[ActivitySource, str]] = ..., external_id: _Optional[str] = ..., activity_type: _Optional[str] = ..., start_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., local_date: _Optional[_Union[LocalDate, _Mapping]] = ..., utc_offset_minutes: _Optional[int] = ..., distance_m: _Optional[float] = ..., moving_duration_s: _Optional[float] = ..., elapsed_duration_s: _Optional[float] = ..., average_pace_s_per_km: _Optional[float] = ..., average_heart_rate: _Optional[int] = ..., max_heart_rate: _Optional[int] = ..., elevation_gain_m: _Optional[float] = ..., calories: _Optional[float] = ..., updated_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class GetActivitySummaryRequest(_message.Message):
    __slots__ = ("user_key", "from_date", "to_date")
    USER_KEY_FIELD_NUMBER: _ClassVar[int]
    FROM_DATE_FIELD_NUMBER: _ClassVar[int]
    TO_DATE_FIELD_NUMBER: _ClassVar[int]
    user_key: str
    from_date: LocalDate
    to_date: LocalDate
    def __init__(self, user_key: _Optional[str] = ..., from_date: _Optional[_Union[LocalDate, _Mapping]] = ..., to_date: _Optional[_Union[LocalDate, _Mapping]] = ...) -> None: ...

class ActivitySummary(_message.Message):
    __slots__ = ("activity_count", "total_distance_m", "total_elapsed_duration_s", "total_moving_duration_s", "activities_with_moving_duration", "first_date", "last_date")
    ACTIVITY_COUNT_FIELD_NUMBER: _ClassVar[int]
    TOTAL_DISTANCE_M_FIELD_NUMBER: _ClassVar[int]
    TOTAL_ELAPSED_DURATION_S_FIELD_NUMBER: _ClassVar[int]
    TOTAL_MOVING_DURATION_S_FIELD_NUMBER: _ClassVar[int]
    ACTIVITIES_WITH_MOVING_DURATION_FIELD_NUMBER: _ClassVar[int]
    FIRST_DATE_FIELD_NUMBER: _ClassVar[int]
    LAST_DATE_FIELD_NUMBER: _ClassVar[int]
    activity_count: int
    total_distance_m: float
    total_elapsed_duration_s: float
    total_moving_duration_s: float
    activities_with_moving_duration: int
    first_date: LocalDate
    last_date: LocalDate
    def __init__(self, activity_count: _Optional[int] = ..., total_distance_m: _Optional[float] = ..., total_elapsed_duration_s: _Optional[float] = ..., total_moving_duration_s: _Optional[float] = ..., activities_with_moving_duration: _Optional[int] = ..., first_date: _Optional[_Union[LocalDate, _Mapping]] = ..., last_date: _Optional[_Union[LocalDate, _Mapping]] = ...) -> None: ...

class ListUserKeysRequest(_message.Message):
    __slots__ = ("page_size", "page_token")
    PAGE_SIZE_FIELD_NUMBER: _ClassVar[int]
    PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    page_size: int
    page_token: str
    def __init__(self, page_size: _Optional[int] = ..., page_token: _Optional[str] = ...) -> None: ...

class ListUserKeysResponse(_message.Message):
    __slots__ = ("user_keys", "next_page_token")
    USER_KEYS_FIELD_NUMBER: _ClassVar[int]
    NEXT_PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    user_keys: _containers.RepeatedScalarFieldContainer[str]
    next_page_token: str
    def __init__(self, user_keys: _Optional[_Iterable[str]] = ..., next_page_token: _Optional[str] = ...) -> None: ...
