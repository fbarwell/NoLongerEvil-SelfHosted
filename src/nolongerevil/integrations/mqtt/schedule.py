"""Nest weekly schedule normalization for Home Assistant.

Gen2 schedules use Monday=0 through Sunday=6 and store entry times as
seconds from local midnight.  This module turns that weekly representation
into timezone-aware absolute datetimes suitable for MQTT/HA consumers.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


@dataclass(frozen=True)
class ScheduleSnapshot:
    """Current scheduled temperature plus upcoming schedule transitions."""

    temperature: float
    mode: str
    time_zone: str
    forecast: list[dict[str, Any]]


@dataclass(frozen=True)
class _SchedulePoint:
    when: datetime
    temperature: float
    entry_type: str


def _day_entries(day_data: Any) -> list[dict[str, Any]]:
    """Normalize a Nest day from dict-of-dicts or list form into sorted entries."""
    if isinstance(day_data, list):
        entries = [entry for entry in day_data if isinstance(entry, dict)]
    elif isinstance(day_data, dict):
        entries = [entry for entry in day_data.values() if isinstance(entry, dict)]
    else:
        return []

    def entry_time(entry: dict[str, Any]) -> float:
        try:
            return float(entry.get("time", 0))
        except (TypeError, ValueError):
            return 0

    return sorted(entries, key=entry_time)


def _entry_temperature(entry: dict[str, Any]) -> float | None:
    """Return the single target temperature from a HEAT/COOL schedule entry."""
    value = entry.get("temp")
    if value is None or isinstance(value, bool):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _entry_datetime(day: date, seconds_from_midnight: Any, tz: ZoneInfo) -> datetime | None:
    """Convert Nest seconds-from-midnight to a timezone-aware local datetime."""
    try:
        seconds = float(seconds_from_midnight)
    except (TypeError, ValueError):
        return None

    if seconds < 0:
        return None

    midnight = datetime.combine(day, time.min, tzinfo=tz)
    return midnight + timedelta(seconds=seconds)


def build_schedule_snapshot(
    schedule: dict[str, Any],
    time_zone: str,
    *,
    now: datetime | None = None,
    horizon_hours: int = 24,
) -> ScheduleSnapshot | None:
    """Build the current schedule state and upcoming transitions.

    The first forecast point is the schedule entry currently in force.  Its
    datetime is the time that setpoint became effective, rather than a moving
    "now" timestamp.  This keeps the MQTT attributes stable between schedule
    transitions and avoids unnecessary Home Assistant recorder churn.

    Future ``continuation`` entries are omitted because they are bookkeeping
    records, not real schedule transitions.  A continuation may still be the
    currently-active point, which is exactly what makes the line continuous
    across midnight.

    RANGE/heat-cool schedules do not have a single ``temp`` value and therefore
    intentionally return ``None`` for this first single-temperature sensor.
    """
    if not isinstance(schedule, dict) or not isinstance(schedule.get("days"), dict):
        return None

    tz_name = time_zone.strip()
    if not tz_name:
        return None

    try:
        tz = ZoneInfo(tz_name)
    except ZoneInfoNotFoundError:
        return None

    if now is None:
        now_local = datetime.now(tz)
    elif now.tzinfo is None:
        now_local = now.replace(tzinfo=tz)
    else:
        now_local = now.astimezone(tz)

    horizon_end = now_local + timedelta(hours=max(1, horizon_hours))
    days = schedule["days"]
    points: list[_SchedulePoint] = []

    # Include the previous week so an active setpoint can still be found even
    # if a malformed schedule is missing today's midnight continuation record.
    start_day = now_local.date() - timedelta(days=7)
    end_day = horizon_end.date() + timedelta(days=1)
    day = start_day

    while day <= end_day:
        weekday_key = str(day.weekday())  # Python and Gen2 both use Monday=0.
        day_data = days.get(weekday_key, days.get(day.weekday(), {}))

        for entry in _day_entries(day_data):
            temperature = _entry_temperature(entry)
            if temperature is None:
                continue

            when = _entry_datetime(day, entry.get("time", 0), tz)
            if when is None:
                continue

            points.append(
                _SchedulePoint(
                    when=when,
                    temperature=temperature,
                    entry_type=str(entry.get("entry_type", "setpoint")).lower(),
                )
            )

        day += timedelta(days=1)

    points.sort(key=lambda point: point.when)
    active = next((point for point in reversed(points) if point.when <= now_local), None)
    if active is None:
        return None

    forecast: list[dict[str, Any]] = [
        {
            "datetime": active.when.isoformat(),
            "temperature": active.temperature,
        }
    ]

    for point in points:
        if point.when <= now_local or point.when > horizon_end:
            continue
        if point.entry_type == "continuation":
            continue
        forecast.append(
            {
                "datetime": point.when.isoformat(),
                "temperature": point.temperature,
            }
        )

    mode = str(schedule.get("schedule_mode") or schedule.get("mode") or "").upper()
    return ScheduleSnapshot(
        temperature=active.temperature,
        mode=mode,
        time_zone=tz_name,
        forecast=forecast,
    )
