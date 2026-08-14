"""Tests for Gen2 weekly schedule normalization."""

from datetime import datetime
from zoneinfo import ZoneInfo

from nolongerevil.integrations.mqtt.schedule import build_schedule_snapshot


def _weekday(temp_day: float = 22.0):
    return {
        "0": {"type": "COOL", "temp": temp_day, "time": 0, "entry_type": "continuation"},
        "1": {"type": "COOL", "temp": 25.0, "time": 24300, "entry_type": "setpoint"},
        "2": {"type": "COOL", "temp": 22.0, "time": 60300, "entry_type": "setpoint"},
    }


def _weekend():
    return {
        "0": {"type": "COOL", "temp": 22.0, "time": 0, "entry_type": "continuation"},
        "1": {"type": "COOL", "temp": 25.0, "time": 60300, "entry_type": "setpoint"},
        "2": {"type": "COOL", "temp": 22.0, "time": 67500, "entry_type": "setpoint"},
    }


def _schedule():
    return {
        "ver": 2,
        "name": "Current Schedule",
        "schedule_mode": "COOL",
        "days": {
            "0": _weekday(),
            "1": _weekday(),
            "2": _weekday(),
            "3": _weekday(),
            "4": _weekday(),
            "5": _weekend(),
            "6": _weekend(),
        },
    }


def test_friday_afternoon_uses_weekday_setpoint_and_future_transition():
    now = datetime(2026, 8, 14, 13, 9, tzinfo=ZoneInfo("America/Toronto"))
    snapshot = build_schedule_snapshot(_schedule(), "America/Toronto", now=now)

    assert snapshot is not None
    assert snapshot.temperature == 25.0
    assert snapshot.mode == "COOL"
    assert snapshot.forecast == [
        {"datetime": "2026-08-14T06:45:00-04:00", "temperature": 25.0},
        {"datetime": "2026-08-14T16:45:00-04:00", "temperature": 22.0},
    ]


def test_continuation_is_active_before_first_setpoint_but_not_future_transition():
    now = datetime(2026, 8, 14, 5, 0, tzinfo=ZoneInfo("America/Toronto"))
    snapshot = build_schedule_snapshot(_schedule(), "America/Toronto", now=now)

    assert snapshot is not None
    assert snapshot.temperature == 22.0
    assert snapshot.forecast[0] == {
        "datetime": "2026-08-14T00:00:00-04:00",
        "temperature": 22.0,
    }
    assert all(point["datetime"] != "2026-08-15T00:00:00-04:00" for point in snapshot.forecast)


def test_weekend_uses_monday_zero_day_numbering():
    now = datetime(2026, 8, 15, 17, 0, tzinfo=ZoneInfo("America/Toronto"))
    snapshot = build_schedule_snapshot(_schedule(), "America/Toronto", now=now)

    assert snapshot is not None
    assert snapshot.temperature == 25.0
    assert snapshot.forecast[0] == {
        "datetime": "2026-08-15T16:45:00-04:00",
        "temperature": 25.0,
    }
    assert snapshot.forecast[1] == {
        "datetime": "2026-08-15T18:45:00-04:00",
        "temperature": 22.0,
    }


def test_range_schedule_returns_none_for_single_temperature_sensor():
    schedule = {
        "schedule_mode": "RANGE",
        "days": {
            "4": {
                "0": {
                    "type": "RANGE",
                    "temp-min": 18.0,
                    "temp-max": 24.0,
                    "time": 0,
                    "entry_type": "continuation",
                }
            }
        },
    }
    now = datetime(2026, 8, 14, 13, 9, tzinfo=ZoneInfo("America/Toronto"))

    assert build_schedule_snapshot(schedule, "America/Toronto", now=now) is None


def test_invalid_timezone_returns_none():
    now = datetime(2026, 8, 14, 13, 9)
    assert build_schedule_snapshot(_schedule(), "Not/AZone", now=now) is None
