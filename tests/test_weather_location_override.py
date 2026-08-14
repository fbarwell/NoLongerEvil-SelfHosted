"""Tests for configured Nest weather location overrides."""

from unittest.mock import AsyncMock, patch

import pytest

from nolongerevil.services.weather_service import WeatherService


@pytest.fixture
def mock_storage():
    storage = AsyncMock()
    storage.get_cached_weather = AsyncMock(return_value=None)
    storage.cache_weather = AsyncMock()
    return storage


@pytest.mark.asyncio
async def test_gen2_query_is_used_for_cache_key(mock_storage):
    """Gen2 ?query=POSTAL,COUNTRY requests must not collapse to ip/auto."""
    service = WeatherService(mock_storage)
    service._fetch_weather = AsyncMock(return_value=None)

    with patch("nolongerevil.services.weather_service.settings") as mock_settings:
        mock_settings.postal_code = ""
        mock_settings.country_code = ""
        mock_settings.time_zone = ""
        await service.get_weather(query_string="query=B1A2C0,CA")

    mock_storage.get_cached_weather.assert_called_once_with("B1A2C0", "CA")


@pytest.mark.asyncio
async def test_configured_location_overrides_device_query(mock_storage):
    """Configured location is authoritative over a stale location from the thermostat."""
    service = WeatherService(mock_storage)
    service._fetch_weather = AsyncMock(return_value={"ok": True})

    with patch("nolongerevil.services.weather_service.settings") as mock_settings:
        mock_settings.postal_code = "L3T 3B6"
        mock_settings.country_code = "CA"
        mock_settings.time_zone = ""
        result = await service.get_weather(query_string="query=B1A2C0,CA")

    assert result == {"ok": True}
    mock_storage.get_cached_weather.assert_called_once_with("L3T3B6", "CA")
    service._fetch_weather.assert_awaited_once_with("query=L3T3B6,CA")
