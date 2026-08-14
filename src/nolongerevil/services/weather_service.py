"""Weather service with caching and proxying."""

from datetime import datetime, timedelta
from typing import Any
from urllib.parse import parse_qs

import aiohttp

from nolongerevil.config import settings
from nolongerevil.lib.logger import get_logger
from nolongerevil.lib.types import WeatherData
from nolongerevil.services.abstract_device_state_manager import AbstractDeviceStateManager

logger = get_logger(__name__)

NEST_WEATHER_URL = "https://weather.nest.com/weather/v1"


class WeatherService:
    """Weather service with caching and optional local location overrides."""

    def __init__(self, storage: AbstractDeviceStateManager) -> None:
        """Initialize the weather service.

        Args:
            storage: Storage backend for caching
        """
        self._storage = storage
        self._session: aiohttp.ClientSession | None = None

    async def initialize(self) -> None:
        """Initialize the HTTP session.

        Note: SSL verification is disabled for weather.nest.com because it uses
        a private certificate authority (Nest Private Server Certificate Authority)
        that is not in public trust stores.
        """
        connector = aiohttp.TCPConnector(ssl=False)
        self._session = aiohttp.ClientSession(
            connector=connector,
            timeout=aiohttp.ClientTimeout(total=30),
        )
        logger.info("Weather service initialized (SSL verification disabled for Nest private CA)")

    async def close(self) -> None:
        """Close the HTTP session."""
        if self._session:
            await self._session.close()
            self._session = None
            logger.info("Weather service closed")

    def _is_cache_valid(self, weather: WeatherData) -> bool:
        """Check if cached weather data is still valid."""
        age = datetime.now() - weather.fetched_at
        return age < timedelta(seconds=settings.weather_cache_ttl_seconds)

    @staticmethod
    def _normalize_postal_code(postal_code: str) -> str:
        """Normalize a postal/ZIP code for legacy Nest weather queries."""
        return "".join(postal_code.upper().split())

    def _resolve_location(
        self,
        postal_code: str | None,
        country: str | None,
        query_string: str | None,
    ) -> tuple[str, str, str | None]:
        """Resolve cache keys and the upstream weather query.

        Legacy Gen2 thermostats use ?query=POSTAL,COUNTRY rather than the newer
        postal_code/country parameters. Configured NLE location values, when set,
        are authoritative over stale location values reported by the thermostat.
        """
        query_postal: str | None = None
        query_country: str | None = None

        if query_string:
            query_values = parse_qs(query_string).get("query", [])
            if query_values:
                parts = query_values[0].split(",", 1)
                if parts and parts[0]:
                    query_postal = parts[0]
                if len(parts) > 1 and parts[1]:
                    query_country = parts[1]

        configured_postal = settings.postal_code.strip()
        configured_country = settings.country_code.strip()

        effective_postal = configured_postal or postal_code or query_postal
        effective_country = configured_country or country or query_country

        if effective_postal:
            effective_postal = self._normalize_postal_code(effective_postal)
        if effective_country:
            effective_country = effective_country.upper()

        cache_postal = effective_postal or "ip"
        cache_country = effective_country or "auto"

        if configured_postal:
            upstream_query = f"query={cache_postal}"
            if effective_country:
                upstream_query += f",{effective_country}"
        else:
            upstream_query = query_string

        return cache_postal, cache_country, upstream_query

    def _apply_timezone_override(self, data: dict[str, Any]) -> dict[str, Any]:
        """Apply configured IANA timezone to legacy Nest weather response fields."""
        time_zone = settings.time_zone.strip()
        if not time_zone:
            return data

        location = data.get("location")
        if isinstance(location, dict):
            location["timezone"] = time_zone

        current = data.get("current")
        if isinstance(current, dict):
            current["timezone"] = time_zone

        return data

    async def get_weather(
        self,
        postal_code: str | None = None,
        country: str | None = None,
        query_string: str | None = None,
    ) -> dict[str, Any] | None:
        """Get weather data, using cache if available.

        Args:
            postal_code: Postal/ZIP code
            country: Country code (e.g., "US")
            query_string: Raw query string from request

        Returns:
            Weather data dictionary or None on error
        """
        cache_postal, cache_country, upstream_query = self._resolve_location(
            postal_code, country, query_string
        )

        cached = await self._storage.get_cached_weather(cache_postal, cache_country)
        if cached and self._is_cache_valid(cached):
            logger.debug(f"Weather cache hit for {cache_postal}/{cache_country}")
            return self._apply_timezone_override(cached.data)

        logger.debug(f"Weather cache miss for {cache_postal}/{cache_country}, fetching...")

        try:
            data = await self._fetch_weather(upstream_query)
            if data:
                data = self._apply_timezone_override(data)
                weather = WeatherData(
                    postal_code=cache_postal,
                    country=cache_country,
                    fetched_at=datetime.now(),
                    data=data,
                )
                await self._storage.cache_weather(weather)
                return data
        except Exception as e:
            logger.error(f"Failed to fetch weather: {e}")

        if cached:
            logger.warning(f"Returning stale weather cache for {cache_postal}/{cache_country}")
            return self._apply_timezone_override(cached.data)

        return None

    async def _fetch_weather(self, query_string: str | None) -> dict[str, Any] | None:
        """Fetch weather data from Nest weather API."""
        if not self._session:
            raise RuntimeError("Weather service not initialized")

        url = NEST_WEATHER_URL
        if query_string:
            url = f"{url}?{query_string}"

        logger.debug(f"Fetching weather from: {url}")

        try:
            async with self._session.get(url) as response:
                if response.status == 200:
                    result: dict[str, Any] = await response.json()
                    return result

                logger.warning(f"Weather API returned status {response.status} for URL: {url}")
                return None
        except aiohttp.ClientError as e:
            logger.error(f"Weather API request failed: {e}")
            return None
