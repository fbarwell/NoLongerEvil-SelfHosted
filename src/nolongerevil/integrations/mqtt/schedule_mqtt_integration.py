"""MQTT integration extensions for target and Nest schedule history/forecast."""

from __future__ import annotations

import asyncio
import contextlib
import json
from typing import Any

import aiomqtt

from nolongerevil.config import settings
from nolongerevil.integrations.mqtt.mqtt_integration import MqttIntegration as BaseMqttIntegration
from nolongerevil.integrations.mqtt.schedule import build_schedule_snapshot
from nolongerevil.integrations.mqtt.topic_builder import parse_object_key
from nolongerevil.lib.logger import get_logger
from nolongerevil.lib.types import DeviceStateChange

logger = get_logger(__name__)

SCHEDULE_PUBLISH_INTERVAL_SECONDS = 60
SCHEDULE_FORECAST_HOURS = 24


def _temperature_sensor_payload(
    serial: str,
    topic_prefix: str,
    *,
    suffix: str,
    name: str,
    state_topic_suffix: str,
) -> dict[str, Any]:
    """Build a recorder-friendly Home Assistant temperature sensor."""
    return {
        "unique_id": f"nolongerevil_{serial}_{suffix}",
        "name": name,
        "default_entity_id": f"sensor.nest_{serial}_{suffix}",
        "device": {"identifiers": [f"nolongerevil_{serial}"]},
        "state_topic": f"{topic_prefix}/{serial}/ha/{state_topic_suffix}",
        "unit_of_measurement": "°C",
        "device_class": "temperature",
        "availability": {
            "topic": f"{topic_prefix}/{serial}/availability",
            "payload_available": "online",
            "payload_not_available": "offline",
        },
        "qos": 0,
    }


def build_actual_target_temperature_discovery(
    serial: str,
    topic_prefix: str,
) -> dict[str, Any]:
    """Build discovery for the actual thermostat target history sensor."""
    return _temperature_sensor_payload(
        serial,
        topic_prefix,
        suffix="target_temperature",
        name="Target Temperature",
        state_topic_suffix="actual_target_temperature",
    )


def build_schedule_temperature_discovery(
    serial: str,
    topic_prefix: str,
) -> dict[str, Any]:
    """Build discovery for scheduled temperature history plus forecast attributes."""
    payload = _temperature_sensor_payload(
        serial,
        topic_prefix,
        suffix="schedule_temperature",
        name="Schedule Temperature",
        state_topic_suffix="schedule_temperature",
    )
    payload["json_attributes_topic"] = (
        f"{topic_prefix}/{serial}/ha/schedule_temperature/attributes"
    )
    return payload


class ScheduleMqttIntegration(BaseMqttIntegration):
    """Add HA target-history and schedule-history/forecast entities to MQTT."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._schedule_publish_task: asyncio.Task[None] | None = None

    async def initialize(self) -> None:
        """Initialize MQTT and start the periodic schedule publisher."""
        await super().initialize()
        self._schedule_publish_task = asyncio.create_task(self._schedule_publish_loop())

    async def shutdown(self) -> None:
        """Stop the periodic schedule publisher and shut down MQTT."""
        if self._schedule_publish_task:
            self._schedule_publish_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._schedule_publish_task
            self._schedule_publish_task = None
        await super().shutdown()

    async def _publish_discovery(self, client: aiomqtt.Client, serial: str) -> None:
        """Publish base discovery plus the two history-oriented sensors."""
        await super()._publish_discovery(client, serial)

        discovery_configs = (
            (
                f"{self._discovery_prefix}/sensor/nest_{serial}/target_temperature/config",
                build_actual_target_temperature_discovery(serial, self._topic_prefix),
            ),
            (
                f"{self._discovery_prefix}/sensor/nest_{serial}/schedule_temperature/config",
                build_schedule_temperature_discovery(serial, self._topic_prefix),
            ),
        )

        for topic, payload in discovery_configs:
            await client.publish(topic, json.dumps(payload), retain=True)

    async def _remove_discovery(self, client: aiomqtt.Client, serial: str) -> None:
        """Remove base discovery plus schedule-specific discovery topics."""
        await super()._remove_discovery(client, serial)
        await client.publish(
            f"{self._discovery_prefix}/sensor/nest_{serial}/target_temperature/config",
            "",
            retain=True,
        )
        await client.publish(
            f"{self._discovery_prefix}/sensor/nest_{serial}/schedule_temperature/config",
            "",
            retain=True,
        )

    async def on_device_state_change(self, change: DeviceStateChange) -> None:
        """Publish schedule bucket changes that the base integration ignores."""
        object_type, _ = parse_object_key(change.object_key)
        if object_type != "schedule":
            await super().on_device_state_change(change)
            return

        if not self._connected or not self._active_client or not self._ha_discovery:
            return

        try:
            await self._publish_schedule_state(self._active_client, change.serial)
        except Exception as exc:
            logger.error(f"Failed to publish schedule state change: {exc}")

    async def _publish_ha_state(self, client: aiomqtt.Client, serial: str) -> None:
        """Publish normal HA state plus actual target and scheduled target."""
        await super()._publish_ha_state(client, serial)
        await self._publish_actual_target_state(client, serial)
        await self._publish_schedule_state(client, serial)

    async def _publish_actual_target_state(self, client: aiomqtt.Client, serial: str) -> None:
        """Publish the target the thermostat is actually following right now."""
        shared_obj = self._state_service.get_object(serial, f"shared.{serial}")
        if not shared_obj:
            return

        shared_values = shared_obj.value or {}
        mode = str(shared_values.get("target_temperature_type") or "").upper()
        target = shared_values.get("target_temperature")
        topic = f"{self._topic_prefix}/{serial}/ha/actual_target_temperature"

        if mode in {"HEAT", "COOL"} and target is not None:
            try:
                await client.publish(topic, str(float(target)), retain=True)
                return
            except (TypeError, ValueError):
                pass

        # A single target is not meaningful in RANGE/heat-cool or missing state.
        await client.publish(topic, "", retain=True)

    def _get_schedule_time_zone(self, serial: str) -> str:
        """Resolve schedule timezone from NLE config, then structure state."""
        configured = settings.time_zone.strip()
        if configured:
            return configured

        structure_values = self._get_structure_values(serial) or {}
        structure_tz = structure_values.get("time_zone")
        return str(structure_tz).strip() if structure_tz else ""

    async def _publish_schedule_state(self, client: aiomqtt.Client, serial: str) -> None:
        """Publish current scheduled target and normalized future transitions."""
        state_topic = f"{self._topic_prefix}/{serial}/ha/schedule_temperature"
        attrs_topic = f"{state_topic}/attributes"
        schedule_obj = self._state_service.get_object(serial, f"schedule.{serial}")
        time_zone = self._get_schedule_time_zone(serial)

        if not schedule_obj or not time_zone:
            return

        snapshot = build_schedule_snapshot(
            schedule_obj.value or {},
            time_zone,
            horizon_hours=SCHEDULE_FORECAST_HOURS,
        )
        if snapshot is None:
            # RANGE/heat-cool is intentionally unsupported by this first
            # single-temperature schedule sensor.  Clear stale retained state.
            await client.publish(attrs_topic, "{}", retain=True)
            await client.publish(state_topic, "", retain=True)
            return

        attributes = {
            "schedule_mode": snapshot.mode,
            "time_zone": snapshot.time_zone,
            "forecast": snapshot.forecast,
        }

        # Publish attributes first so a changed state arrives with its new forecast ready.
        await client.publish(attrs_topic, json.dumps(attributes), retain=True)
        await client.publish(state_topic, str(snapshot.temperature), retain=True)

    async def _schedule_publish_loop(self) -> None:
        """Keep schedule history accurate even during manual overrides or Eco mode."""
        while self.enabled:
            try:
                await asyncio.sleep(SCHEDULE_PUBLISH_INTERVAL_SECONDS)
                if not self._connected or not self._active_client or not self._ha_discovery:
                    continue

                for serial in self._state_service.get_all_serials():
                    try:
                        await self._publish_schedule_state(self._active_client, serial)
                    except Exception as exc:
                        logger.error(f"Failed periodic schedule publish for {serial}: {exc}")
            except asyncio.CancelledError:
                break
