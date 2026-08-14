"""Tests for Home Assistant discovery of target/schedule sensors."""

from nolongerevil.integrations.mqtt.schedule_mqtt_integration import (
    build_actual_target_temperature_discovery,
    build_schedule_temperature_discovery,
)


def test_actual_target_sensor_is_recorder_friendly_temperature_sensor():
    payload = build_actual_target_temperature_discovery("ABC123", "nolongerevil")

    assert payload["default_entity_id"] == "sensor.nest_ABC123_target_temperature"
    assert payload["state_topic"] == "nolongerevil/ABC123/ha/actual_target_temperature"
    assert payload["device_class"] == "temperature"
    assert payload["unit_of_measurement"] == "°C"
    assert "state_class" not in payload


def test_schedule_sensor_has_forecast_attributes_topic():
    payload = build_schedule_temperature_discovery("ABC123", "nolongerevil")

    assert payload["default_entity_id"] == "sensor.nest_ABC123_schedule_temperature"
    assert payload["state_topic"] == "nolongerevil/ABC123/ha/schedule_temperature"
    assert payload["json_attributes_topic"] == (
        "nolongerevil/ABC123/ha/schedule_temperature/attributes"
    )
