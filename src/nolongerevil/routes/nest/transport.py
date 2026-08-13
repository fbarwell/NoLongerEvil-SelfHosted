"""Nest transport endpoint - device state management and subscriptions.

Two endpoints:
- POST /subscribe: Device sends bucket revisions, receives updates via chunked
  long-poll. Also accepts inline state updates (value with rev/ts = 0).
- POST /put: Device sends state deltas. Server merges into stored buckets and
  returns the merged result. Supports conditional writes (if_object_revision).

Subscribe Flow (Chunked Mode):
1. Receive POST /subscribe with client's bucket revisions (and optional inline
   state updates when value provided with rev/ts = 0)
2. Compare timestamps against server state (timestamp is sole authority)
3. Inject user + structure buckets for paired devices (completes pairing)
4. Send HTTP headers immediately with Transfer-Encoding: chunked
5. Device receives headers → becomes eligible to sleep immediately
6. Server either:
   - Sends JSON body immediately if server has newer data
   - Holds connection open, waiting for server-side data to push
7. When server has data to push: send body chunk, device wakes via WoWLAN.
   Server then holds up to 3s for additional data before closing (inter-chunk
   batching), since the device resets its 5s closing timer on each chunk.
8. Device processes data, resubscribes

PUT Flow:
1. Receive POST /put with object deltas (partial bucket updates)
2. Merge each delta into existing server state
3. Only bump revision/timestamp when values actually changed (prevents
   spurious full-bucket pushes on next subscribe)
4. Return merged state to device. No subscribe notification is sent —
   the PUT response is the only path back to the device.

Key timing (configurable):
- suspend_time_max: Device's safety-net wake timer (default 300s). If the
  server hasn't closed the connection by this time, the device wakes anyway.
- connection_hold_timeout: Server closes the connection after this many
  seconds (default: suspend_time_max - 10). This is the PRIMARY mechanism
  that drives the subscribe cycle. Must be shorter than suspend_time_max
  and must not exceed ~350s (WiFi keepalive probe timeout constraint).

IMPORTANT: Tickles (empty responses) are NOT used for normal operation.
Tickles are for administrative use only (server shutdown, load balancer
migration). On timeout, the connection is closed without sending a body.

Protocol compliance notes:
- Uses Transfer-Encoding: chunked
- Supports both request formats: objects array and named bucket fields
- Implements X-nl-defer-device-window for batching rapid dial changes
- Implements X-nl-disable-defer-window when pushing temperature changes
"""

import asyncio
import json
import time
from datetime import datetime
from typing import Any

from aiohttp import web

from nolongerevil.config.environment import settings
from nolongerevil.lib.logger import get_logger
from nolongerevil.lib.serial_parser import extract_serial_from_request, extract_weave_device_id
from nolongerevil.lib.types import DeviceObject
from nolongerevil.services.device_availability import DeviceAvailability
from nolongerevil.services.device_state_service import DeviceStateService
from nolongerevil.services.sqlmodel_service import SQLModelService
from nolongerevil.services.subscription_manager import SubscriptionManager
from nolongerevil.utils.fan_timer import preserve_fan_timer_state
from nolongerevil.utils.structure_assignment import assign_structure_id, derive_structure_id
from nolongerevil.utils.bucket_key import canonical_object_key

logger = get_logger(__name__)

# Devices that have received the structure bucket this server session.
# On first connect after server/device restart, we force-send the structure
# bucket even if timestamps match, because the device's internal mode may
# have reset while the cached timestamp persists in flash.
_structure_sent: set[str] = set()


# ============================================================================
# Legacy Gen2 / v3 client-view tracking
#
# Gen2 firmware 4.3.3 subscribes using only bucket names:
#
#     {"keys": [{"key": "device.SERIAL"}, ...]}
#
# Modern NLE subscriptions also need the revision and timestamp that the
# thermostat already knows for each bucket.
#
# IMPORTANT:
# This tracks what WE HAVE ACTUALLY TOLD THE THERMOSTAT, not simply whatever
# the server currently has in its database.
#
# Example:
#   1. We tell Nest shared.X is revision 20.
#   2. Home Assistant changes shared.X, making the server revision 21.
#   3. Nest subscribes.
#
# Nest still knows revision 20, so we must say "client has revision 20".
# If we incorrectly used the current server value (21), we would hide the
# pending update from the thermostat.
#
# Structure:
#   serial -> object_key -> (object_revision, object_timestamp)
# ============================================================================
_legacy_v3_client_view: dict[str, dict[str, tuple[int, int]]] = {}


def remember_legacy_v3_client_view(
    serial: str,
    object_key: str,
    object_revision: int,
    object_timestamp: int,
) -> None:
    """Remember the newest bucket revision/timestamp actually sent to Gen2."""
    device_view = _legacy_v3_client_view.setdefault(serial, {})

    previous = device_view.get(object_key)
    if previous is None:
        device_view[object_key] = (object_revision, object_timestamp)
        return

    previous_revision, previous_timestamp = previous

    # Never move our memory backwards if responses arrive out of order.
    if (
        object_revision > previous_revision
        or (
            object_revision == previous_revision
            and object_timestamp > previous_timestamp
        )
    ):
        device_view[object_key] = (object_revision, object_timestamp)



# After sending the first chunk on a subscribe connection, wait this long for
# additional data before closing.  Must be under the device's 5-second
# inter-chunk timeout so the connection never idles out on the device side.
INTER_CHUNK_BATCH_TIMEOUT = 3.0


def parse_object_key(object_key: str) -> tuple[str, str]:
    """Parse an object key into type and serial."""
    parts = object_key.split(".", 1)
    if len(parts) == 2:
        return parts[0], parts[1]
    return object_key, ""


# Known bucket types from Nest protocol
KNOWN_BUCKET_TYPES = {
    "device",
    "shared",
    "structure",
    "schedule",
    "custom_schedule",
    "user",
    "topaz",
    "demand_response",
    "demand_response_event",
    "where",
    "kryptonite",
    "diagnostics",
    "device_alert_dialog",
    "servicegroup",
    "link",
    "message",
    "tuneups",
    "utility",
    "diamond_sensor_config",
    "diamond_sensor_event",
    "rate_plan",
    "tou",
    "demand_charge",
    "demand_charge_event",
    "hvac_partner",
    "rcs_settings",
    "cloud_algo",
    "occupancy",
}


def parse_subscribe_body(body: dict[str, Any]) -> tuple[str, bool, list[dict[str, Any]]]:
    """Parse subscribe request body supporting both formats.

    Format 1 (named bucket fields):
    {
        "chunked": true,
        "session": "session_id",
        "device": {"object_key": "device.SERIAL", "object_revision": 123, ...},
        "shared": {"object_key": "shared.SERIAL", ...}
    }

    Format 2 (objects array - alternate):
    {
        "chunked": true,
        "session": "session_id",
        "objects": [{"object_key": "device.SERIAL", ...}, ...]
    }

    Returns:
        Tuple of (session, chunked, objects_list)
    """
    session = body.get("session", "")
    chunked = body.get("chunked", False)

    # Check for objects array first
    if "objects" in body and isinstance(body["objects"], list):
        return session, chunked, body["objects"]

    # Parse named bucket fields
    objects: list[dict[str, Any]] = []
    for key, value in body.items():
        if key in KNOWN_BUCKET_TYPES and isinstance(value, dict):
            # This is a bucket field
            if "object_key" in value:
                objects.append(value)
            else:
                # Bucket field without object_key - skip or log
                logger.debug(f"Bucket field '{key}' missing object_key, skipping")

    return session, chunked, objects


def parse_put_body(body: dict[str, Any]) -> tuple[str, list[dict[str, Any]]]:
    """Parse PUT request body supporting both formats.

    Format 1 (objects array):
    {"session": "...", "objects": [{"object_key": "...", "value": {...}}]}

    Format 2 (bucket-keyed - per spec):
    {"session": "...", "shared.SERIAL": {"object_key": "...", "target_temperature": 21.5}}

    In bucket-keyed format, data fields are inline with metadata (object_key,
    base_object_revision, if_object_revision). We extract inline fields into
    a value dict.

    Returns:
        Tuple of (session, objects_list)
    """
    session = body.get("session", "")

    # Check for objects array first
    if "objects" in body and isinstance(body["objects"], list):
        return session, body["objects"]

    # ============================================================================
    # Legacy Gen2 / v3 PUT compatibility
    #
    # Gen2 firmware 4.3.3 sends state grouped by bucket name instead of using
    # the newer "objects" array:
    #
    # {
    #     "device":   {"SERIAL": {...}},
    #     "shared":   {"SERIAL": {...}},
    #     "schedule": {"SERIAL": {...}}
    # }
    #
    # Internally, SelfHosted uses the modern DeviceObject / objects[] format.
    # Convert the old wire format here at the HTTP boundary so the rest of the
    # server does not need to care which thermostat protocol version sent it.
    # ============================================================================
    legacy_v3_buckets = ("device", "shared", "schedule")

    if any(isinstance(body.get(bucket), dict) for bucket in legacy_v3_buckets):
        objects: list[dict[str, Any]] = []

        for bucket_name in legacy_v3_buckets:
            bucket = body.get(bucket_name)
            if not isinstance(bucket, dict):
                continue

            for device_serial, value in bucket.items():
                if isinstance(value, dict):
                    objects.append(
                        {
                            "object_key": f"{bucket_name}.{device_serial}",
                            "value": value,
                        }
                    )

        if objects:
            logger.info(f"Converted legacy v3 PUT format to {len(objects)} objects")
            return session, objects


    # Parse bucket-keyed format
    objects: list[dict[str, Any]] = []
    metadata_fields = {"object_key", "base_object_revision", "if_object_revision"}

    for key, value in body.items():
        if key == "session":
            continue
        # Keys like "shared.SERIAL" or "device.SERIAL"
        if isinstance(value, dict) and "object_key" in value:
            # Extract inline fields into value dict (excluding metadata)
            inline_value = {k: v for k, v in value.items() if k not in metadata_fields}
            objects.append(
                {
                    "object_key": value["object_key"],
                    "base_object_revision": value.get("base_object_revision"),
                    "if_object_revision": value.get("if_object_revision"),
                    "value": inline_value if inline_value else None,
                }
            )

    return session, objects


def format_object_for_response(obj: DeviceObject, include_value: bool = True) -> dict[str, Any]:
    """Format a device object for JSON response.

    IMPORTANT: Field order matters! object_revision and object_timestamp MUST
    appear before object_key in the JSON, or the device may not apply them correctly.
    """
    result: dict[str, Any] = {
        "object_revision": obj.object_revision,
        "object_timestamp": obj.object_timestamp,
        "object_key": obj.object_key,
    }
    if obj.updated_at:
        result["updatedAt"] = int(obj.updated_at.timestamp() * 1000)
    if include_value:
        result["value"] = obj.value
    return result


async def handle_transport_get(request: web.Request) -> web.Response:
    """Handle GET /nest/transport/device/{serial} - list device objects.

    Also handles legacy paths like /nest/transport/v7/device/device.{serial}
    """
    # Try to get serial from match_info first
    serial = request.match_info.get("serial")

    # If not found, try to extract from the path (legacy paths)
    if not serial:
        # Check for pattern like /device/device.{serial} in path
        path = request.path
        if "/device/" in path:
            # Extract everything after /device/
            device_part = path.split("/device/")[-1]
            # Remove "device." prefix if present
            serial = device_part[7:] if device_part.startswith("device.") else device_part

    # Also try extracting from request headers/body
    if not serial:
        serial = extract_serial_from_request(request)

    if not serial:
        return web.json_response({"error": "Serial required"}, status=400)

    # Gen2 firmware may send:
    #
    #     device.SERIAL ._sync ._sync
    #
    # after parsing old-style sync responses.  Resolve that damaged identifier
    # back to the real thermostat serial before doing any database lookup.
    serial = canonical_object_key(serial)

    state_service: DeviceStateService = request.app["state_service"]

    # Ensure device alert dialog exists (matches TypeScript behavior)
    await state_service.storage.ensure_device_alert_dialog(serial)

    objects = state_service.get_objects_by_serial(serial)

    # Return only metadata, not values
    response_objects = [
        {
            "object_revision": obj.object_revision,
            "object_timestamp": obj.object_timestamp,
            "object_key": obj.object_key,
        }
        for obj in objects
    ]

    # ============================================================================
    # Legacy Gen2 / v3: remember what this GET is about to tell the thermostat.
    #
    # The Gen2 uses this GET during startup/reconnect to learn the server's current
    # revision/timestamp for each bucket. Its later {"keys": [...]} subscribe does
    # NOT repeat those numbers, so we have to remember them on its behalf.
    #
    # Only do this for the old /v3/ transport path. Modern clients provide their
    # own revision/timestamp information when subscribing and do not need this
    # compatibility state.
    # ============================================================================
    if "/v3/" in request.path:
        for response_obj in response_objects:
            remember_legacy_v3_client_view(
                serial=serial,
                object_key=response_obj["object_key"],
                object_revision=response_obj["object_revision"],
                object_timestamp=response_obj["object_timestamp"],
            )

        logger.info(
            f"Legacy v3 GET: remembered client view for "
            f"{len(response_objects)} object(s) for {serial}"
        )

    return web.json_response(
        {"objects": response_objects},
        headers=_make_response_headers(),
    )


def _make_response_headers(
    include_disable_defer: bool = False,
) -> dict[str, str]:
    """Create standard response headers for Nest protocol.

    Args:
        include_disable_defer: If True, include X-nl-disable-defer-window header.
                               Use when pushing temperature/mode changes to get
                               immediate device confirmation.
    """
    headers = {
        "X-nl-service-timestamp": str(int(time.time() * 1000)),
        "X-nl-suspend-time-max": str(settings.suspend_time_max),
        "X-nl-defer-device-window": str(settings.defer_device_window),
    }

    if include_disable_defer:
        headers["X-nl-disable-defer-window"] = str(settings.disable_defer_window)

    return headers


def _contains_temperature_fields(objects: list[DeviceObject]) -> bool:
    """Check if any objects contain temperature-related fields.

    Used to determine if X-nl-disable-defer-window should be sent,
    which triggers immediate device confirmation instead of waiting
    for the defer_device_window delay.
    """
    temp_fields = {
        "target_temperature",
        "target_temperature_high",
        "target_temperature_low",
        "target_temperature_type",
        "hvac_mode",
    }
    return any(obj.value and any(field in obj.value for field in temp_fields) for obj in objects)


def _skv_push_headers(obj: DeviceObject) -> dict[str, str]:
    """Build the headers required for a Gen2/v3 subscribe push.

    Firmware 4.3.3 does not identify a pushed bucket using the modern
    {"objects": [...]} response body.

    Instead, its subscribe parser reads the bucket identity and sync metadata
    from three HTTP headers, then treats the response body itself as the raw
    bucket value.

    Only one bucket can therefore be pushed per v3 response.
    """
    return {
        "X-nl-skv-key": obj.object_key,
        "X-nl-skv-version": str(obj.object_revision),
        "X-nl-skv-timestamp": str(obj.object_timestamp),
    }


async def handle_transport_subscribe(request: web.Request) -> web.StreamResponse:
    """Handle POST /nest/transport - subscribe to device updates.

    This is the main Nest protocol endpoint. It handles:
    1. Device sending inline state updates (when value provided with rev/ts = 0)
    2. Device subscribing to updates (long-poll with chunked response)
    3. Server responding with outdated objects if server timestamp is newer
    4. Injecting user/structure buckets for paired devices

    Chunked Response Flow:
    1. Send headers with Transfer-Encoding: chunked immediately
    2. Device can sleep after receiving headers
    3. Server holds connection, waiting for push data or timeout
    4. On data: send chunk, then batch additional data for up to 3s
    5. On timeout: close connection without sending body (no tickle)
    """
    serial = extract_serial_from_request(request)
    if not serial:
        return web.json_response({"error": "Device serial required"}, status=400)

    try:
        body = await request.json()
    except json.JSONDecodeError:
        return web.json_response({"error": "Invalid JSON"}, status=400)


    # ============================================================================
    # Legacy Gen2 / v3 subscribe compatibility
    #
    # Gen2 firmware 4.3.3 subscribes using:
    #
    #     {
    #         "keys": [
    #             {"key": "device.SERIAL"},
    #             {"key": "shared.SERIAL"},
    #             {"key": "schedule.SERIAL"}
    #         ]
    #     }
    #
    # Modern SelfHosted expects:
    #
    #     {
    #         "chunked": true,
    #         "objects": [
    #             {
    #                 "object_key": "device.SERIAL",
    #                 "object_revision": N,
    #                 "object_timestamp": T
    #             },
    #             ...
    #         ]
    #     }
    #
    # The old request does not include revision/timestamp metadata, so recover
    # those values from our client-view notebook.  These are the versions we
    # actually told the thermostat about in earlier GET/PUT responses.
    # ============================================================================
    legacy_v3_subscribe = isinstance(body.get("keys"), list)

    if legacy_v3_subscribe:
        device_view = _legacy_v3_client_view.get(serial, {})
        objects: list[dict[str, Any]] = []

        for key_entry in body["keys"]:
            if not isinstance(key_entry, dict):
                continue

            object_key = key_entry.get("key")
            if not isinstance(object_key, str):
                continue

            # Gen2 may echo a corrupted key such as:
            #     device.SERIAL ._sync ._sync
            # Normalize it before using it for subscription state lookup.
            object_key = canonical_object_key(object_key)

            object_revision, object_timestamp = device_view.get(
                object_key,
                (0, 0),
            )

            objects.append(
                {
                    "object_key": object_key,
                    "object_revision": object_revision,
                    "object_timestamp": object_timestamp,
                }
            )

        # The Gen2's old wire format does not say "chunked", but this request
        # represents the same long-poll behavior as modern chunked subscriptions.
        chunked = True

        # Gen2 supplies its session identifier in the HTTP header rather than
        # inside the JSON body.
        session = request.headers.get("X-nl-session-id", "")

        logger.info(
            f"Legacy v3 subscribe: translated {len(body['keys'])} key(s) "
            f"into {len(objects)} modern subscription object(s) for {serial}"
        )

    else:
        # Normal modern NLE clients already speak the objects[] subscription
        # dialect, so leave their existing parsing behavior untouched.
        session, chunked, objects = parse_subscribe_body(body)

    if not session:
        session = f"session_{serial}_{int(time.time() * 1000)}"
    weave_device_id = extract_weave_device_id(request)

    # Log device-reported wake duration (X-nl-longest-wake is device-to-server only)
    longest_wake = request.headers.get("X-nl-longest-wake")
    if longest_wake:
        logger.debug(f"Device {serial} reported longest-wake: {longest_wake}s")

    logger.debug(
        f"Subscribe from {serial}: chunked={chunked}, {len(objects)} objects, session={session}, "
        f"suspend_max={settings.suspend_time_max}s, connection_hold={settings.connection_hold_timeout}s"
    )
    for obj in objects:  # Log all objects
        logger.debug(
            f"  Object: key={obj.get('object_key')} rev={obj.get('object_revision')} ts={obj.get('object_timestamp')}"
        )

    if not isinstance(objects, list):
        return web.Response(text="Invalid request: objects array required", status=400)

    state_service: DeviceStateService = request.app["state_service"]
    subscription_manager: SubscriptionManager = request.app["subscription_manager"]

    response_objects: list[DeviceObject] = []
    # Track which client objects we processed (those with valid object_key)
    processed_client_objects: list[dict[str, Any]] = []

    # Process each object from the device
    for client_obj in objects:
        object_key = client_obj.get("object_key")
        if not object_key:
            continue

        processed_client_objects.append(client_obj)
        object_revision = client_obj.get("object_revision", 0)
        object_timestamp = client_obj.get("object_timestamp", 0)
        value = client_obj.get("value")

        # Get current server state
        server_obj = state_service.get_object(serial, object_key)

        # Check if this is an UPDATE from the device
        # (has value, and revision/timestamp are 0 or not provided)
        is_update = (
            value is not None
            and (object_revision == 0 or object_revision is None)
            and (object_timestamp == 0 or object_timestamp is None)
        )

        # Special case: target_change_pending is transient - device clears it after acknowledging
        # Always accept target_change_pending:false from device to avoid update loops
        if (
            value is not None
            and object_key.startswith("shared.")
            and value.get("target_change_pending") is False
            and server_obj
            and server_obj.value.get("target_change_pending") is True
        ):
            logger.debug(f"Device cleared target_change_pending for {object_key}")
            updated_value = {**server_obj.value, "target_change_pending": False}
            await state_service.upsert_object(
                DeviceObject(
                    serial=serial,
                    object_key=object_key,
                    object_revision=server_obj.object_revision,
                    object_timestamp=server_obj.object_timestamp,
                    value=updated_value,
                    updated_at=datetime.now(),
                )
            )
            # Update server_obj reference for later use
            server_obj = state_service.get_object(serial, object_key)

        if is_update:
            # Device is sending us an update
            existing_value = server_obj.value if server_obj else {}
            merged_value = {**existing_value, **(value or {})}

            # Store weave_device_id if provided
            if weave_device_id:
                merged_value["weave_device_id"] = weave_device_id

            # Apply object-type specific logic
            if object_key == f"device.{serial}":
                # Preserve fan timer state for device objects
                merged_value = preserve_fan_timer_state(existing_value, merged_value, serial)

                # Auto-assign structure_id based on device owner if needed
                from nolongerevil.utils.structure_assignment import needs_structure_id

                if needs_structure_id(merged_value):
                    device_owner = await state_service.storage.get_device_owner(serial)
                    if device_owner:
                        result = assign_structure_id(merged_value, device_owner.user_id, serial)
                        if result.get("assigned"):
                            await state_service.storage.update_user_away_status(
                                device_owner.user_id
                            )
                            await state_service.storage.sync_user_weather_from_device(
                                device_owner.user_id
                            )

                # Sync user state when away or postal_code changes
                if value and ("away" in value or "postal_code" in value):
                    device_owner = await state_service.storage.get_device_owner(serial)
                    if device_owner:
                        await state_service.storage.update_user_away_status(device_owner.user_id)
                        await state_service.storage.sync_user_weather_from_device(
                            device_owner.user_id
                        )

            # Check if values actually changed
            values_equal = server_obj and _values_equal(server_obj.value, merged_value)
            new_revision = (
                (server_obj.object_revision if server_obj else 0)
                if values_equal
                else (server_obj.object_revision if server_obj else 0) + 1
            )
            new_timestamp = int(time.time() * 1000)

            # Save the update
            server_obj = await state_service.upsert_object(
                DeviceObject(
                    serial=serial,
                    object_key=object_key,
                    object_revision=new_revision,
                    object_timestamp=new_timestamp,
                    value=merged_value,
                    updated_at=datetime.now(),
                )
            )

        # Build response object
        if server_obj:
            response_objects.append(server_obj)
        else:
            # No server state yet - create placeholder
            response_objects.append(
                DeviceObject(
                    serial=serial,
                    object_key=object_key,
                    object_revision=0,
                    object_timestamp=0,
                    value={},
                    updated_at=datetime.now(),
                )
            )

    # Find outdated objects (server has newer data than client)
    # Per rev/ts spec: timestamp is sole authority
    outdated_objects: list[DeviceObject] = []
    objects_to_merge: list[tuple[dict[str, Any], DeviceObject]] = []

    for i, client_obj in enumerate(processed_client_objects):
        response_obj = response_objects[i]
        client_timestamp = client_obj.get("object_timestamp", 0)
        object_key = client_obj.get("object_key", "")

        # Use timestamp-only comparison (no revision tiebreaker)
        server_newer = _is_server_newer(
            response_obj.object_timestamp,
            client_timestamp,
        )

        if server_newer:
            # Server has newer data - send our data to device
            outdated_objects.append(response_obj)
        elif client_timestamp > response_obj.object_timestamp:
            # Client has newer data (timestamp only, no revision tiebreaker)
            # Equal timestamps = already synced, no merge needed
            objects_to_merge.append((client_obj, response_obj))

    # Merge client updates that are newer than server
    for client_obj, server_obj in objects_to_merge:
        object_key = client_obj.get("object_key")
        client_value = client_obj.get("value")
        if client_value and object_key:
            merged_value = {**server_obj.value, **client_value}
            await state_service.upsert_object(
                DeviceObject(
                    serial=serial,
                    object_key=object_key,
                    object_revision=client_obj.get("object_revision", 0),
                    object_timestamp=client_obj.get("object_timestamp", 0),
                    value=merged_value,
                    updated_at=datetime.now(),
                )
            )

    # Include user + structure buckets for paired devices.
    # The user bucket's "name" field completes pairing on the device.
    # The structure bucket alone is not sufficient — the device requires
    # the user bucket first.
    storage: SQLModelService | None = request.app.get("storage")
    if storage:
        owner = await storage.get_device_owner(serial)
        if owner:
            now_ts = int(time.time() * 1000)

            # User bucket — triggers pairing completion via "name" field.
            # Only send if device doesn't already have the latest version.
            user_key = f"user.{owner.user_id}"
            has_user_in_outdated = any(obj.object_key == user_key for obj in outdated_objects)
            if not has_user_in_outdated:
                user_obj = state_service.get_object(serial, user_key)
                if not user_obj:
                    user_obj = DeviceObject(
                        serial=serial,
                        object_key=user_key,
                        object_revision=1,
                        object_timestamp=now_ts,
                        value={"name": owner.user_id},
                        updated_at=datetime.now(),
                    )
                    await state_service.upsert_object(user_obj)
                    logger.info(f"Created user bucket {user_key} for paired device {serial}")

                # Check if device already has this version (matching timestamp)
                client_user = next(
                    (o for o in processed_client_objects if o.get("object_key") == user_key),
                    None,
                )
                client_ts = client_user.get("object_timestamp", 0) if client_user else 0

                if client_ts < user_obj.object_timestamp:
                    outdated_objects.append(user_obj)
                    logger.debug(f"Including user bucket {user_key} for paired device {serial}")

            # Structure bucket — establishes device-home association
            structure_id = derive_structure_id(owner.user_id)
            structure_key = f"structure.{structure_id}"
            has_structure = any(obj.object_key == structure_key for obj in outdated_objects)
            if not has_structure:
                structure_obj = state_service.get_object(serial, structure_key)
                if not structure_obj:
                    structure_obj = DeviceObject(
                        serial=serial,
                        object_key=structure_key,
                        object_revision=1,
                        object_timestamp=now_ts,
                        value={
                            "name": "Home",
                            "devices": [serial],
                        },
                        updated_at=datetime.now(),
                    )
                    await state_service.upsert_object(structure_obj)
                    logger.info(
                        f"Created structure bucket {structure_key} for paired device {serial}"
                    )

                # Check if device already has this version
                client_structure = next(
                    (o for o in processed_client_objects if o.get("object_key") == structure_key),
                    None,
                )

                # Gen2/v3 does not list structure.* in its subscribe request.
                #
                # Do NOT manufacture a structure push when the client never asked for that
                # bucket. Doing so turns every otherwise-idle v3 subscribe into an immediate
                # response and can recreate the reconnect loop we just eliminated.
                if client_structure is not None:
                    client_struct_ts = client_structure.get("object_timestamp", 0)
                    first_time = serial not in _structure_sent

                    if client_struct_ts < structure_obj.object_timestamp or first_time:
                        _structure_sent.add(serial)
                        outdated_objects.append(structure_obj)
                        logger.debug(
                            f"Including default structure bucket for unclaimed device {serial}"
                            f"{' (first connect)' if first_time else ''}"
                        )

    # Include default structure bucket for unclaimed devices (enables away mode)
    if storage:
        owner = await storage.get_device_owner(serial) if storage else None
        if not owner:
            structure_key = "structure.default"
            has_structure = any(obj.object_key == structure_key for obj in outdated_objects)
            if not has_structure:
                structure_obj = state_service.get_object(serial, structure_key)
                if structure_obj:
                    client_structure = next(
                        (
                            o
                            for o in processed_client_objects
                            if o.get("object_key") == structure_key
                        ),
                        None,
                    )
                    client_struct_ts = (
                        client_structure.get("object_timestamp", 0) if client_structure else 0
                    )
                    first_time = serial not in _structure_sent
                    if client_struct_ts < structure_obj.object_timestamp or first_time:
                        _structure_sent.add(serial)
                        outdated_objects.append(structure_obj)
                        logger.debug(
                            f"Including default structure bucket for unclaimed device {serial}"
                            f"{' (first connect)' if first_time else ''}"
                        )

    # =========================================================================
    # Response handling - chunked vs non-chunked mode
    # =========================================================================
    # Chunked vs non-chunked:
    # - Chunked: Send headers immediately, device can sleep, then send body
    # - Non-chunked: Must send body within 7 seconds or device times out
    # =========================================================================

    if not chunked:
        # Non-chunked mode - respond immediately (7s timeout on device side)
        if outdated_objects:
            formatted_objs = [format_object_for_response(obj) for obj in outdated_objects]
            return web.json_response(
                {"objects": formatted_objs},
                headers=_make_response_headers(),
            )
        return web.json_response(
            {"objects": []},
            headers=_make_response_headers(),
        )

    # =========================================================================
    # Chunked mode
    # =========================================================================
    # 1. Send headers with Transfer-Encoding: chunked immediately
    # 2. Device receives headers → becomes eligible to sleep
    # 3. If updates available: send body immediately, close connection
    # 4. If no updates: hold connection, wait for push data or timeout
    # 5. On data: send chunk, batch additional data for up to 3s, close
    # 6. On timeout: close connection without body (no tickle)
    # =========================================================================



    # =========================================================================
    # Legacy Gen2 / v3 SKV push
    #
    # Modern NLE can send multiple updated objects inside:
    #
    #     {"objects": [...]}
    #
    # Gen2 firmware 4.3.3 cannot. Its subscribe parser expects one bucket per
    # response, identified by X-nl-skv-* headers, with the bare bucket value
    # as the response body.
    #
    # These headers MUST be chosen before response.prepare(), because aiohttp
    # sends the HTTP headers at prepare() time.
    # =========================================================================
    is_v3 = request.match_info.get("version") == "v3"

    skv_push = (
        next((obj for obj in outdated_objects if obj.value), None)
        if is_v3
        else None
    )


    # Determine if we should disable defer window (pushing temp changes)
    # Must check BEFORE response.prepare() since headers are sent there
    include_disable_defer = bool(outdated_objects) and _contains_temperature_fields(
        outdated_objects
    )

    # Create chunked streaming response
    response_headers = {
        "Content-Type": "application/json",
        "Transfer-Encoding": "chunked",
        "X-nl-service-timestamp": str(int(time.time() * 1000)),
        "X-nl-suspend-time-max": str(settings.suspend_time_max),
        "X-nl-defer-device-window": str(settings.defer_device_window),
    }
    if include_disable_defer:
        response_headers["X-nl-disable-defer-window"] = str(settings.disable_defer_window)

    if skv_push is not None:
        response_headers.update(_skv_push_headers(skv_push))

    response = web.StreamResponse(status=200, headers=response_headers)

    # Send headers immediately - device can now sleep
    await response.prepare(request)
    logger.debug(
        f"Sent chunked headers to {serial}, device can now sleep "
        f"(disable_defer={include_disable_defer})"
    )

    # -------------------------------------------------------------------------
    # Gen2/v3 immediate push
    #
    # Bucket identity lives in the X-nl-skv-* headers we already sent above.
    # The body is ONLY the raw bucket value.
    #
    # Remember the exact version/timestamp sent so the next keys-only Gen2
    # subscribe knows that this particular bucket is already synchronized.
    # -------------------------------------------------------------------------
    if skv_push is not None:
        logger.info(
            f"Legacy v3 SKV push: {skv_push.object_key} "
            f"v{skv_push.object_revision} to {serial}"
        )

        remember_legacy_v3_client_view(
            serial=serial,
            object_key=skv_push.object_key,
            object_revision=skv_push.object_revision,
            object_timestamp=skv_push.object_timestamp,
        )

        await response.write(
            json.dumps(skv_push.value).encode("utf-8")
        )
        await response.write_eof()
        return response

    # Modern clients retain the normal {"objects": [...]} response format.
    if not is_v3 and outdated_objects:
        formatted_objs = [
            format_object_for_response(obj)
            for obj in outdated_objects
        ]

        logger.debug(
            f"Sending {len(outdated_objects)} outdated object(s) "
            f"immediately for {serial}"
        )

        body_data = json.dumps(
            {"objects": formatted_objs}
        ).encode("utf-8")

        await response.write(body_data)
        await response.write_eof()
        return response

    # No immediate updates - hold connection and wait for server-push
    subscription = await subscription_manager.add_long_poll_subscription(serial, session)

    if subscription is None:
        # Too many subscriptions - send empty response and close
        logger.warning(f"Too many subscriptions for {serial}")
        await response.write(json.dumps({"objects": []}).encode("utf-8"))
        await response.write_eof()
        return response

    logger.debug(
        f"Holding chunked connection for {serial} (subscription={subscription.id}, session={session}), "
        f"server closes at {settings.connection_hold_timeout:.0f}s (device safety-net timer at {settings.suspend_time_max}s)"
    )

    # Direct queue access - no lookup needed
    notify_queue = subscription.notify_queue
    data_sent = False
    changed_objects = None

    try:
        # Hold connection until data arrives, timeout, or device disconnects.
        # On timeout, close cleanly (no tickle) — the close itself wakes the
        # device via WoWLAN and triggers a resubscribe.
        try:
            changed_objects = await asyncio.wait_for(
                notify_queue.get(),
                timeout=settings.connection_hold_timeout,
            )

            # Gen2/v3 cannot accept a normal modern {"objects": [...]} push on
            # an already-open subscription.
            #
            # Its X-nl-skv-* bucket-identification headers had to be sent when
            # response.prepare() originally opened this connection, before we
            # knew which bucket would later change.
            #
            # So when new server-side data becomes available, close this
            # subscription instead. The Gen2 immediately resubscribes, and on
            # that fresh request we can send the changed bucket using the proper
            # SKV headers plus bare-value body.
            if is_v3:
                logger.info(
                    f"Subscription {subscription.id}: update ready for {serial}; "
                    "closing so Gen2 can resubscribe for SKV push"
                )

                # Do not buffer this modern-format notification for replay.
                # The server's newer timestamp will cause the changed bucket to
                # be detected again on the next subscribe.
                changed_objects = None

                try:
                    await response.write_eof()
                except (ConnectionResetError, ConnectionError):
                    pass

                return response

            # Real data arrived - send it to wake the device
            body_bytes = json.dumps({"objects": changed_objects}).encode("utf-8")
            await response.write(body_bytes)
            data_sent = True
            total_bytes = len(body_bytes)
            chunk_count = 1
            changed_objects = None  # written successfully, clear pending ref

            # Batch loop: hold the connection briefly for additional data.
            # The device resets its 5s closing timer on each chunk, so we can
            # safely wait up to INTER_CHUNK_BATCH_TIMEOUT (3s) between chunks.
            while True:
                try:
                    changed_objects = await asyncio.wait_for(
                        notify_queue.get(),
                        timeout=INTER_CHUNK_BATCH_TIMEOUT,
                    )
                    body_bytes = json.dumps({"objects": changed_objects}).encode("utf-8")
                    await response.write(body_bytes)
                    total_bytes += len(body_bytes)
                    chunk_count += 1
                    changed_objects = None
                except TimeoutError:
                    # No more data within batch window - done
                    break

            logger.info(
                f"Subscription {subscription.id}: sent {chunk_count} chunk(s), "
                f"{total_bytes} bytes total to {serial}"
            )

        except TimeoutError:
            # Server hold timeout expired — this is the normal path.
            # Closing the connection wakes the device via WoWLAN → resubscribe.
            # DO NOT send a tickle/empty body — just close cleanly.
            sub_count = subscription_manager.get_subscription_count(serial)
            if sub_count > 1:
                logger.info(
                    f"Subscription {subscription.id}: held dead connection for "
                    f"{settings.connection_hold_timeout:.0f}s — device already resubscribed"
                )
            else:
                logger.debug(
                    f"Subscription {subscription.id}: server hold timeout at "
                    f"{settings.connection_hold_timeout:.0f}s"
                )

    except (asyncio.CancelledError, ConnectionResetError, ConnectionError) as e:
        # Device disconnected (network change, reboot, or NAT timeout)
        logger.info(f"Subscription {subscription.id}: connection closed ({type(e).__name__}): {e}")
        # Buffer undelivered data so the next subscribe replays it
        if changed_objects is not None:
            await subscription_manager.store_pending_push(serial, changed_objects)

    finally:
        logger.debug(f"Removing subscription {subscription.id} for {serial}")
        await subscription_manager.remove_long_poll_subscription(subscription)

    # Only terminate chunked response if we actually sent data
    # Empty body (0\r\n\r\n) is a "tickle" that forces reconnect
    # On timeout, device has already resubscribed, so don't send tickle
    if data_sent:
        try:
            await response.write_eof()
            logger.debug(f"Subscription {subscription.id}: write_eof completed for {serial}")
        except (ConnectionResetError, ConnectionError) as e:
            logger.info(
                f"Subscription {subscription.id}: write_eof failed ({type(e).__name__}): {e}"
            )

    return response


async def handle_transport_put(request: web.Request) -> web.Response:
    """Handle POST /nest/transport/put - device state updates."""
    serial = extract_serial_from_request(request)
    if not serial:
        return web.json_response({"error": "Device serial required"}, status=400)

    try:
        body = await request.json()
    except json.JSONDecodeError:
        return web.json_response({"error": "Invalid JSON"}, status=400)

    # Legacy Gen2 v3 sends top-level device/shared buckets.
    # We use this flag to preserve the acknowledgement semantics
    # expected by older nlclient firmware.
    # Gen2/v3 uses named top-level buckets rather than an "objects" array.
    legacy_v3 = any(
        isinstance(body.get(bucket), dict)
        for bucket in ("device", "shared", "schedule")
    )

    # Parse body supporting both formats (objects array or bucket-keyed)
    _session, objects = parse_put_body(body)
    if not isinstance(objects, list):
        return web.Response(text="Invalid request: objects array required", status=400)

    # Strip any Gen2 firmware corruption suffix before storing or looking up
    # buckets.  Otherwise strings such as "device.SERIAL ._sync" would become
    # entirely new phantom objects in our database.
    for obj in objects:
        object_key = obj.get("object_key")

        if isinstance(object_key, str):
            obj["object_key"] = canonical_object_key(object_key)


    state_service: DeviceStateService = request.app["state_service"]
    subscription_manager: SubscriptionManager = request.app["subscription_manager"]

    weave_device_id = extract_weave_device_id(request)
    response_objects: list[dict[str, Any]] = []
    device_object_changed = False

    for client_obj in objects:
        object_key = client_obj.get("object_key")
        value = client_obj.get("value")

        if not object_key or not value:
            logger.warning(f"No value provided for {serial}/{object_key}")
            continue

        # Get existing state
        server_obj = state_service.get_object(serial, object_key)

        # Check conditional write (if_object_revision must match server's revision)
        if_rev = client_obj.get("if_object_revision")
        if if_rev is not None:
            server_rev = server_obj.object_revision if server_obj else 0
            if if_rev != server_rev:
                # CAS conflict: reject this bucket's write but keep processing
                # the rest.  Return rev/ts/key only — no value echo.  Including
                # value here would overwrite the device's local state (the
                # fields it was trying to PUT) and clear its dirty flags,
                # silently dropping the rejected write with no retry.  Without
                # value, the device keeps its local state, dirty flags survive,
                # and it retries the PUT next cycle with the updated revision.
                logger.debug(
                    f"PUT: Conditional write conflict for {object_key}: "
                    f"if_object_revision={if_rev} != server_revision={server_rev}, "
                    f"skipping merge (device will retry with updated revision)"
                )
                response_objects.append(
                    {
                        "object_revision": server_obj.object_revision if server_obj else 0,
                        "object_timestamp": server_obj.object_timestamp if server_obj else 0,
                        "object_key": object_key,
                    }
                )
                continue

        # Log base_object_revision (informational only, no rejection)
        base_rev = client_obj.get("base_object_revision")
        if base_rev is not None:
            logger.debug(f"PUT: {object_key} base_object_revision={base_rev}")

        existing_value = server_obj.value if server_obj else {}
        merged_value = {**existing_value, **value}

        # Store weave_device_id if provided
        if weave_device_id:
            merged_value["weave_device_id"] = weave_device_id

        # Preserve fan timer for device objects
        if object_key == f"device.{serial}":
            device_object_changed = True
            merged_value = preserve_fan_timer_state(existing_value, merged_value, serial)

        # Check if values changed
        values_changed = not server_obj or not _values_equal(server_obj.value, merged_value)
        new_revision = (
            ((server_obj.object_revision if server_obj else 0) + 1)
            if values_changed
            else (server_obj.object_revision if server_obj else 0)
        )

        # Only advance the timestamp when the stored value actually changes.
        #
        # The Gen2 compatibility layer tracks the exact revision/timestamp that we
        # have told the thermostat, so legacy v3 does not need artificial timestamp
        # bumps on duplicate PUTs.
        new_timestamp = (
            int(time.time() * 1000)
            if values_changed
            else (
                server_obj.object_timestamp
                if server_obj
                else int(time.time() * 1000)
            )
        )

        # Save update
        new_obj = DeviceObject(
            serial=serial,
            object_key=object_key,
            object_revision=new_revision,
            object_timestamp=new_timestamp,
            value=merged_value,
            updated_at=datetime.now(),
        )
        await state_service.upsert_object(new_obj)

        # Build response — rev/ts/key only, no value echo.
        # The device already knows what it sent, and the subscribe channel
        # handles server→device pushes.  Echoing the full merged bucket here
        # caused stale target_temperature from the server's stored state to
        # overwrite the device's schedule-derived setpoint (race between
        # HVAC-state PUT and SetTargetTemperature on the device side).
        response_obj: dict[str, Any] = {
            "object_revision": new_obj.object_revision,
            "object_timestamp": new_obj.object_timestamp,
            "object_key": new_obj.object_key,
        }

        # Gen2/v3 expects the accepted value echoed when a bucket actually changed.
        # Duplicate PUTs omit "value"; the revision/timestamp sync metadata still
        # acknowledges the bucket.
        if legacy_v3 and values_changed:
            response_obj["value"] = new_obj.value

        # Every processed bucket must appear in the response, for both modern
        # clients and legacy v3 clients.
        response_objects.append(response_obj)

    # Sync user state if device object changed
    if device_object_changed:
        device_owner = await state_service.storage.get_device_owner(serial)
        if device_owner:
            await state_service.storage.update_user_away_status(device_owner.user_id)
            await state_service.storage.sync_user_weather_from_device(device_owner.user_id)



    # ============================================================================
    # Legacy Gen2 / v3 client-view tracking
    #
    # The Gen2's later subscribe request contains only bucket names:
    #
    #     {"keys": [{"key": "device.SERIAL"}, ...]}
    #
    # It does NOT tell us which revision/timestamp it currently knows.
    #
    # A PUT response can advance the revision/timestamp known by the thermostat,
    # so remember the metadata we are returning here.  We will use this stored
    # client view when translating the Gen2's later subscribe request into the
    # modern NLE objects[] form.
    #
    # Keep this separate from the server's current database state.  Home
    # Assistant may change a bucket after this response, in which case the server
    # can be newer than what the thermostat actually knows.
    # ============================================================================
    if legacy_v3:
        for response_obj in response_objects:
            object_key = response_obj.get("object_key")
            object_revision = response_obj.get("object_revision")
            object_timestamp = response_obj.get("object_timestamp")

            if (
                isinstance(object_key, str)
                and isinstance(object_revision, int)
                and isinstance(object_timestamp, int)
            ):
                remember_legacy_v3_client_view(
                    serial=serial,
                    object_key=object_key,
                    object_revision=object_revision,
                    object_timestamp=object_timestamp,
                )

        logger.info(
            f"Legacy v3 PUT: remembered client view for "
            f"{len(response_objects)} object(s) for {serial}"
        )



    # NOTE: Previously notified long-poll subscribers here with the full merged
    # bucket after every PUT.  This was always redundant (the device already
    # receives the same data in the PUT response) and created a race condition:
    # if TCP delivery of the subscribe chunk was delayed even 1-2 seconds past a
    # schedule transition, the stale target_temperature from the pre-schedule
    # state would overwrite the schedule-set value.  Removed 2026-02-10.
    #
    # NOTE: Previously piggybacked shared.{serial} on every PUT response as a
    # "reliable sync point."  This caused stale target_temperature values from
    # old user commands to be re-pushed to the device after server restarts or
    # eco-exit, overriding the device's schedule-derived setpoint.  The subscribe
    # path already handles pushing newer server data via timestamp comparison,
    # which is the correct mechanism.  Removed 2026-02-09.

    # ============================================================================
    # Legacy Gen2 / v3 PUT response compatibility
    #
    # Display-2.14 / firmware 4.3.3 does NOT expect the modern:
    #
    #     {"objects": [...]}
    #
    # response, and it also does NOT expect:
    #
    #     {"device": {"SERIAL": {...}}}
    #
    # despite using that nested shape for requests.
    #
    # Its PUT-response parser looks up buckets using the FULL bucket key at the
    # top level:
    #
    #     {
    #         "device.SERIAL": {...},
    #         "shared.SERIAL": {...}
    #     }
    #
    # The firmware also byte-scans each bucket response for the literal strings
    # "$version" and "$timestamp".  Those fields must exist, but putting them at
    # the bucket object's top level triggers a separate old-firmware key
    # corruption bug.  Therefore keep them safely underneath "_sync".
    #
    # This slightly bizarre shape comes from the working Gen2 4.3.3 reference
    # implementation and its firmware-specific tests.
    # ============================================================================
    if legacy_v3:
        legacy_response: dict[str, dict[str, Any]] = {}

        for response_obj in response_objects:
            object_key = response_obj.get("object_key")

            if not isinstance(object_key, str):
                continue

            object_key = canonical_object_key(object_key)

            bucket_response: dict[str, Any] = {
                "_sync": {
                    "$version": response_obj.get("object_revision"),
                    "$timestamp": response_obj.get("object_timestamp"),
                }
            }

            # Only changed buckets contain a value field.
            if "value" in response_obj:
                bucket_response["value"] = response_obj["value"]

            legacy_response[object_key] = bucket_response

        logger.info(
            "Legacy v3 PUT response body:\n%s",
            json.dumps(legacy_response, indent=2),
        )

        return web.json_response(
            legacy_response,
            headers=_make_response_headers(),
        )

    # Modern clients keep the normal NLE response format.
    return web.json_response(
        {"objects": response_objects},
        headers=_make_response_headers(),
    )


def _values_equal(a: dict[str, Any] | None, b: dict[str, Any] | None) -> bool:
    """Check if two value dictionaries are equal."""
    if a is None and b is None:
        return True
    if a is None or b is None:
        return False
    return a == b


def _is_server_newer(server_ts: int, client_ts: int) -> bool:
    """Determine if server data is newer than client data.

    Per the rev/ts protocol spec:
    https://github.com/cjserio/nest-thermostat-protocol-docs/blob/main/server_rev_ts_guide.md

    1. Compare timestamps only - larger timestamp wins
    2. Zero timestamp means "no data" - always yields to non-zero
    3. Equal timestamps means already synced - no action needed
    """
    # Special case: client ts=0 means "no data", server should send its data
    if client_ts == 0:
        return True

    # Special case: server ts=0 means "no data", server has nothing to send
    if server_ts == 0:
        return False

    # Timestamp comparison only - no revision tiebreaker
    # Equal timestamps = already synced
    return server_ts > client_ts


def create_transport_routes(
    app: web.Application,
    state_service: DeviceStateService,
    subscription_manager: SubscriptionManager,
    device_availability: DeviceAvailability,
) -> None:
    """Register transport routes."""
    app["state_service"] = state_service
    app["subscription_manager"] = subscription_manager
    app["device_availability"] = device_availability

    # Device object listing - specific route first
    app.router.add_get("/nest/transport/device/{serial}", handle_transport_get)

    # Long-poll subscription - both direct and versioned paths (e.g., /nest/transport, /nest/transport/v7/subscribe)
    app.router.add_post("/nest/transport", handle_transport_subscribe)
    app.router.add_post("/nest/transport/{version}/subscribe", handle_transport_subscribe)

    # State updates - both direct and versioned paths (e.g., /nest/transport/put, /nest/transport/v7/put)
    app.router.add_post("/nest/transport/put", handle_transport_put)
    app.router.add_post("/nest/transport/{version}/put", handle_transport_put)

    # Legacy czfe paths - catch all for GET requests to transport
    app.router.add_get("/nest/transport/{path:.*}", handle_transport_get)
