"""Websocket client that consumes relay snoop events and emits HA sensor updates."""

import asyncio
import json
import logging
import random
from typing import Any

import websockets

from homeassistant.core import HomeAssistant
from homeassistant.helpers.dispatcher import async_dispatcher_send

from ..const import CONF_SNOOP_SOCKET, DOMAIN, SIGNAL_NEW_SENSOR, SIGNAL_SENSOR_UPDATE
from ..shared.anonymize import register_identifier
from .models import OCPPSensorData
from .parser import OCPPFilter

# Reconnect delay policy (seconds).
# Use a fast retry loop before the first successful connection to avoid
# missing startup telemetry while local relay/snoop sockets are still binding.
_INITIAL_RECONNECT_BASE = 1
_INITIAL_RECONNECT_JITTER = 0.5
_RECONNECT_BASE = 15
_RECONNECT_JITTER = 5


class OCPPSnoopClient:
    """Background client consuming OCPP snoop websocket and pushing sensor updates."""

    def __init__(self, hass: HomeAssistant, entry_id: str, config: dict[str, Any]) -> None:
        """Initialize client state for one integration entry.

        Each entry owns one snoop stream consumer so sensors remain isolated by
        config entry ID.
        """
        self._hass = hass
        self._entry_id = entry_id
        self._logger = logging.getLogger(__name__)
        self._snoop_socket = config[CONF_SNOOP_SOCKET]
        self._filter = OCPPFilter()
        self._task: asyncio.Task | None = None

        self._sensors: dict[str, OCPPSensorData] = {}

    @property
    def sensors(self) -> dict[str, OCPPSensorData]:
        """Expose the latest sensor snapshot indexed by unique ID."""
        return self._sensors

    async def async_start(self) -> None:
        """Start the long-running websocket consumer task."""
        self._task = self._hass.async_create_background_task(self._run(), name=f"{DOMAIN}_{self._entry_id}")

    async def async_stop(self) -> None:
        """Cancel and await the websocket consumer task."""
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def _run(self) -> None:
        """Maintain a resilient connection to the relay snoop websocket.

        The loop reconnects with backoff on transient network/server failures.
        Add random jitter to the retry delay so this loop does not
        lockstep with the relay supervisor's own 15-second restart cycle.
        """
        self._logger.info("Connecting to relay snoop websocket at %s", self._snoop_socket)
        has_connected_once = False
        while True:
            try:
                async with websockets.connect(self._snoop_socket) as websocket:
                    has_connected_once = True
                    # Flush stale sensor state from the previous connection so
                    # that CPs which do not reconnect go unavailable, and CPs
                    # that do reconnect start from a clean slate.
                    self._remove_sensors(list(self._sensors))
                    async for message in websocket:
                        await self._handle_message(message)
            except asyncio.CancelledError:
                raise
            except Exception as err:
                if has_connected_once:
                    delay = _RECONNECT_BASE + random.uniform(0, _RECONNECT_JITTER)
                else:
                    delay = _INITIAL_RECONNECT_BASE + random.uniform(0, _INITIAL_RECONNECT_JITTER)
                self._logger.warning(
                    "Snoop websocket error: %s. Reconnecting in %.1f seconds.", err, delay
                )
                await asyncio.sleep(delay)

    async def _handle_message(self, message: str) -> None:
        """Decode one snoop event and fan out resulting sensor updates."""
        try:
            data = json.loads(message)
        except json.JSONDecodeError:
            self._logger.debug("Skipping invalid JSON message")
            return

        if isinstance(data, dict):
            # With a remote relay, the snoop stream is where this process first
            # learns each CP ID.  Register it so masked logs never show it.
            register_identifier(data.get("cp_id"))

        if isinstance(data, dict) and data.get("event") == "Disconnection":
            cp_id = data.get("cp_id") or "unknown"
            self._remove_cp_sensors(cp_id)

        sensors = self._filter.filter(data)
        if not sensors:
            return

        for sensor in sensors:
            self._update_sensor(sensor)

    def _remove_cp_sensors(self, cp_id: str) -> None:
        """Remove all cached sensor entries for a disconnected charge point.

        This prevents unbounded growth of _sensors when many different CP IDs
        connect and disconnect over time.  Sensors whose entities use
        RestoreEntity (vendor, firmware, energy) will continue to show their
        last value from HA state storage; all others will become unavailable.
        """
        self._remove_sensors([uid for uid, s in self._sensors.items() if s.cp_id == cp_id])

    def _remove_sensors(self, unique_ids: list[str]) -> None:
        """Remove cached sensors and have their entities update at once."""
        for uid in unique_ids:
            del self._sensors[uid]
        for uid in unique_ids:
            self._notify_update(uid)

    def _notify_update(self, unique_id: str) -> None:
        """Tell an entity that its sensor has changed or was removed."""
        async_dispatcher_send(
            self._hass,
            f"{SIGNAL_SENSOR_UPDATE}_{self._entry_id}",
            unique_id,
        )

    def _update_sensor(self, sensor: OCPPSensorData) -> None:
        """Store sensor state and notify entity creation/update listeners."""
        is_new = sensor.unique_id not in self._sensors
        self._sensors[sensor.unique_id] = sensor

        if is_new:
            async_dispatcher_send(
                self._hass,
                f"{SIGNAL_NEW_SENSOR}_{self._entry_id}",
                sensor.unique_id,
            )

        self._notify_update(sensor.unique_id)
