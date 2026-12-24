"""Verify sensor states when a charge point disconnects while HA keeps running.

The energy meter must keep its latest reading.  Going back to the value restored
when HA started makes a utility meter count the difference on every reconnect.
"""

import json

import pytest

pytest.importorskip("pytest_homeassistant_custom_component")
pytest_plugins = "pytest_homeassistant_custom_component"

from homeassistant.core import State  # noqa: E402
from pytest_homeassistant_custom_component.common import MockConfigEntry  # noqa: E402

from custom_components.ha_ocpp_relay.const import CONF_SNOOP_SOCKET, DOMAIN  # noqa: E402
from custom_components.ha_ocpp_relay.sensor import OCPPSensorEntity  # noqa: E402
from custom_components.ha_ocpp_relay.snoop.client import OCPPSnoopClient  # noqa: E402

CP_ID = "TESTCP01"
ENERGY_UID = f"OCPP_{CP_ID}_1_Outlet_Energy-Active-Import-Register"
POWER_UID = f"OCPP_{CP_ID}_1_Outlet_Power-Active-Import"


def _meter_values(energy: str, timestamp: str) -> str:
    return json.dumps({
        "event": "Message", "sender": "CP", "protocol": "ocpp1.6", "cp_id": CP_ID,
        "timestamp": timestamp,
        "payload": [2, "1", "MeterValues", {
            "connectorId": 1,
            "meterValue": [{
                "timestamp": timestamp,
                "sampledValue": [
                    {"measurand": "Energy.Active.Import.Register", "value": energy, "unit": "kWh"},
                    {"measurand": "Power.Active.Import", "value": "11.267", "unit": "kW"},
                ],
            }],
        }],
    })


@pytest.mark.parametrize("live_before_added", [False, True])
async def test_energy_keeps_latest_reading_after_disconnect(hass, monkeypatch, live_before_added):
    entry = MockConfigEntry(domain=DOMAIN, data={})
    client = OCPPSnoopClient(hass, entry.entry_id, {CONF_SNOOP_SOCKET: "ws://127.0.0.1:0/"})

    async def _last_state(entity):
        device_class = "energy" if entity._ocpp_unique_id == ENERGY_UID else "power"
        return State(
            "sensor.test",
            "702.0286",
            {"device_class": device_class, "timestamp": "2026-12-22T14:00:32Z"},
        )

    monkeypatch.setattr(OCPPSensorEntity, "async_get_last_state", _last_state)
    writes: list[tuple] = []
    monkeypatch.setattr(
        OCPPSensorEntity,
        "async_write_ha_state",
        lambda self: writes.append((self._ocpp_unique_id, self.available, self.native_value)),
    )

    live = _meter_values("748.2394", "2026-12-23T17:30:02Z")
    if live_before_added:
        await client._handle_message(live)
    entities = [OCPPSensorEntity(entry, client, uid) for uid in (ENERGY_UID, POWER_UID)]
    for entity in entities:
        entity.hass = hass
        await entity.async_added_to_hass()
    if not live_before_added:
        assert entities[0].native_value == 702.0286
        await client._handle_message(live)
    await hass.async_block_till_done()

    writes.clear()
    await client._handle_message(json.dumps({"event": "Disconnection", "cp_id": CP_ID}))
    await hass.async_block_till_done()

    # Both entities are updated at once, without waiting for a poll.
    assert sorted(writes) == [(ENERGY_UID, True, 748.2394), (POWER_UID, False, None)]
    assert entities[0].extra_state_attributes["timestamp"] == "2026-12-23T17:30:02Z"
    assert entities[0].native_unit_of_measurement == "kWh"

    for entity in entities:
        await entity.async_will_remove_from_hass()
