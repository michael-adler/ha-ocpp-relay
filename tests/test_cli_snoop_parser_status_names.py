"""Verify status sensor identity for OCPP 1.6 connectors and OCPP 2.0.1 EVSEs."""

import pytest

from custom_components.ha_ocpp_relay.snoop.parser import OCPPFilter


def _status(ocpp_filter, protocol, **payload):
    (sensor,) = ocpp_filter.filter({
        "event": "Message", "sender": "CP", "protocol": protocol, "cp_id": "CP-01",
        "payload": [2, "1", "StatusNotification", payload], "timestamp": "2026-12-23T00:00:00Z",
    })
    return sensor


@pytest.mark.parametrize("protocol, ids, unique_id, topic, name", [
    # Established names, which must not change.
    ("ocpp1.6", {"connectorId": 1}, "OCPP_CP-01_1_status", "1/status", "C1 Status CP CP-01"),
    ("ocpp1.6", {"connectorId": 2}, "OCPP_CP-01_2_status", "2/status", "C2 Status CP CP-01"),
    ("ocpp2.0.1", {"evseId": 1, "connectorId": 1}, "OCPP_CP-01_1_status", "1/status", "C1 Status CP CP-01"),
    ("ocpp2.0.1", {"evseId": 2, "connectorId": 1}, "OCPP_CP-01_2_status", "2/status", "C2 Status CP CP-01"),
    ("ocpp2.0.1", {"evseId": 1}, "OCPP_CP-01_1_status", "1/status", "C1 Status CP CP-01"),
    ("ocpp2.0.1", {"evseId": 1, "connectorId": 0}, "OCPP_CP-01_1_status", "1/status", "C1 Status CP CP-01"),
    ("ocpp2.0.1", {"connectorId": 2}, "OCPP_CP-01_2_status", "2/status", "C2 Status CP CP-01"),
    # Further connectors of an EVSE.
    ("ocpp2.0.1", {"evseId": 1, "connectorId": 2}, "OCPP_CP-01_1_2_status", "1/2/status", "C1-2 Status CP CP-01"),
])
def test_status_sensor_identity(protocol, ids, unique_id, topic, name):
    sensor = _status(OCPPFilter(), protocol, status="Available", **ids)
    assert (sensor.unique_id, sensor.topic, sensor.name) == (unique_id, topic, name)


@pytest.mark.parametrize("order", [(1, 2), (2, 1)])
def test_names_do_not_depend_on_reporting_order(order):
    ocpp_filter = OCPPFilter()
    values = {}
    for connector_id in order:
        sensor = _status(
            ocpp_filter, "ocpp2.0.1", evseId=1, connectorId=connector_id,
            connectorStatus=f"status-{connector_id}",
        )
        values[sensor.unique_id] = sensor.value
    assert values == {"OCPP_CP-01_1_status": "status-1", "OCPP_CP-01_1_2_status": "status-2"}
