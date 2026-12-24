"""Verify that energy readings that arrive late don't make the meter go backward."""

import pytest

from custom_components.ha_ocpp_relay.snoop.parser import OCPPFilter

ENERGY = "Energy.Active.Import.Register"


def _read(parser, timestamp, value, measurand=ENERGY, cp_id="CP-01"):
    """Parse one MeterValues message; return the values it produces."""
    sensors = parser.filter({
        "event": "Message", "sender": "CP", "protocol": "ocpp1.6", "cp_id": cp_id,
        "timestamp": "2026-12-23T03:30:20Z",
        "payload": [2, "1", "MeterValues", {
            "connectorId": 1,
            "meterValue": [{
                "timestamp": timestamp,
                "sampledValue": [{"measurand": measurand, "value": value}],
            }],
        }],
    })
    return [sensor.value for sensor in sensors]


def test_late_reading_is_dropped():
    """Sequence recorded from an Autel charger."""
    parser = OCPPFilter()
    assert _read(parser, "2026-12-23T03:30:00.000Z", "714.4812") == ["714.4812"]
    assert _read(parser, "2026-12-23T03:30:04.000Z", "714.4977") == ["714.4977"]
    assert _read(parser, "2026-12-23T03:30:00.000Z", "714.4812") == []
    assert _read(parser, "2026-12-23T03:30:14.000Z", "714.53") == ["714.53"]


def test_late_reading_is_dropped_after_reconnect():
    parser = OCPPFilter()
    _read(parser, "2026-12-23T03:30:04Z", "714.4977")
    parser.filter({"event": "Disconnection", "cp_id": "CP-01"})
    assert _read(parser, "2026-12-23T03:30:00Z", "714.4812") == []


@pytest.mark.parametrize(
    ("timestamp", "value"),
    [
        ("2026-12-23T03:31:00Z", "0"),  # meter was reset
        ("2020-01-01T00:00:00Z", "714.6"),  # clock was set back
        ("2026-12-23T03:31:00", "714.6"),  # no time zone
        ("not a time", "714.6"),
        ("2026-12-23T03:30:00Z", "not a number"),
    ],
)
def test_other_readings_are_kept(timestamp, value):
    parser = OCPPFilter()
    _read(parser, "2026-12-23T03:30:04Z", "714.5")
    assert _read(parser, timestamp, value) == [value]


def test_chargers_and_other_measurands_are_independent():
    parser = OCPPFilter()
    _read(parser, "2026-12-23T03:30:04Z", "714.5")
    assert _read(parser, "2026-12-23T03:30:00Z", "3", cp_id="CP-02") == ["3"]
    _read(parser, "2026-12-23T03:30:04Z", "11", measurand="Power.Active.Import")
    assert _read(parser, "2026-12-23T03:30:00Z", "0", measurand="Power.Active.Import") == ["0"]
