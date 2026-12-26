"""Verify that the idTag is kept after a transaction ends until the cable is unplugged."""

import pytest

from custom_components.ha_ocpp_relay.snoop.parser import MAX_OCCUPIED_PER_CP, OCPPFilter

TAG = "050CCD9E810000"
UNCHANGED = "unchanged"


class _Charger:
    """Send messages to a parser and return the resulting idTag value, or UNCHANGED."""

    def __init__(self, protocol):
        self.protocol = protocol
        self.parser = OCPPFilter()

    def send(self, action, **payload):
        sensors = self.parser.filter({
            "event": "Message", "sender": "CP", "protocol": self.protocol, "cp_id": "CP-01",
            "payload": [2, "1", action, payload], "timestamp": "2026-12-23T00:00:00Z",
        })
        values = [s.value for s in sensors or [] if s.unique_id == "OCPP_CP-01_1_idtag"]
        return values[0] if values else UNCHANGED

    def status(self, status, connector=1):
        if self.protocol == "ocpp1.6":
            return self.send("StatusNotification", connectorId=connector, status=status)
        return self.send(
            "StatusNotification", evseId=1, connectorId=connector, connectorStatus=status
        )

    def start(self, tag=TAG):
        if self.protocol == "ocpp1.6":
            value = self.send("StartTransaction", connectorId=1, idTag=tag)
            self.send("MeterValues", connectorId=1, transactionId=7, meterValue=[{"sampledValue": []}])
            return value
        return self.send(
            "TransactionEvent", eventType="Started", evse={"id": 1},
            transactionInfo={"transactionId": "7"}, idToken={"idToken": tag},
        )

    def stop(self):
        if self.protocol == "ocpp1.6":
            return self.send("StopTransaction", transactionId=7)
        return self.send(
            "TransactionEvent", eventType="Ended", transactionInfo={"transactionId": "7"}
        )


@pytest.fixture(params=["ocpp1.6", "ocpp2.0.1"])
def charger(request):
    return _Charger(request.param)


def _plugged(charger):
    return "Charging" if charger.protocol == "ocpp1.6" else "Occupied"


def test_idtag_is_kept_until_unplugged(charger):
    charger.status(_plugged(charger))
    assert charger.start() == TAG
    assert charger.stop() == UNCHANGED
    assert charger.status("Unavailable") == UNCHANGED
    assert charger.status("Available") is None
    assert charger.status("Available") == UNCHANGED


def test_finishing_keeps_idtag_in_either_order():
    for finishing_first in (True, False):
        charger = _Charger("ocpp1.6")
        charger.status("Charging")
        charger.start()
        steps = [lambda: charger.status("Finishing"), charger.stop]
        for step in steps if finishing_first else reversed(steps):
            assert step() == UNCHANGED
        assert charger.status("Available") is None


def test_unplugged_before_transaction_ends(charger):
    charger.status(_plugged(charger))
    charger.start()
    assert charger.status("Available") == UNCHANGED
    assert charger.stop() is None


def test_new_transaction_without_unplugging(charger):
    charger.status(_plugged(charger))
    charger.start()
    charger.stop()
    assert charger.start("OTHER") == "OTHER"
    assert charger.status("Available") == UNCHANGED
    assert charger.stop() is None


def test_unknown_status_clears_idtag_at_once(charger):
    charger.start()
    assert charger.stop() is None


def test_disconnection_resets_state(charger):
    charger.status(_plugged(charger))
    charger.start()
    charger.stop()
    charger.parser.filter({"event": "Disconnection", "cp_id": "CP-01"})
    assert charger.status("Available") == UNCHANGED
    charger.start()
    assert charger.stop() is None


def test_other_connector_of_evse_does_not_clear_idtag():
    charger = _Charger("ocpp2.0.1")
    charger.status("Occupied", connector=1)
    charger.start()
    charger.stop()
    assert charger.status("Available", connector=2) == UNCHANGED
    assert charger.status("Available", connector=1) is None


def test_occupied_connectors_are_bounded():
    charger = _Charger("ocpp1.6")
    for i in range(1000):
        charger.status("Charging", connector=i)
    assert len(charger.parser._occupied["CP-01"]) == MAX_OCCUPIED_PER_CP
