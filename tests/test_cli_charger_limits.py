"""Verify the limits on what one charge point can make the relay and parser store."""

import asyncio
import json
import socket

import websockets

from custom_components.ha_ocpp_relay.relay.core import OCPPRelay, SnoopWebSocketServer
from custom_components.ha_ocpp_relay.shared import packet_cache
from custom_components.ha_ocpp_relay.snoop import parser
from custom_components.ha_ocpp_relay.snoop.parser import OCPPFilter

LOCALHOST = "127.0.0.1"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind((LOCALHOST, 0))
        return s.getsockname()[1]


def _status(connector_id, status="Available", **fields) -> list:
    return [2, "1", "StatusNotification", {"connectorId": connector_id, "status": status, **fields}]


def _parse(ocpp_filter, frame, cp_id="CP-01", protocol="ocpp1.6"):
    return ocpp_filter.filter({
        "event": "Message", "sender": "CP", "protocol": protocol, "cp_id": cp_id,
        "payload": frame, "timestamp": "2026-12-23T00:00:00Z",
    })


# -- packet cache ------------------------------------------------------------

def test_cache_keeps_boot_and_most_recent_statuses():
    cache = {}
    boot = [2, "b", "BootNotification", {}]
    packet_cache.store(cache, packet_cache.cache_key(boot), boot, 100)
    for i in range(1000):
        for frame in (_status(i), _status("live")):
            packet_cache.store(cache, packet_cache.cache_key(frame), frame, 100)
    assert len(cache) == packet_cache.MAX_STATUS_ENTRIES + 1
    assert cache[packet_cache.BOOT_KEY] == boot
    # A connector that keeps reporting is not displaced.
    assert "StatusNotification:live" in cache and "StatusNotification:999" in cache


def test_oversized_message_is_not_cached():
    cache = {}
    packet_cache.store(cache, "StatusNotification:1", "x", packet_cache.MAX_CACHED_LEN + 1)
    assert cache == {}


def test_replay_order():
    keys = ["StatusNotification:10:1", "StatusNotification:2:1", "StatusNotification:1:10",
            "StatusNotification:1:2", "BootNotification"]
    assert sorted(keys, key=packet_cache.replay_order) == [
        "BootNotification", "StatusNotification:1:2", "StatusNotification:1:10",
        "StatusNotification:2:1", "StatusNotification:10:1",
    ]


async def test_ocpp2_evses_are_replayed_and_cache_is_bounded():
    csms_port, cp_port, snoop_port = _free_port(), _free_port(), _free_port()

    async def csms(ws):
        async for _ in ws:
            pass

    async with websockets.serve(csms, LOCALHOST, csms_port, subprotocols=["ocpp2.0.1"]):
        queue = asyncio.Queue()
        relay = OCPPRelay(f"ws://{LOCALHOST}:{csms_port}", snoop_queue=queue)
        snoop = SnoopWebSocketServer(queue, relay._cp_packet_cache)
        relay_server = await relay.start(LOCALHOST, cp_port)
        snoop_server = await snoop.start(LOCALHOST, snoop_port)
        try:
            async with websockets.connect(
                f"ws://{LOCALHOST}:{cp_port}/CP-01", subprotocols=["ocpp2.0.1"]
            ) as cp:
                for i in range(200):
                    await cp.send(json.dumps(_status(i, evseId=9)))
                await cp.send(json.dumps(_status("x" * 50_000, evseId=9)))
                await cp.send(json.dumps(_status(1, evseId=1)))
                await cp.send(json.dumps(_status(1, "Charging", evseId=2)))
                async with asyncio.timeout(5):
                    while "StatusNotification:2:1" not in relay._cp_packet_cache.get("CP-01", {}):
                        await asyncio.sleep(0.01)
                assert len(relay._cp_packet_cache["CP-01"]) == packet_cache.MAX_STATUS_ENTRIES
                await queue.join()

                seen = {}
                async with websockets.connect(f"ws://{LOCALHOST}:{snoop_port}") as client:
                    for _ in range(packet_cache.MAX_STATUS_ENTRIES):
                        payload = json.loads(await asyncio.wait_for(client.recv(), 5))["payload"][3]
                        seen[payload["evseId"], payload["connectorId"]] = payload["status"]
                assert seen[1, 1] == "Available"
                assert seen[2, 1] == "Charging"
        finally:
            await snoop.stop()
            for server in (relay_server, snoop_server):
                server.close()
                await server.wait_closed()


# -- parser ------------------------------------------------------------------

def test_sensor_limit(caplog):
    ocpp_filter = OCPPFilter()
    accepted = sum(bool(_parse(ocpp_filter, _status(i))) for i in range(2000))
    assert accepted == parser.MAX_SENSORS_PER_CP
    assert caplog.text.count("Ignoring new sensors") == 1
    # Known sensors keep updating, and other chargers are not affected.
    assert _parse(ocpp_filter, _status(1, "Charging"))[0].value == "Charging"
    assert _parse(ocpp_filter, _status(1), cp_id="CP-02")
    # Reconnecting does not reset the limit.
    ocpp_filter.filter({"event": "Disconnection", "sender": "CP", "cp_id": "CP-01"})
    assert not _parse(ocpp_filter, _status("new"))
    assert _parse(ocpp_filter, _status(1))


def test_overlong_sensor_id_is_ignored():
    assert not _parse(OCPPFilter(), _status("x" * 1000))


def _transaction(event, transaction_id, evse=None) -> list:
    payload = {"eventType": event, "transactionInfo": {"transactionId": transaction_id}}
    if evse is not None:
        payload["evse"] = {"id": evse}
    return [2, "1", "TransactionEvent", payload]


def test_transaction_map_is_bounded_and_keeps_active_transaction():
    ocpp_filter = OCPPFilter()
    for i in range(1000):
        _parse(ocpp_filter, _transaction("Updated", f"t{i}", evse=1), protocol="ocpp2.0.1")
        _parse(ocpp_filter, _transaction("Updated", "active", evse=2), protocol="ocpp2.0.1")
    assert len(ocpp_filter._transaction_connector["CP-01"]) == parser.MAX_TRANSACTIONS_PER_CP
    (sensor,) = _parse(ocpp_filter, _transaction("Ended", "active"), protocol="ocpp2.0.1")
    assert sensor.unique_id == "OCPP_CP-01_2_idtag"
    ocpp_filter.filter({"event": "Disconnection", "sender": "CP", "cp_id": "CP-01"})
    assert "CP-01" not in ocpp_filter._transaction_connector
