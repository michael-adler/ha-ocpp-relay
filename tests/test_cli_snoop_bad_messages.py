"""Verify that a message that can't be processed does not disturb the snoop stream."""

import asyncio
import contextlib
import json
import socket

import pytest
import websockets

from custom_components.ha_ocpp_relay.relay.core import MAX_SNOOP_MESSAGE_LEN, OCPPRelay, SnoopWebSocketServer
from custom_components.ha_ocpp_relay.shared.models import MessageData
from custom_components.ha_ocpp_relay.snoop.parser import OCPPFilter

LOCALHOST = "127.0.0.1"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind((LOCALHOST, 0))
        return s.getsockname()[1]


def _nested(depth: int):
    value = []
    for _ in range(depth):
        value = [value]
    return value


def _message(action: str, payload, cp_id: str = "CP-0001") -> MessageData:
    return MessageData(
        event="Message", sender="CP", protocol="ocpp1.6", cp_id=cp_id,
        payload=[2, "1", action, payload],
    )


async def _receive(ws) -> dict:
    return json.loads(await asyncio.wait_for(ws.recv(), timeout=5))


@contextlib.asynccontextmanager
async def _connected_charger():
    """Run a relay with one snoop client and one charger, and yield both sockets."""
    csms_port, cp_port, snoop_port = _free_port(), _free_port(), _free_port()

    async def csms(ws):
        await ws.wait_closed()

    async with websockets.serve(csms, LOCALHOST, csms_port, subprotocols=["ocpp1.6"]):
        queue = asyncio.Queue(maxsize=100)
        relay = OCPPRelay(f"ws://{LOCALHOST}:{csms_port}", snoop_queue=queue)
        snoop = SnoopWebSocketServer(queue, relay._cp_packet_cache)
        relay_server = await relay.start(LOCALHOST, cp_port)
        snoop_server = await snoop.start(LOCALHOST, snoop_port)
        try:
            async with (
                websockets.connect(f"ws://{LOCALHOST}:{snoop_port}") as client,
                websockets.connect(
                    f"ws://{LOCALHOST}:{cp_port}/CP-0001", subprotocols=["ocpp1.6"]
                ) as cp,
            ):
                assert (await _receive(client))["event"] == "Connection"
                yield client, cp
        finally:
            await snoop.stop()
            for server in (relay_server, snoop_server):
                server.close()
                await server.wait_closed()


def _data_transfer(data: str) -> str:
    return f'[2, "1", "DataTransfer", {{"data": {data}}}]'


@pytest.mark.parametrize("frame", [
    _data_transfer("[" * 2000 + "]" * 2000),
    _data_transfer("[" * 100_000 + "]" * 100_000),
    _data_transfer("9" * 5000),
    '[3, ["1"], {}]',
    '[3, {"a": 1}, {}]',
    b"\xff\xfe",
    _data_transfer('"' + "x" * (MAX_SNOOP_MESSAGE_LEN - 100) + '"'),
    _data_transfer('"' + "\u00e9" * 450_000 + '"'),
], ids=["nested", "nested too deep to decode", "huge integer", "list ID", "dict ID", "binary",
        "too long once wrapped", "too long once escaped"])
async def test_bad_frame_is_skipped(frame):
    """Neither the charger nor the snoop client is disconnected by a bad frame."""
    async with _connected_charger() as (client, cp):
        # The first status makes the relay track triggers, where IDs are looked up.
        await cp.send('[2, "0", "StatusNotification", {"connectorId": 1, "status": "Available"}]')
        assert (await _receive(client))["payload"][2] == "StatusNotification"
        await cp.send(frame)
        await cp.send('[2, "2", "Heartbeat", {}]')
        assert (await _receive(client))["payload"][2] == "Heartbeat"


async def test_numeric_message_id_is_still_relayed():
    async with _connected_charger() as (client, cp):
        await cp.send('[2, 7, "Heartbeat", {}]')
        assert (await _receive(client))["payload"][1] == 7


async def test_longest_snoop_message_is_accepted_by_client():
    """The limit matches what a client accepts: exactly the limit is delivered."""
    port, queue = _free_port(), asyncio.Queue()
    snoop = SnoopWebSocketServer(queue)
    server = await snoop.start(LOCALHOST, port)
    try:
        async with websockets.connect(f"ws://{LOCALHOST}:{port}") as client:
            msg = _message("DataTransfer", "")
            await queue.put(msg)
            overhead = len(await asyncio.wait_for(client.recv(), timeout=5))
            msg.payload[3] = "x" * (MAX_SNOOP_MESSAGE_LEN - overhead)
            await queue.put(msg)
            assert len(await asyncio.wait_for(client.recv(), timeout=5)) == MAX_SNOOP_MESSAGE_LEN
    finally:
        await snoop.stop()
        server.close()
        await server.wait_closed()


@pytest.mark.parametrize("bad", [
    {"BootNotification": _message("BootNotification", {"x": _nested(2000)})},
    {"StatusNotification:x": _message("StatusNotification", {"connectorId": "x"})},
], ids=["nested", "connector not a number"])
async def test_bad_cached_message_does_not_stop_replay(bad):
    cache = {
        "CP-BAD": bad,
        "CP-GOOD": {
            f"StatusNotification:{i}": _message("StatusNotification", {"connectorId": i}, "CP-GOOD")
            for i in (10, 2, 1)
        } | {"BootNotification": _message("BootNotification", {}, "CP-GOOD")},
    }
    port = _free_port()
    snoop = SnoopWebSocketServer(asyncio.Queue(), cache)
    server = await snoop.start(LOCALHOST, port)
    try:
        async with websockets.connect(f"ws://{LOCALHOST}:{port}") as client:
            seen = []
            while len(seen) < 4:
                msg = await _receive(client)
                if msg["cp_id"] == "CP-GOOD":
                    seen.append((msg["payload"][2], msg["payload"][3].get("connectorId")))
    finally:
        await snoop.stop()
        server.close()
        await server.wait_closed()
    assert seen == [("BootNotification", None)] + [("StatusNotification", i) for i in (1, 2, 10)]


def _meter_values(sampled_value: dict, **fields) -> list:
    return [2, "1", "MeterValues", {
        "connectorId": 1, "meterValue": [{"sampledValue": [sampled_value]}], **fields,
    }]


@pytest.mark.parametrize("protocol, payload", [
    ("ocpp1.6", _meter_values({"value": "1", "phase": [1]})),
    ("ocpp1.6", _meter_values({"value": "1", "measurand": 5})),
    ("ocpp1.6", _meter_values({"value": "1"}, transactionId=[1])),
    ("ocpp2.0.1", [2, "1", "TransactionEvent", {"evse": "x"}]),
    ("ocpp2.0.1", [2, "1", "TransactionEvent", {"transactionInfo": [1]}]),
], ids=["phase", "measurand", "transactionId", "evse", "transactionInfo"])
def test_parser_skips_message_with_wrong_types(caplog, protocol, payload):
    ocpp_filter = OCPPFilter()

    def parse(frame):
        return ocpp_filter.filter({
            "event": "Message", "sender": "CP", "protocol": protocol, "cp_id": "CP-0001",
            "payload": frame, "timestamp": "2026-12-23T00:00:00Z",
        })

    assert not parse(payload)
    assert "can't be parsed" in caplog.text
    # The parser still works for the next message.
    (sensor,) = parse([2, "2", "StatusNotification", {"connectorId": 1, "status": "Available"}])
    assert sensor.value == "Available"
