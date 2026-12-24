"""Verify that the relay requests meter values after a transaction ends.

Many chargers send meter values only during a transaction.  If one ends at full
power, the last power reading would otherwise be shown until the next one.
"""

import asyncio
import contextlib
import json
import socket

import pytest
import websockets

from custom_components.ha_ocpp_relay.relay.core import OCPPRelay

pytestmark = pytest.mark.cli

LOCALHOST = "127.0.0.1"
STOP_DELAY = 0.2

STOP_16 = [2, "stop-1", "StopTransaction", {"transactionId": 7, "meterStop": 748239}]
ENDED_20 = [2, "te-1", "TransactionEvent", {"eventType": "Ended"}]
UPDATED_20 = [2, "te-2", "TransactionEvent", {"eventType": "Updated"}]


def _free_port() -> int:
    with socket.socket() as s:
        s.bind((LOCALHOST, 0))
        return s.getsockname()[1]


@pytest.fixture
async def connect():
    """Start a relay with a silent CSMS; yield a function that connects a charger."""
    async def csms_handler(ws):
        async for _ in ws:
            pass

    csms_port, cp_port = _free_port(), _free_port()
    csms = await websockets.serve(
        csms_handler, LOCALHOST, csms_port, subprotocols=["ocpp1.6", "ocpp2.0.1"]
    )
    # The long boot deadline keeps the BootNotification trigger out of the way.
    relay = OCPPRelay(
        f"ws://{LOCALHOST}:{csms_port}",
        boot_trigger_deadline=(60.0, 60.0),
        stop_trigger_delay=STOP_DELAY,
    )
    server = await relay.start(LOCALHOST, cp_port)

    yield lambda protocol="ocpp1.6": websockets.connect(
        f"ws://{LOCALHOST}:{cp_port}/CP-01", subprotocols=[protocol]
    )

    for srv in (server, csms):
        srv.close()
        await srv.wait_closed()


async def _triggers(ws, duration: float = 0.8) -> list[list]:
    """Return the TriggerMessage calls received within *duration* seconds."""
    received = []
    with contextlib.suppress(asyncio.TimeoutError):
        async with asyncio.timeout(duration):
            while True:
                received.append(json.loads(await ws.recv()))
    return [frame for frame in received if frame[2] == "TriggerMessage"]


@pytest.mark.parametrize(
    ("protocol", "frame"), [("ocpp1.6", STOP_16), ("ocpp2.0.1", ENDED_20)]
)
async def test_meter_values_requested_after_transaction(connect, protocol, frame):
    async with connect(protocol) as ws:
        await ws.send(json.dumps(frame))
        triggers = await _triggers(ws)
    assert [t[3] for t in triggers] == [{"requestedMessage": "MeterValues"}]


async def test_no_request_while_transaction_continues(connect):
    async with connect("ocpp2.0.1") as ws:
        await ws.send(json.dumps(UPDATED_20))
        assert await _triggers(ws) == []


async def test_queued_stops_cause_one_request(connect):
    async with connect() as ws:
        for _ in range(3):
            await ws.send(json.dumps(STOP_16))
        assert len(await _triggers(ws)) == 1
        # A later transaction causes a new request.
        await ws.send(json.dumps(STOP_16))
        assert len(await _triggers(ws)) == 1


async def test_no_request_on_a_new_connection(connect):
    async with connect() as ws:
        await ws.send(json.dumps(STOP_16))
    async with connect() as ws:
        assert await _triggers(ws) == []
