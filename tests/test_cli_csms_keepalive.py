"""Verify the keepalive of CSMS connections, also with a CSMS that ignores pings (issue #9)."""

import asyncio
import contextlib
import json
import logging
import time
from types import SimpleNamespace

import pytest
import websockets
from websockets.frames import Opcode

from custom_components.ha_ocpp_relay.relay.core import OCPPRelay
from custom_components.ha_ocpp_relay.shared import keepalive
from relay_server.ocpp_snoop2another_csms import _MSG_CALL, _CPState, _Forwarder

LOCALHOST = "127.0.0.1"
LOG = logging.getLogger("test_csms_keepalive")
LENIENT_LOG = "switching to lenient mode"


@pytest.fixture(autouse=True)
def short_times(monkeypatch):
    monkeypatch.setattr(keepalive, "PING_INTERVAL", 0.2)
    monkeypatch.setattr(keepalive, "PING_TIMEOUT", 0.2)
    monkeypatch.setattr(keepalive, "LENIENT_PING_INTERVAL", 0.4)
    monkeypatch.setattr(keepalive, "REQUEST_TIMEOUT", 0.5)
    monkeypatch.setattr(keepalive, "_REQUEST_CHECK_INTERVAL", 0.05)


@contextlib.asynccontextmanager
async def fake_csms(*, pong=True, answer_close=True, answer_requests=True):
    """Run a CSMS whose behavior can be changed while it runs."""
    csms = SimpleNamespace(
        pong=pong, answer_close=answer_close, answer_requests=answer_requests, connections=0
    )

    async def handler(ws):
        csms.connections += 1
        recv_frame = ws.protocol.recv_frame

        def filtered(frame):
            if frame.opcode is Opcode.PING and not csms.pong:
                return
            if frame.opcode is Opcode.CLOSE and not csms.answer_close:
                return
            recv_frame(frame)

        ws.protocol.recv_frame = filtered
        with contextlib.suppress(websockets.ConnectionClosed):
            async for raw in ws:
                frame = json.loads(raw)
                if frame[0] == _MSG_CALL and csms.answer_requests:
                    await ws.send(json.dumps([3, frame[1], {}]))

    server = await websockets.serve(
        handler, LOCALHOST, 0, subprotocols=["ocpp1.6"], ping_interval=None, close_timeout=0.1
    )
    csms.url = f"ws://{LOCALHOST}:{server.sockets[0].getsockname()[1]}"
    try:
        yield csms
    finally:
        server.close()
        await server.wait_closed()


@contextlib.asynccontextmanager
async def monitored(csms):
    """Connect to the CSMS and read from it, as the relay does."""
    async with (
        websockets.connect(
            csms.url, subprotocols=["ocpp1.6"], ping_interval=None, close_timeout=0.1
        ) as ws,
        keepalive.CSMSKeepalive(ws, "CP-01", LOG) as monitor,
    ):

        async def read():
            with contextlib.suppress(websockets.ConnectionClosed):
                while True:
                    await ws.recv()
                    monitor.note_received()

        async def request():
            monitor.note_request()
            await ws.send(json.dumps([2, "1", "Heartbeat", {}]))

        reader = asyncio.create_task(read())
        try:
            yield SimpleNamespace(ws=ws, monitor=monitor, request=request)
        finally:
            reader.cancel()


def is_open(conn) -> bool:
    return conn.ws.state is websockets.State.OPEN


async def test_conforming_csms_stays_connected(caplog):
    async with fake_csms() as csms, monitored(csms) as conn:
        await asyncio.sleep(1.0)
        assert is_open(conn) and not conn.monitor.lenient
    assert LENIENT_LOG not in caplog.text


async def test_strict_mode_closes_when_pongs_stop():
    async with fake_csms() as csms, monitored(csms) as conn:
        await asyncio.sleep(0.1)
        csms.pong = False
        await asyncio.wait_for(conn.ws.wait_closed(), timeout=2)
        assert conn.ws.close_code == 1011
        assert conn.ws.close_reason == "keepalive ping timeout"


async def test_strict_mode_accepts_messages_as_proof_of_life():
    async with fake_csms() as csms, monitored(csms) as conn:
        await asyncio.sleep(0.1)
        csms.pong = False
        for _ in range(20):
            await conn.request()
            await asyncio.sleep(0.05)
        assert is_open(conn)
        # Without messages, the missing pongs count again.
        await asyncio.wait_for(conn.ws.wait_closed(), timeout=2)


async def test_csms_without_pongs_stays_connected_and_logs_once(caplog):
    async with fake_csms(pong=False) as csms, monitored(csms) as conn:
        await asyncio.sleep(1.5)
        assert is_open(conn) and conn.monitor.lenient
    records = [r for r in caplog.records if LENIENT_LOG in r.getMessage()]
    assert [r.levelno for r in records] == [logging.WARNING]


async def test_late_pong_ends_lenient_mode():
    async with fake_csms(pong=False) as csms, monitored(csms) as conn:
        await asyncio.sleep(0.3)
        assert conn.monitor.lenient
        csms.pong = True
        await asyncio.sleep(0.4)
        assert is_open(conn) and not conn.monitor.lenient
        csms.pong = False
        await asyncio.wait_for(conn.ws.wait_closed(), timeout=2)


async def test_lenient_mode_closes_when_requests_are_ignored():
    async with fake_csms(pong=False, answer_requests=False) as csms, monitored(csms) as conn:
        await conn.request()
        await asyncio.sleep(1.2)
        assert is_open(conn)  # one ignored request is not enough
        await conn.request()
        await asyncio.wait_for(conn.ws.wait_closed(), timeout=2)
        assert conn.ws.close_reason == "OCPP request timeout"


@contextlib.asynccontextmanager
async def running_relay(csms):
    queue = asyncio.Queue()
    relay = OCPPRelay(csms.url, snoop_queue=queue, boot_trigger_deadline=(60.0, 60.0))
    server = await relay.start(LOCALHOST, 0)
    port = server.sockets[0].getsockname()[1]

    def connect():
        return websockets.connect(f"ws://{LOCALHOST}:{port}/CP-01", subprotocols=["ocpp1.6"])

    def connection_events():
        events = []
        while not queue.empty():
            events.append(queue.get_nowait().event)
        return [event for event in events if event != "Message"]

    try:
        yield SimpleNamespace(relay=relay, connect=connect, connection_events=connection_events)
    finally:
        server.close()
        await server.wait_closed()


STATUS = json.dumps(
    [2, "s1", "StatusNotification", {"connectorId": 1, "status": "Available", "errorCode": "NoError"}]
)


async def test_relay_keeps_charger_connected_without_pongs(caplog):
    async with fake_csms(pong=False, answer_close=False) as csms, running_relay(csms) as r:
        async with r.connect() as cp:
            await asyncio.sleep(1.0)
            await cp.send(json.dumps([2, "h1", "Heartbeat", {}]))
            assert json.loads(await asyncio.wait_for(cp.recv(), 2)) == [3, "h1", {}]
            assert csms.connections == 1
    assert LENIENT_LOG in caplog.text


async def test_relay_closes_when_requests_are_ignored():
    """The relay reports requests to the keepalive monitor."""
    async with fake_csms(pong=False, answer_requests=False) as csms, running_relay(csms) as r:
        async with r.connect() as cp:
            for i in range(2):
                await cp.send(json.dumps([2, str(i), "Heartbeat", {}]))
            await asyncio.wait_for(cp.wait_closed(), timeout=3)


async def test_reconnect_while_csms_ignores_close(monkeypatch):
    """The end of an old connection must not affect the charger's new one."""
    monkeypatch.setitem(keepalive.CONNECT_OPTIONS, "close_timeout", 1.0)
    async with fake_csms(pong=False, answer_close=False) as csms, running_relay(csms) as r:
        async with r.connect() as cp:
            await cp.send(STATUS)
            await asyncio.sleep(0.2)
        start = time.monotonic()
        async with r.connect() as cp:
            await cp.send(STATUS)
            await asyncio.sleep(0.2)
            assert time.monotonic() - start < 0.9  # the old connection is still closing
            assert r.connection_events() == ["Connection", "Disconnection", "Connection"]
            await asyncio.sleep(1.3)
            assert r.connection_events() == []
            assert "StatusNotification:1" in r.relay._cp_packet_cache["CP-01"]
            assert "CP-01" in r.relay._trigger_state


async def test_reconnect_before_old_connection_ends():
    """A charger that lost its network reconnects while the old connection looks open."""
    async with fake_csms() as csms, running_relay(csms) as r:
        async with r.connect() as old:
            await old.send(STATUS)
            await asyncio.sleep(0.2)
            async with r.connect() as cp:
                await cp.send(STATUS)
                await asyncio.sleep(0.2)
                await old.close()
                await asyncio.sleep(0.3)
                assert r.connection_events() == ["Connection", "Disconnection", "Connection"]
                assert "StatusNotification:1" in r.relay._cp_packet_cache["CP-01"]


async def test_snoop2another_uses_keepalive(caplog):
    """The secondary CSMS connection survives missing pongs, but not ignored requests."""
    async with fake_csms(pong=False) as csms:
        fw = _Forwarder(csms.url)
        state = fw._cp["CP-01"] = _CPState(cp_id="CP-01", protocol="ocpp1.6")
        session = asyncio.create_task(fw._csms_connect_once("CP-01", csms.url, "ocpp1.6"))
        await asyncio.sleep(1.0)
        assert not session.done()
        assert LENIENT_LOG in caplog.text
        csms.answer_requests = False
        for i in range(2):
            state.send_queue.put_nowait(json.dumps([2, str(i), "Heartbeat", {}]))
        with contextlib.suppress(websockets.ConnectionClosed):
            await asyncio.wait_for(session, timeout=3)
