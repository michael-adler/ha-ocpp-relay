"""Verify masking in relay and parser logs, and refusal of overlong charge point IDs."""

import asyncio
import json
import logging
import socket

import pytest
import websockets

from custom_components.ha_ocpp_relay.relay import core as relay_core
from custom_components.ha_ocpp_relay.snoop import parser as snoop_parser
from custom_components.ha_ocpp_relay.shared.anonymize import (
    MAX_IDENTIFIER_LEN,
    IdentifierMaskingFilter,
    clear_registered_identifiers,
    register_identifier,
)

LOCALHOST = "127.0.0.1"
CP_ID = "AE0012345678901234"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind((LOCALHOST, 0))
        return s.getsockname()[1]


@pytest.fixture
def masked_log(caplog):
    """Capture relay log output with masking active, as in Home Assistant."""
    clear_registered_identifiers()
    logger = logging.getLogger(relay_core.__name__)
    masking = IdentifierMaskingFilter()
    logger.addFilter(masking)
    with caplog.at_level(logging.DEBUG, logger=logger.name):
        yield caplog
    logger.removeFilter(masking)
    clear_registered_identifiers()


def _flood_registry():
    for i in range(300):
        register_identifier(f"junk{i:05d}")


def _relay_log(caplog) -> str:
    return "\n".join(r.getMessage() for r in caplog.records if r.name == relay_core.__name__)


async def test_cp_id_stays_masked_when_registry_is_flooded(masked_log):
    csms_port, cp_port = _free_port(), _free_port()

    async def csms(ws):
        async for message in ws:
            await ws.send(json.dumps([3, json.loads(message)[1], {}]))

    async with websockets.serve(csms, LOCALHOST, csms_port, subprotocols=["ocpp1.6"]):
        relay = relay_core.OCPPRelay(f"ws://{LOCALHOST}:{csms_port}")
        server = await relay.start(LOCALHOST, cp_port)
        try:
            async with websockets.connect(
                f"ws://{LOCALHOST}:{cp_port}/{CP_ID}", subprotocols=["ocpp1.6"]
            ) as cp:
                for i in range(3):
                    _flood_registry()
                    await cp.send(json.dumps([2, str(i), "Heartbeat", {}]))
                    await asyncio.wait_for(cp.recv(), timeout=5)
                _flood_registry()
            for _ in range(100):
                if "Charge point disconnected" in _relay_log(masked_log):
                    break
                await asyncio.sleep(0.05)
        finally:
            server.close()
            await server.wait_closed()

    log = _relay_log(masked_log)
    assert "Relayed CP -> CSMS" in log
    assert "Charge point disconnected" in log
    assert CP_ID not in log


async def test_overlong_cp_id_is_refused_and_not_logged(masked_log):
    csms_port, cp_port = _free_port(), _free_port()
    long_id = "x" * (MAX_IDENTIFIER_LEN + 1)
    relay = relay_core.OCPPRelay(f"ws://{LOCALHOST}:{csms_port}")
    server = await relay.start(LOCALHOST, cp_port)
    try:
        async with websockets.connect(
            f"ws://{LOCALHOST}:{cp_port}/{long_id}", subprotocols=["ocpp1.6"]
        ) as cp:
            with pytest.raises(websockets.exceptions.ConnectionClosed) as closed:
                await asyncio.wait_for(cp.recv(), timeout=5)
        assert closed.value.rcvd.code == 4001
    finally:
        server.close()
        await server.wait_closed()
    log = _relay_log(masked_log)
    assert "too long" in log
    assert "Connecting charge point" not in log
    assert long_id not in log


async def test_relayed_secrets_are_masked_but_forwarded_unchanged(masked_log):
    csms_port, cp_port = _free_port(), _free_port()
    # Unusual spacing and escaping show that the original text is forwarded.
    from_csms = '[2,"c1","ChangeConfiguration",  {"key":"AuthorizationKey","value":"s3cretKEY"}]'
    from_cp = '[2,"p1","Authorize",  {"idTag":"AB\\/CD1234"}]'
    received = []

    async def csms(ws):
        await ws.send(from_csms)
        received.append(await ws.recv())
        await ws.send('[3,"p1",{}]')
        await ws.wait_closed()

    async with websockets.serve(csms, LOCALHOST, csms_port, subprotocols=["ocpp1.6"]):
        relay = relay_core.OCPPRelay(f"ws://{LOCALHOST}:{csms_port}")
        server = await relay.start(LOCALHOST, cp_port)
        try:
            async with websockets.connect(
                f"ws://{LOCALHOST}:{cp_port}/{CP_ID}", subprotocols=["ocpp1.6"]
            ) as cp:
                assert await asyncio.wait_for(cp.recv(), timeout=5) == from_csms
                await cp.send(from_cp)
                await asyncio.wait_for(cp.recv(), timeout=5)
        finally:
            server.close()
            await server.wait_closed()

    assert received == [from_cp]
    log = _relay_log(masked_log)
    assert "ChangeConfiguration" in log and "Authorize" in log
    assert "s3cretKEY" not in log
    assert "CD1234" not in log


def test_parser_warnings_are_masked(caplog):
    logger = logging.getLogger(snoop_parser.__name__)
    masking = IdentifierMaskingFilter()
    logger.addFilter(masking)
    register_identifier(CP_ID)  # as the snoop client does for every message
    try:
        snoop_parser.OCPPFilter().filter({
            "event": "Message", "sender": "CP", "protocol": "ocpp1.6", "cp_id": CP_ID,
            "payload": [2, "1", "StartTransaction", {"idTag": 12345678, "note": "it's"}],
        })
    finally:
        logger.removeFilter(masking)
        clear_registered_identifiers()
    assert "Missing 'connectorId' or 'idTag'" in caplog.text
    assert "12345678" not in caplog.text  # neither the tag nor the CP ID
