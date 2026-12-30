"""Shared relay and snoop websocket server core used by HA and standalone entrypoints."""

from __future__ import annotations

import asyncio
import base64
import contextlib
from dataclasses import asdict
import json
import logging
import random
import ssl
import uuid
import weakref
from urllib.parse import urlsplit, urlunsplit

import websockets
import websockets.exceptions

from ..shared import keepalive, packet_cache
from ..shared.anonymize import MAX_IDENTIFIER_LEN, JsonLog, register_identifier
from ..shared.models import MessageData

# Maximum number of pending snoop/MQTT messages before older ones are dropped.
# Prevents unbounded memory growth when consumers are slow or disconnected.
SNOOP_QUEUE_MAXSIZE = 1000

# Longest encoded snoop message that is sent, in bytes.  This is the default
# receive limit of the websockets library.  A client that gets a longer message
# closes its connection, which carries the data of every charger.  A frame the
# relay accepts can exceed this once it is wrapped and non-ASCII is escaped.
MAX_SNOOP_MESSAGE_LEN = 2**20

# WebSocket keepalive for charge point connections.  The relay pings each charge
# point every CP_PING_INTERVAL seconds and closes the connection (code 1011) if no
# pong arrives within CP_PING_TIMEOUT seconds.  The websockets default timeout of
# 20 s drops chargers on short network outages, e.g. a Wi-Fi blip, that a CSMS
# connection without pings would survive (issue #7).  Dead connections are still
# detected, within about two minutes.  See shared/keepalive.py for the CSMS side.
CP_PING_INTERVAL = 20
CP_PING_TIMEOUT = 120

# Seconds between the end of a transaction and the relay's request for new meter
# values.  This gives the charger time to finish the transaction and open its
# contactor, so that the reading shows the final state.
STOP_TRIGGER_DELAY = 5.0


def basic_auth_header(username: str, password: str) -> tuple[str, str]:
    """Build an HTTP Basic auth header tuple for websocket upgrade requests."""
    user_pass = f"{username}:{password}"
    basic_credentials = base64.b64encode(user_pass.encode()).decode()
    return ("Authorization", f"Basic {basic_credentials}")


def join_websocket_url(base_url: str, path_segment: str) -> str:
    """Append a websocket path segment without introducing duplicate slashes."""
    split_url = urlsplit(base_url)
    base_path = split_url.path.rstrip("/")
    joined_path = f"{base_path}/{path_segment.lstrip('/')}"
    return urlunsplit(split_url._replace(path=joined_path))


async def _close_ws(ws, *, timeout: float = 1.0) -> None:
    """Close a websocket politely, suppressing all errors."""
    try:
        # Attempt close without pre-checking .open: the websockets asyncio API
        # (v14+) dropped the .open attribute, and close() is idempotent so it
        # is safe to call on an already-closing connection.
        try:
            await ws.close(code=1000, reason="server closing")
        except TypeError:
            await ws.close()
        wait_coro = getattr(ws, "wait_closed", None)
        if callable(wait_coro):
            with contextlib.suppress(Exception):
                await asyncio.wait_for(wait_coro(), timeout=timeout)
    except Exception:  # noqa: BLE001
        pass


class SnoopWebSocketServer:
    """Forward all snoop queue messages to each connected client."""

    def __init__(self, snoop_queue: asyncio.Queue, cp_packet_cache: dict | None = None) -> None:
        """Bind a message queue to a fanout websocket endpoint.

        cp_packet_cache, if supplied, should be the OCPPRelay._cp_packet_cache dict.
        It is a two-level mapping: cp_id → {action → MessageData}.  When a new snoop
        client connects, every cached packet for every active CP is replayed immediately
        so the client does not miss events that occurred before it connected.
        """
        if snoop_queue is None:
            raise ValueError("snoop_queue must be set")
        self._logger = logging.getLogger(__name__)
        self._snoop_queue = snoop_queue
        self._cp_packet_cache: dict = cp_packet_cache if cp_packet_cache is not None else {}
        self._snoop_sockets: set = set()
        self._closing_sockets: weakref.WeakSet = weakref.WeakSet()
        self._closed_sockets: weakref.WeakSet = weakref.WeakSet()
        self._snoop_sockets_lock = asyncio.Lock()
        self._forward_task: asyncio.Task | None = None

    async def _drop_socket(self, ws, *, close: bool) -> None:
        """Remove a socket from fanout and close it at most once."""
        should_close = False
        async with self._snoop_sockets_lock:
            self._snoop_sockets.discard(ws)
            if (
                close
                and ws not in self._closing_sockets
                and ws not in self._closed_sockets
            ):
                self._closing_sockets.add(ws)
                should_close = True

        if not should_close:
            return

        try:
            await _close_ws(ws)
        finally:
            async with self._snoop_sockets_lock:
                self._closing_sockets.discard(ws)
                self._closed_sockets.add(ws)

    async def start(self, host: str, port: int, ssl_context=None):
        """Start websocket serving and queue-to-client fanout task."""
        self._forward_task = asyncio.create_task(self._forward_messages())
        server = await websockets.serve(self._on_connect, host, port, ssl=ssl_context, reuse_address=True)
        self._logger.info("Snoop server started on %s:%s", host, port)
        return server

    async def stop(self) -> None:
        """Stop fanout task and release server-side resources."""
        if self._forward_task is not None:
            self._forward_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._forward_task
            self._forward_task = None
        # Politely close any remaining snoop client sockets.
        async with self._snoop_sockets_lock:
            sockets = list(self._snoop_sockets)
        for ws in sockets:
            await self._drop_socket(ws, close=True)

    def _encode(self, msg: MessageData) -> str | None:
        """Encode one snoop event as JSON, or return None if it can't be sent.

        A charger controls the payload.  For example, one that is nested too
        deeply raises RecursionError, and one that is too long makes clients
        disconnect.  Such a message must only be skipped, not stop the snoop
        stream for every charger.
        """
        try:
            msg_json = json.dumps(asdict(msg))
        except Exception as err:  # noqa: BLE001
            register_identifier(msg.cp_id)
            self._logger.warning(
                "Skipping snoop message for CP %s that can't be encoded: %s",
                msg.cp_id,
                type(err).__name__,
            )
            return None
        # json.dumps() escapes non-ASCII, so characters and bytes are the same.
        if len(msg_json) > MAX_SNOOP_MESSAGE_LEN:
            register_identifier(msg.cp_id)
            self._logger.warning(
                "Skipping snoop message for CP %s that is too long: %d bytes, limit %d",
                msg.cp_id,
                len(msg_json),
                MAX_SNOOP_MESSAGE_LEN,
            )
            return None
        return msg_json

    async def _forward_messages(self) -> None:
        """Consume relay events and broadcast them to all snoop clients."""
        while True:
            msg = await self._snoop_queue.get()
            try:
                msg_json = self._encode(msg)
                if msg_json is None:
                    continue
                # Iterate over a snapshot so disconnected sockets can be removed safely.
                async with self._snoop_sockets_lock:
                    sockets = list(self._snoop_sockets)
                for ws in sockets:
                    try:
                        await ws.send(msg_json)
                    except Exception as err:  # noqa: BLE001
                        self._logger.warning("Error sending to snoop client: %s", err)
                        await self._drop_socket(ws, close=True)
            finally:
                self._snoop_queue.task_done()

    async def _on_connect(self, ws) -> None:
        """Track one snoop client connection until it disconnects."""
        self._logger.info("Snoop client connected")
        async with self._snoop_sockets_lock:
            self._snoop_sockets.add(ws)
            # Defensive cleanup when object ids are re-used in tests.
            self._closed_sockets.discard(ws)
        # Replay all cached packets for active CPs so the client does not miss
        # events that occurred before it connected.
        try:
            for per_cp in list(self._cp_packet_cache.values()):
                # sorted() also takes a snapshot: the cache can change during send().
                cached = sorted(
                    per_cp.items(), key=lambda item: packet_cache.replay_order(item[0])
                )
                for _key, msg in cached:
                    msg_json = self._encode(msg)
                    if msg_json is not None:
                        await ws.send(msg_json)
        except Exception:  # noqa: BLE001
            pass
        try:
            while True:
                await ws.recv()
        except websockets.exceptions.ConnectionClosed:
            # Covers ConnectionClosedOK and ConnectionClosedError — both are subclasses.
            self._logger.info("Snoop connection closed")
        finally:
            await self._drop_socket(ws, close=True)


class OCPPRelay:
    """WebSocket relay that forwards messages between CP and CSMS."""

    def __init__(
        self,
        csms_url: str,
        csms_id: str | None = None,
        csms_pass: str | None = None,
        snoop_queue: asyncio.Queue | None = None,
        csms_ssl_context: ssl.SSLContext | None = None,
        boot_trigger_deadline: tuple[float, float] = (25.0, 35.0),
        stop_trigger_delay: float = STOP_TRIGGER_DELAY,
    ) -> None:
        """Configure CP<->CSMS relay behavior for one server instance.

        Args:
            csms_url: WebSocket URL of the upstream CSMS.
            csms_id: Optional Basic-Auth username for the CSMS connection.
            csms_pass: Optional Basic-Auth password for the CSMS connection.
            snoop_queue: Optional bounded queue for message observation.
            csms_ssl_context: Optional SSL context for the upstream CSMS
                connection.  When *None* and the CSMS URL uses ``wss://``,
                the default system CA bundle is used (certificate verification
                enabled).  Pass a custom ``ssl.SSLContext`` to supply a
                private CA bundle or to adjust protocol/cipher settings.
            boot_trigger_deadline: ``(min, max)`` seconds to wait for a
                spontaneous BootNotification before sending
                TriggerMessage(BootNotification).  A compliant CP sends one
                immediately; the deadline only matters for non-compliant CPs.
                Randomised to avoid thundering-herd bursts on reconnect.
            stop_trigger_delay: Seconds to wait after a transaction ends before
                sending TriggerMessage(MeterValues).
        """
        if not csms_url:
            raise ValueError("csms_url must not be empty")
        self._logger = logging.getLogger(__name__)
        self._csms_url = csms_url
        self._csms_id = csms_id
        self._csms_pass = csms_pass
        self._snoop_queue = snoop_queue
        self._csms_ssl_context = csms_ssl_context
        self._boot_trigger_deadline = boot_trigger_deadline
        self._stop_trigger_delay = stop_trigger_delay
        # Per-CP state for TriggerMessage-based sensor initialization.
        # pending_ids: TriggerMessage unique-ids sent by relay, not yet acknowledged.
        # awaiting: True after Accepted, until the next MeterValues is captured.
        self._trigger_state: dict[str, dict] = {}
        self._background_tasks: set[asyncio.Task] = set()
        # Per-CP packet cache: cp_id → {cache_key → MessageData snoop event}.
        # See shared/packet_cache.py for the keys and limits.
        # Cleared per-CP on disconnect; replayed to snoop clients that connect mid-session.
        self._cp_packet_cache: dict[str, dict[str, MessageData]] = {}
        # The current connection of each charge point: cp_id → (websocket, protocol).
        # A charger can reconnect before the handler of its old connection is done.
        self._sessions: dict[str, tuple] = {}

    def _begin_session(self, cp_ws, cp_id: str, protocol: str) -> None:
        """Make cp_ws the current connection of a charge point."""
        if cp_id in self._sessions:
            self._end_session(self._sessions[cp_id][0], cp_id)
        self._sessions[cp_id] = (cp_ws, protocol)
        self._logger.info("Charge point connected: %s (protocol=%s)", cp_id, protocol)
        self._put_snoop(
            MessageData(event="Connection", sender="CP", protocol=protocol, cp_id=cp_id)
        )

    def _end_session(self, cp_ws, cp_id: str) -> None:
        """Drop the state of a charge point, unless a newer connection has replaced cp_ws."""
        session = self._sessions.get(cp_id)
        if session is None or session[0] is not cp_ws:
            return
        del self._sessions[cp_id]
        self._trigger_state.pop(cp_id, None)
        self._cp_packet_cache.pop(cp_id, None)
        register_identifier(cp_id)
        self._logger.info("Charge point disconnected: %s", cp_id)
        self._put_snoop(
            MessageData(event="Disconnection", sender="CP", protocol=session[1], cp_id=cp_id)
        )

    def _put_snoop(self, msg: MessageData) -> None:
        """Put a message on the snoop queue, logging if the queue is full."""
        if self._snoop_queue is None:
            return
        try:
            self._snoop_queue.put_nowait(msg)
        except asyncio.QueueFull:
            self._logger.warning(
                "Snoop queue is full; dropping %s event for CP %s", msg.event, msg.cp_id
            )

    async def start(self, host: str, port: int, ssl_context=None):
        """Start accepting charge point websocket connections."""
        # Pre-create the default SSL context off the event loop to avoid blocking
        # the loop with load_default_certs on every wss:// upstream connection.
        if self._csms_ssl_context is None and self._csms_url.startswith("wss://"):
            loop = asyncio.get_running_loop()
            self._csms_ssl_context = await loop.run_in_executor(
                None, ssl.create_default_context
            )
        server = await websockets.serve(
            self._on_connect,
            host,
            port,
            ssl=ssl_context,
            reuse_address=True,
            ping_interval=CP_PING_INTERVAL,
            ping_timeout=CP_PING_TIMEOUT,
        )
        self._logger.info("Relay server started on %s:%s", host, port)
        return server

    async def _send_boot_notification_trigger(self, cp_ws, cp_id: str) -> None:
        """Send TriggerMessage(BootNotification) if the CP does not send one spontaneously.

        A compliant CP sends BootNotification immediately after connecting; the relay
        caches it as it passes through and no trigger is needed.  Non-compliant CPs that
        skip the spontaneous BootNotification are handled by waiting up to a randomised
        deadline, then triggering one explicitly.
        """
        # Ensure the state entry exists so _process_cp_to_cpms_frame can handle
        # the eventual CALLRESULT even before any other trigger fires.
        self._trigger_state.setdefault(
            cp_id, {"pending_ids": set(), "awaiting": False, "triggered": False, "boot_trigger_ids": set()}
        )

        # Poll until a spontaneous BootNotification is cached, the CP disconnects,
        # or the deadline expires.  Sleep in ≤0.5 s slices so the loop wakes promptly
        # at the deadline regardless of its value.
        deadline = random.uniform(*self._boot_trigger_deadline)
        elapsed = 0.0
        while elapsed < deadline:
            sleep_for = min(0.5, deadline - elapsed)
            await asyncio.sleep(sleep_for)
            elapsed += sleep_for
            if cp_id not in self._trigger_state:
                return  # CP disconnected while waiting
            if self._cp_packet_cache.get(cp_id, {}).get("BootNotification") is not None:
                self._logger.debug(
                    "BootNotification already cached for CP %s; skipping trigger", cp_id
                )
                return

        # Deadline expired with no cached BootNotification — send the trigger.
        if cp_id not in self._trigger_state:
            return  # CP disconnected during final check
        register_identifier(cp_id)  # keep it masked in the log lines below
        state = self._trigger_state[cp_id]
        msg_id = f"relay-boot-{uuid.uuid4().hex}"
        state["boot_trigger_ids"].add(msg_id)
        payload = json.dumps([2, msg_id, "TriggerMessage", {"requestedMessage": "BootNotification"}])
        try:
            await cp_ws.send(payload)
            self._logger.debug("Sent TriggerMessage(BootNotification) to CP %s: %s", cp_id, payload)
        except Exception as err:  # noqa: BLE001
            state["boot_trigger_ids"].discard(msg_id)
            self._logger.warning("Failed to send TriggerMessage(BootNotification) to CP %s: %s", cp_id, err)

    async def _send_trigger_message(self, cp_ws, cp_id: str) -> None:
        """Send a TriggerMessage for MeterValues to the CP to initialize sensors."""
        msg_id = f"relay-trigger-{uuid.uuid4().hex}"
        state = self._trigger_state.setdefault(cp_id, {"pending_ids": set(), "awaiting": False, "triggered": False, "boot_trigger_ids": set()})
        state["pending_ids"].add(msg_id)
        payload = json.dumps([2, msg_id, "TriggerMessage", {"requestedMessage": "MeterValues"}])
        try:
            await cp_ws.send(payload)
            self._logger.debug("Sent TriggerMessage to CP %s: %s", cp_id, payload)
        except Exception as err:  # noqa: BLE001
            state["pending_ids"].discard(msg_id)
            self._logger.warning("Failed to send TriggerMessage to CP %s: %s", cp_id, err)

    @staticmethod
    def _ends_transaction(json_message: list) -> bool:
        """Return True for the CP message that ends a transaction, in any OCPP version."""
        if json_message[0] != 2:
            return False
        if json_message[2] == "StopTransaction":
            return True
        return (
            json_message[2] == "TransactionEvent"
            and len(json_message) >= 4
            and isinstance(json_message[3], dict)
            and json_message[3].get("eventType") == "Ended"
        )

    async def _send_stop_trigger(self, cp_ws, cp_id: str, state: dict) -> None:
        """Request meter values shortly after a transaction ends.

        Many chargers send meter values only during a transaction.  If one ends
        while the car is charging, the last power and current readings would
        otherwise be shown until the next transaction.
        """
        await asyncio.sleep(self._stop_trigger_delay)
        state["stop_trigger_pending"] = False
        # The state is replaced when the CP disconnects and reconnects.
        if self._trigger_state.get(cp_id) is state:
            register_identifier(cp_id)  # keep it masked in the log lines
            await self._send_trigger_message(cp_ws, cp_id)

    def _process_cp_to_cpms_frame(self, json_message: list, cp_id: str, cp_ws) -> tuple[bool, bool]:
        """Observe every CP→CSMS frame to drive sensor initialization via TriggerMessage.

        The relay reads this stream (rather than injecting a separate listener) because
        it is the only place where all CP-originated frames pass in order, making it safe
        to correlate requests and responses without races or extra buffering.

        Returns (should_forward, should_snoop).
        """
        msg_type = json_message[0]
        msg_id = json_message[1]
        state = self._trigger_state.get(cp_id)

        # StatusNotification is a more reliable trigger point than BootNotification:
        # the CP has completed its boot sequence and reported connector state, so it
        # is ready to respond to TriggerMessage.  We fire only on the first
        # StatusNotification per connection; subsequent ones (for other connectors or
        # state changes) are ignored so we don't stack up redundant triggers.
        if msg_type == 2 and len(json_message) >= 3 and json_message[2] == "StatusNotification":
            state = self._trigger_state.setdefault(
                cp_id, {"pending_ids": set(), "awaiting": False, "triggered": False, "boot_trigger_ids": set()}
            )
            if not state["triggered"]:
                state["triggered"] = True
                task = asyncio.create_task(self._send_trigger_message(cp_ws, cp_id))
                self._background_tasks.add(task)
                task.add_done_callback(self._background_tasks.discard)

        # A charger may send several queued StopTransactions; one request is enough.
        if (
            state is not None
            and self._ends_transaction(json_message)
            and not state.get("stop_trigger_pending")
        ):
            state["stop_trigger_pending"] = True
            task = asyncio.create_task(self._send_stop_trigger(cp_ws, cp_id, state))
            self._background_tasks.add(task)
            task.add_done_callback(self._background_tasks.discard)

        # Drop CALLRESULT/CALLERROR for the relay-initiated TriggerMessage(BootNotification).
        # The CPMS never issued this request so it must not see the response.
        if msg_type in (3, 4) and state is not None and msg_id in state.get("boot_trigger_ids", set()):
            state["boot_trigger_ids"].discard(msg_id)
            self._logger.debug(
                "Dropped boot TriggerMessage response from CP %s: %s", cp_id, JsonLog(json_message)
            )
            return False, False

        # The relay sends TriggerMessage under its own message IDs, which the CPMS has
        # never seen.  When the CP replies with a CallResult/CallError [3/4, id, …] for
        # one of those IDs, forwarding it to the CPMS would confuse it (a response to a
        # request it never issued).  Drop unconditionally; if CALLRESULT status is
        # Accepted we arm the awaiting flag so the next MeterValues can be captured.
        if msg_type in (3, 4) and state is not None and msg_id in state["pending_ids"]:
            state["pending_ids"].discard(msg_id)
            result = json_message[2] if len(json_message) >= 3 else {}
            if isinstance(result, dict) and result.get("status") == "Accepted":
                state["awaiting"] = True
                self._logger.debug(
                    "TriggerMessage accepted by CP %s; will capture next MeterValues: %s",
                    cp_id,
                    JsonLog(json_message),
                )
            else:
                self._logger.debug(
                    "TriggerMessage not accepted by CP %s (dropped): %s",
                    cp_id,
                    JsonLog(json_message),
                )
            return False, False

        # The CP sends MeterValues in response to TriggerMessage without any link back
        # to the trigger's message ID, so we can only identify it by position: it is the
        # next MeterValues after an Accepted response.  Forward it normally so the CSMS
        # can issue the required CALLRESULT; dropping it would stall the CP (per OCPP
        # §3.1, a CP must not send further messages until it receives a CALLRESULT).
        if (
            msg_type == 2
            and len(json_message) >= 3
            and state is not None
            and state.get("awaiting")
            and json_message[2] == "MeterValues"
        ):
            state["awaiting"] = False
            self._logger.debug(
                "Captured triggered MeterValues from CP %s; forwarding and snooping", cp_id
            )
            return True, True

        return True, True

    async def _on_connect(self, cp_ws) -> None:
        """Bridge one charge point connection to the configured CSMS peer."""
        # The CP identifier is encoded in the websocket URL path.
        charge_point_id = cp_ws.request.path.strip("/")
        if len(charge_point_id) > MAX_IDENTIFIER_LEN:
            # Too long to be registered for masking, so do not log the ID.
            self._logger.error(
                "Charge point ID is too long (%d characters, limit %d); closing connection (code=4001).",
                len(charge_point_id),
                MAX_IDENTIFIER_LEN,
            )
            await cp_ws.close(code=4001, reason="charge point id too long")
            return
        # Register before the first log line that mentions the ID, so masked
        # logs never show it.  The ID is often the charger's serial number.
        register_identifier(charge_point_id)
        if not charge_point_id:
            self._logger.error(
                "Charge point connected with empty path; closing connection (code=4001)."
            )
            await cp_ws.close(code=4001, reason="missing charge point id")
            return

        # Prefer the negotiated subprotocol attribute set by the websockets server.
        # Fallback to the Sec-WebSocket-Protocol header if the negotiated value
        # is not available (some transports/providers put a comma-separated
        # list in the header).
        ws_subprotocol = getattr(cp_ws, "subprotocol", None)
        if not ws_subprotocol:
            header = cp_ws.request.headers.get("Sec-WebSocket-Protocol")
            if header:
                # Use the first token when multiple subprotocols are listed.
                ws_subprotocol = header.split(",")[0].strip()

        if not ws_subprotocol:
            self._logger.error("Client did not specify OCPP sub-protocol. Closing connection.")
            await cp_ws.close(code=4001, reason="missing OCPP sub-protocol")
            return

        self._begin_session(cp_ws, charge_point_id, ws_subprotocol)

        extra_headers = []
        if all([self._csms_id, self._csms_pass]):
            # Forward optional upstream BasicAuth credentials only to the CSMS side.
            extra_headers.append(basic_auth_header(self._csms_id, self._csms_pass))

        csms_uri = join_websocket_url(self._csms_url, charge_point_id)
        connect_kwargs = {
            "subprotocols": [ws_subprotocol],
            "additional_headers": extra_headers,
            **keepalive.CONNECT_OPTIONS,
        }
        if self._csms_ssl_context is not None:
            connect_kwargs["ssl"] = self._csms_ssl_context

        self._logger.info(
            "Connecting charge point %s to upstream CSMS at %s",
            charge_point_id,
            csms_uri,
        )
        try:
            async with (
                websockets.connect(csms_uri, **connect_kwargs) as csms_ws,
                keepalive.CSMSKeepalive(
                    csms_ws, charge_point_id, self._logger
                ) as csms_keepalive,
            ):
                # Trigger BootNotification immediately so _cp_packet_cache is populated
                # for any snoop client that connects after the CP.  The CALLRESULT will
                # be intercepted in _process_cp_to_cpms_frame and not forwarded to CSMS.
                boot_task = asyncio.create_task(
                    self._send_boot_notification_trigger(cp_ws, charge_point_id)
                )
                self._background_tasks.add(boot_task)
                boot_task.add_done_callback(self._background_tasks.discard)

                # Relay in both directions until either side closes.
                tasks = [
                    asyncio.create_task(
                        self._relay(
                            cp_ws,
                            csms_ws,
                            source_name="CP",
                            target_name="CSMS",
                            cp_id=charge_point_id,
                            protocol=ws_subprotocol,
                            csms_keepalive=csms_keepalive,
                            trigger_cp_ws=cp_ws,
                        )
                    ),
                    asyncio.create_task(
                        self._relay(
                            csms_ws,
                            cp_ws,
                            source_name="CSMS",
                            target_name="CP",
                            cp_id=charge_point_id,
                            protocol=ws_subprotocol,
                            csms_keepalive=csms_keepalive,
                        )
                    ),
                ]

                try:
                    # Exit as soon as either relay direction closes so the other
                    # is not left waiting on a dead connection.  Using
                    # FIRST_COMPLETED means a CP disconnect during a reload
                    # immediately cancels the CSMS-side reader instead of
                    # blocking until the CSMS heartbeat timeout fires.
                    await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                finally:
                    # Cancel the boot trigger task so it does not outlive this
                    # connection and cannot pollute a reconnecting CP's state.
                    if not boot_task.done():
                        boot_task.cancel()
                    # Ensure both relay loops and the boot task terminate.
                    for task in tasks:
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(*tasks, boot_task, return_exceptions=True)

                    # Closing can take seconds, and the charger may reconnect
                    # meanwhile, so finish this session first.
                    self._end_session(cp_ws, charge_point_id)

                    # Politely close both websockets if still open.
                    for sock in (cp_ws, csms_ws):
                        await _close_ws(sock)

            register_identifier(charge_point_id)
            self._logger.info("Relay connection closed for charge point %s", charge_point_id)

        except Exception as err:  # noqa: BLE001
            register_identifier(charge_point_id)
            self._logger.error(
                "Unexpected error in relay for charge point %s: %s", charge_point_id, err
            )
        finally:
            # Already done above, unless the CSMS connect itself failed.
            self._end_session(cp_ws, charge_point_id)
            # Ensure the CP socket is closed even if the CSMS connect itself failed.
            await _close_ws(cp_ws)

    async def _relay(
        self,
        source_ws,
        target_ws,
        source_name: str,
        target_name: str,
        cp_id: str,
        protocol: str,
        csms_keepalive: keepalive.CSMSKeepalive,
        trigger_cp_ws=None,
    ) -> None:
        """Forward frames one direction and optionally mirror them to snoop.

        When trigger_cp_ws is set (CP→CSMS direction), TriggerMessage injection
        and MeterValues interception are active for sensor initialization.
        """
        _warn_count = 0
        _WARN_LIMIT = 100
        while True:
            try:
                message = await source_ws.recv()
                # Many other IDs may have been registered while waiting.  Register
                # again so the log lines below never show this one.
                register_identifier(cp_id)
            except websockets.exceptions.ConnectionClosed as err:
                register_identifier(cp_id)
                # The close details distinguish a peer-initiated close (received
                # code), a relay-initiated keepalive timeout (sent 1011) and an
                # abnormal TCP drop (no close frame, 1006).
                self._logger.info(
                    "Connection closed on %s side for CP %s: %s", source_name, cp_id, err
                )
                return
            if source_name == "CSMS":
                csms_keepalive.note_received()

            # Guard against malformed (non-list) OCPP frames before indexing.
            # Besides JSONDecodeError, json.loads() raises other ValueErrors, e.g.
            # for a huge integer, and RecursionError for deep nesting.
            try:
                json_message = json.loads(message)
            except (ValueError, RecursionError) as err:
                if _warn_count < _WARN_LIMIT:
                    self._logger.warning(
                        "Undecodable frame from %s for CP %s (dropping): %s", source_name, cp_id, err
                    )
                    _warn_count += 1
                continue

            # The message ID must be hashable to be looked up among pending triggers.
            # OCPP requires a string, but a number is let through as before.
            if (
                not isinstance(json_message, list)
                or len(json_message) < 3
                or isinstance(json_message[1], (list, dict))
            ):
                if _warn_count < _WARN_LIMIT:
                    self._logger.warning(
                        "Malformed OCPP frame from %s for CP %s (dropping): %r",
                        source_name,
                        cp_id,
                        json_message,
                    )
                    _warn_count += 1
                continue

            should_forward = True
            should_snoop = True
            if trigger_cp_ws is not None:
                cache_key = packet_cache.cache_key(json_message)
                if cache_key is not None:
                    packet_cache.store(
                        self._cp_packet_cache.setdefault(cp_id, {}),
                        cache_key,
                        MessageData(
                            event="Message",
                            sender="CP",
                            protocol=protocol,
                            cp_id=cp_id,
                            payload=json_message,
                        ),
                        len(message),
                    )
                should_forward, should_snoop = self._process_cp_to_cpms_frame(
                    json_message, cp_id, trigger_cp_ws
                )

            if should_forward:
                if target_name == "CSMS" and json_message[0] == 2:
                    csms_keepalive.note_request()
                try:
                    await target_ws.send(message)
                except websockets.exceptions.ConnectionClosed as err:
                    register_identifier(cp_id)
                    self._logger.info(
                        "Connection closed on %s side while relaying for CP %s: %s",
                        target_name,
                        cp_id,
                        err,
                    )
                    return

            if should_forward:
                register_identifier(cp_id)  # send() may have waited
                # Log the frame so standard HA debug logging captures all
                # relayed OCPP traffic without needing a snoop client.  idTags
                # and charger identifiers are masked by the logging filter.
                self._logger.debug(
                    "Relayed %s -> %s for CP %s: %s", source_name, target_name, cp_id, JsonLog(json_message)
                )

            if should_snoop:
                # Use _put_snoop() to handle QueueFull gracefully.
                self._put_snoop(
                    MessageData(
                        event="Message",
                        sender=source_name,
                        protocol=protocol,
                        cp_id=cp_id,
                        payload=json_message,
                    )
                )
