"""WebSocket keepalive for connections to a CSMS.

A WebSocket peer must answer pings, but some CSMSs never do, although they answer
OCPP messages (issue #9).  The keepalive of the websockets library closes such a
connection again and again.  CSMSKeepalive replaces it.  A missing pong only
counts as a failure on a connection that has answered a ping before:

- Strict mode, once a pong was received: the connection is closed if neither a
  pong nor any message arrives within PING_TIMEOUT seconds of a ping.
- Lenient mode, if the first ping is not answered in time: missing pongs are
  ignored.  The connection is closed if the CSMS stops answering OCPP requests.
  Pings are still sent, so that the operating system notices a dead link.

The mode is found separately for each connection.  A late pong ends lenient mode.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging

import websockets.exceptions

from .anonymize import register_identifier

# Same as the defaults of the websockets library.
PING_INTERVAL = 20.0
PING_TIMEOUT = 20.0

# The websockets library keeps every unanswered ping in memory until the
# connection closes, so send fewer of them in lenient mode.
LENIENT_PING_INTERVAL = 60.0

# In lenient mode, close the connection if at least MIN_IGNORED_REQUESTS requests
# were sent, the first of them more than REQUEST_TIMEOUT seconds ago, and nothing
# has been received since.  A single request is not enough: a CSMS that ignores
# one type of message would otherwise be disconnected again and again.
REQUEST_TIMEOUT = 120.0
MIN_IGNORED_REQUESTS = 2
_REQUEST_CHECK_INTERVAL = 5.0

# Arguments for websockets.connect() on a connection that uses CSMSKeepalive.
# A CSMS that ignores pings may ignore close frames too, so don't wait for the
# reply as long as the library does by default (10 s).
CONNECT_OPTIONS = {"ping_interval": None, "close_timeout": 2.0}


class CSMSKeepalive:
    """Monitor one CSMS connection while used as an async context manager."""

    def __init__(self, ws, cp_id: str, logger: logging.Logger) -> None:
        """Prepare to monitor *ws*, the CSMS connection of charge point *cp_id*."""
        self._ws = ws
        self._cp_id = cp_id
        self._logger = logger
        self._loop = asyncio.get_running_loop()
        self._task: asyncio.Task | None = None
        self._ponged = False
        self._lenient = False
        self._last_received = self._loop.time()
        # Requests sent since anything was last received.
        self._open_requests = 0
        self._first_open_request = 0.0

    async def __aenter__(self) -> CSMSKeepalive:
        """Start sending pings."""
        self._task = asyncio.create_task(self._run())
        return self

    async def __aexit__(self, *exc_info) -> None:
        """Stop sending pings."""
        self._task.cancel()
        await asyncio.gather(self._task, return_exceptions=True)

    @property
    def lenient(self) -> bool:
        """Return True while missing pongs are ignored."""
        return self._lenient

    def note_received(self) -> None:
        """Record that a message arrived from the CSMS."""
        self._last_received = self._loop.time()
        self._open_requests = 0

    def note_request(self) -> None:
        """Record that an OCPP request (CALL) is about to be sent to the CSMS."""
        if self._open_requests == 0:
            self._first_open_request = self._loop.time()
        self._open_requests += 1

    def _on_pong(self, pong: asyncio.Future) -> None:
        """Handle the end of a ping: a pong, or an exception if the connection closed."""
        if pong.cancelled() or pong.exception() is not None:
            return
        self._ponged = True
        self.note_received()
        if self._lenient:
            self._lenient = False
            register_identifier(self._cp_id)
            self._logger.info(
                "CSMS answered a WebSocket ping for CP %s; checking for missing pongs again",
                self._cp_id,
            )

    async def _run(self) -> None:
        """Send pings until the connection closes."""
        with contextlib.suppress(websockets.exceptions.ConnectionClosed):
            while True:
                sent_at = self._loop.time()
                pong = await self._ws.ping()
                pong.add_done_callback(self._on_pong)
                await asyncio.wait([pong], timeout=PING_TIMEOUT)
                if pong.done():
                    await asyncio.sleep(sent_at + PING_INTERVAL - self._loop.time())
                elif not self._ponged:
                    self._enter_lenient_mode()
                    await self._wait_lenient(sent_at + LENIENT_PING_INTERVAL)
                elif self._last_received < sent_at:
                    await self._ws.close(1011, "keepalive ping timeout")
                    return
                # Otherwise a message arrived after the ping.  Ping again at once,
                # so that a link that failed after that is still noticed quickly.

    def _enter_lenient_mode(self) -> None:
        """Ignore missing pongs from now on, and log this once per connection."""
        if self._lenient:
            return
        self._lenient = True
        register_identifier(self._cp_id)
        self._logger.warning(
            "CSMS did not answer a WebSocket ping for CP %s within %.0f s; switching to"
            " lenient mode, which ignores missing pongs on this connection",
            self._cp_id,
            PING_TIMEOUT,
        )

    async def _wait_lenient(self, until: float) -> None:
        """Wait until the next ping is due, watching for ignored OCPP requests."""
        while self._lenient and (remaining := until - self._loop.time()) > 0:
            if (
                self._open_requests >= MIN_IGNORED_REQUESTS
                and self._loop.time() - self._first_open_request > REQUEST_TIMEOUT
            ):
                await self._ws.close(1011, "OCPP request timeout")
                return
            await asyncio.sleep(min(remaining, _REQUEST_CHECK_INTERVAL))
