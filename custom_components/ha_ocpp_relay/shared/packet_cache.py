"""Cache of the latest BootNotification and StatusNotification messages of a charge point.

The relay replays these to snoop clients that connect while a charger is already
connected, and ocpp-snoop2another-csms replays them to its CSMS on request.  Both
use a plain dict from cache key to message.  A charger controls the messages, so
the number and size of cached entries is limited.
"""

from __future__ import annotations

from typing import Any

BOOT_KEY = "BootNotification"
STATUS_PREFIX = "StatusNotification:"

# Far more connectors than a real charge point has.
MAX_STATUS_ENTRIES = 64
# Longest message that is cached, in characters.  Real ones are a few hundred.
MAX_CACHED_LEN = 16 * 1024


def cache_key(frame: list) -> str | None:
    """Return the cache key for a decoded OCPP frame, or None if it is not cached.

    OCPP 1.6 numbers connectors within the charge point.  OCPP 2.0.1 numbers them
    within each EVSE, so there the key includes both.
    """
    if len(frame) < 3 or frame[0] != 2:
        return None
    if frame[2] == "BootNotification":
        return BOOT_KEY
    if frame[2] == "StatusNotification" and len(frame) >= 4 and isinstance(frame[3], dict):
        connector_id = frame[3].get("connectorId", 0)
        if "evseId" in frame[3]:
            return f"{STATUS_PREFIX}{frame[3]['evseId']}:{connector_id}"
        return f"{STATUS_PREFIX}{connector_id}"
    return None


def store(cache: dict[str, Any], key: str, value: Any, length: int) -> None:
    """Store one message, dropping the least recently updated status if there are too many.

    *length* is the length of the encoded message.  Longer ones than any real
    charger sends are not cached.
    """
    if length > MAX_CACHED_LEN:
        return
    cache.pop(key, None)  # move an updated entry to the end
    cache[key] = value
    status_keys = [k for k in cache if k.startswith(STATUS_PREFIX)]
    if len(status_keys) > MAX_STATUS_ENTRIES:
        del cache[status_keys[0]]


def replay_order(key: str) -> tuple:
    """Sort key: BootNotification first, then statuses by EVSE and connector.

    Comparing the length of each part first puts numbers in numeric order
    without assuming that a charger sent a number.
    """
    return (key != BOOT_KEY, [(len(part), part) for part in key.split(":")])
