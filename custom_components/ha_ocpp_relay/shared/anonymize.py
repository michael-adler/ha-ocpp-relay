"""Mask personal identifiers and secrets in logs and recordings.

Three kinds of values are masked:

* idTags (RFID card numbers and other user tokens), shown as ``anon-tag-xxxx``.
* Identifiers of the charger itself: the charge point ID, which is often the
  serial number, the serial-number fields of BootNotification and the SIM
  identifiers (ICCID, IMSI), shown as ``anon-id-xxxx``.
* Secrets: values of settings whose name looks like a password or key, such as
  AuthorizationKey, and logins in URLs, shown as ``***``.

Decoded frames are masked field by field, which is reliable.  Text is masked
with regular expressions, which only recognize common forms.  Log OCPP frames as
JsonLog arguments, not as preformatted text, so that they are masked by field.

Each masked value is replaced with a short keyed hash of the original, so log
readers can still tell two cards or chargers apart.  The key is random, is never
stored or logged, and changes each time the process starts.  Without it, nobody
can recover a value by hashing candidate card or serial numbers.  The same value
therefore gets the same code only within one run of one process, not across
restarts or between separate tools.

Charge point IDs appear in many places besides OCPP payloads: websocket URL
paths, sensor unique IDs, MQTT topics and plain log arguments.  Code that
learns a CP ID calls register_identifier(), and from then on every occurrence
of that string in masked output is replaced.  Only the most recently registered
identifiers are kept, so long-running code registers an ID again before logging
it.  Registering is cheap and has no effect unless masking is active.
"""

from __future__ import annotations

import dataclasses
import hashlib
import hmac
import json
import logging
import os
import pkgutil
import re
import secrets
import threading
from collections import OrderedDict
from collections.abc import Callable
from typing import Any

from .models import MessageData, OCPPSensorData

# OCPP 1.6 uses idTag / parentIdTag.  OCPP 2.0.1 uses idToken objects of the form
# {"idToken": "<value>", "type": ...}, also nested as groupIdToken.  Only string
# values under these keys are masked, so the outer idToken object is walked into
# rather than replaced.
ID_TAG_KEYS = frozenset({"idTag", "parentIdTag", "idToken"})

# Charger identifiers: BootNotification serial numbers (1.6 and 2.0.1), SIM
# identifiers, and the cp_id field of snoop stream records.
IDENTIFIER_KEYS = frozenset({
    "chargePointSerialNumber",
    "chargeBoxSerialNumber",
    "meterSerialNumber",
    "serialNumber",
    "iccid",
    "imsi",
    "cp_id",
})

# Settings and fields whose name contains one of these hold a secret.
_SECRET_NAME = r"(?i:authorizationkey|password|passwd|passphrase|pwd|psk|secret)"
_SECRET_NAME_RE = re.compile(_SECRET_NAME)
# Fields holding the value of a setting in OCPP 1.6 and 2.0.1 messages.
_SETTING_VALUE_KEYS = frozenset({"value", "attributeValue"})
_SECRET_MASK = "***"

# How many levels of JSON inside JSON strings are decoded for masking.
_MAX_NESTED_JSON = 3

_TAG_PREFIX = "anon-tag-"
_ID_PREFIX = "anon-id-"
_HASH_CHARS = 4
# Per-process secret for the masking hash.  Never log or store it.
_HASH_KEY = secrets.token_bytes(32)
_MASKED_RE = re.compile(rf"^anon-(?:tag|id)-[0-9a-f]{{{_HASH_CHARS}}}$")

# Identifiers shorter than this are not registered for free-text replacement,
# where they would match unrelated text such as connector numbers.  They are
# still masked when they appear under a known key.
_MIN_REGISTERED_LEN = 4
# Longest identifier accepted as a CP ID or registered.  OCPP 2.0.1 allows 48
# characters.  The margin leaves room for vendor URLs with extra path segments.
MAX_IDENTIFIER_LEN = 128
# The relay accepts any short URL path as a CP ID, so bound the registry.  When
# it is full, the least recently registered identifier is dropped.
_MAX_REGISTERED = 100

# Log messages are masked on the event loop, and a charger can send frames of up
# to 1 MiB.  Longer messages are cut to this length so masking time is bounded.
MAX_LOG_LEN = 64 * 1024
# Cutting can split a value so that it is no longer recognized and masked.  This
# many characters before the cut are dropped after masking.  It must exceed the
# length of any real identifier: idTags have at most 255 characters.
_CUT_MARGIN = 512

# The patterns below run on text a charger controls, on the event loop.  Keep them
# linear: do not start a pattern with a repeat, and bound any gap in the middle.

# A quote, optionally escaped because the text is JSON inside a JSON string.
_QUOTE = r"""\\{0,7}["']"""
# What separates a key from its value: the key's closing quote and ":" or "=".
_SEP = rf"""(?:{_QUOTE})?\s*[:=]\s*"""
# A quoted value, in which JSON may escape "/", or a bare number.
_VALUE = (
    rf"""(?:(?P<vq>{_QUOTE})(?P<value>[^"'\\]*(?:\\/[^"'\\]*)*)(?P=vq)|(?P<num>\d+))"""
)

# Matches "key": "value" (JSON), 'key': 'value' (Python repr) and key='value'
# (keyword-style summaries).  The key is any name ending in idTag or idToken
# (either case of the leading "i"), which also catches keys whose start was cut
# off, e.g. by the websockets library shortening long frames in its debug log
# ('..."tIdTag": "..."').  The match starts at the "i": a leading \w* would add
# nothing to the output and takes quadratic time on long runs of letters.
_TAG_TEXT_RE = re.compile(rf"(?P<prefix>[iI]d(?:Tag|Token){_SEP})" + _VALUE)

_ID_TEXT_RE = re.compile(
    rf"(?P<prefix>\b(?:{'|'.join(sorted(IDENTIFIER_KEYS))}){_SEP})" + _VALUE
)

# A secret can contain anything, so match up to the closing quote, skipping
# escaped characters.
_SECRET_VALUE = (
    rf"""(?:(?P<sq>{_QUOTE})(?:\\.|[^\\])*?(?P=sq)|[^\s"'\\,;&(){{}}\[\]]+)"""
)
# The secret name is the key itself: "apnPassword": "..." or .../BasicAuthPassword='...'
_SECRET_FIELD_RE = re.compile(
    rf"(?P<prefix>{_SECRET_NAME}\w{{0,40}}{_SEP})" + _SECRET_VALUE, re.S
)
# The secret name is the value of another key: "key": "AuthorizationKey", "value": "..."
_SECRET_SETTING_RE = re.compile(
    rf"""(?P<prefix>{_SECRET_NAME}[^"'\\]{{0,60}}{_QUOTE}[^{{\n]{{0,100}}?"""
    rf"""(?:\bvalue|\battributeValue){_SEP})""" + _SECRET_VALUE,
    re.S,
)
# HTTP header in the websockets library's handshake log.
_AUTH_HEADER_RE = re.compile(r"(?P<prefix>(?i:\bauthorization:\s*(?:basic|bearer|digest)\s))[^\r\n]+")

# Field order of the OCPPSensorData repr: ..., unique_id='..._idtag', name='...', value='...'
_SENSOR_REPR_RE = re.compile(
    r"""(?P<prefix>unique_id=(?P<uq>["'])[^"']*_idtag(?P=uq), name=(?P<nq>["'])[^"']*(?P=nq), value=)"""
    + _VALUE
)

# user:password@ in a URL with any scheme, e.g. wss:// or ftp://.  JSON may escape
# the slashes.  The password can itself contain "@", so match up to the last one.
_URL_USERINFO_RE = re.compile(r"""(?P<prefix>:\\?/\\?/)[^/\s"']+@""")

# HTTP request line of a websocket handshake, as logged by the websockets
# library ("< GET /CP-ID HTTP/1.1").  The charger's ID is the last path segment.
# This line is logged before the relay sees the connection, so the segment is
# registered here.
_REQUEST_LINE_RE = re.compile(r"(?P<prefix>\bGET \S*/)(?P<value>[^/\s?]+)(?P<suffix> HTTP/)")


# Frame preview logged by the websockets library at debug level:
#   < TEXT '[2, "b1", "BootNotification", {"chargeP...i": "2040..."}]' [240 bytes]
# Long frames are shortened by cutting out the middle and inserting "...".  The
# cut can split keys and values, so neither key-based nor value-based masking
# is reliable on what remains.
_FRAME_PREVIEW_RE = re.compile(r"^(?P<head>[<>] (?:TEXT|BINARY) ')(?P<body>.*)(?P<tail>' \[\d+ bytes\])$", re.S)
# The start of an OCPP frame: message type, message ID and, for CALLs, the action.
_FRAME_START_RE = re.compile(r"""^\[\s*\d\s*,\s*"[^"]*"(?:\s*,\s*"\w+")?""")


def _shorten_truncated_preview(text: str) -> str:
    """Keep only the OCPP frame start of a shortened websockets frame preview."""
    match = _FRAME_PREVIEW_RE.match(text)
    if match is None or "..." not in match.group("body"):
        return text
    start = _FRAME_START_RE.match(match.group("body"))
    kept = start.group(0) if start else ""
    return f"{match.group('head')}{kept}, ...{match.group('tail')}"


def _digest(value: str) -> str:
    return hmac.new(_HASH_KEY, value.encode("utf-8", "surrogatepass"), hashlib.sha256).hexdigest()[:_HASH_CHARS]


def mask_id_tag(tag: str) -> str:
    """Return a masked stand-in for one idTag value, consistent within this process.

    Already-masked and empty values are returned unchanged, so masking is
    idempotent when more than one filter sees the same record.
    """
    if not tag or _MASKED_RE.match(tag):
        return tag
    return f"{_TAG_PREFIX}{_digest(tag)}"


def mask_identifier(value: str) -> str:
    """Return a masked stand-in for a charger identifier, consistent within this process."""
    if not value or _MASKED_RE.match(value):
        return value
    return f"{_ID_PREFIX}{_digest(value)}"


class _IdentifierRegistry:
    """Thread-safe LRU set of identifiers to replace wherever they appear in text."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        # Ordered from least to most recently registered.
        self._values: OrderedDict[str, None] = OrderedDict()
        # Compiled on first use after a change; None means it must be rebuilt.
        self._pattern: re.Pattern | None = None

    def add(self, value: Any) -> None:
        if (
            not isinstance(value, str)
            or not _MIN_REGISTERED_LEN <= len(value) <= MAX_IDENTIFIER_LEN
            or _MASKED_RE.match(value)
        ):
            return
        with self._lock:
            if value in self._values:
                self._values.move_to_end(value)
                return
            if len(self._values) >= _MAX_REGISTERED:
                self._values.popitem(last=False)
            self._values[value] = None
            self._pattern = None

    def _current_pattern(self) -> re.Pattern | None:
        """Return the pattern for all registered values, or None if there are none."""
        with self._lock:
            if self._pattern is None and self._values:
                # Longest first, so an ID that contains another ID is replaced whole.
                alternatives = "|".join(
                    re.escape(v) for v in sorted(self._values, key=len, reverse=True)
                )
                # Require non-alphanumeric neighbors so an ID is not replaced inside
                # a longer word.  Underscores and path separators count as
                # boundaries, so "OCPP_<id>_1_idtag" and "/ocpp/<id>" are matched.
                self._pattern = re.compile(
                    rf"(?<![A-Za-z0-9])(?:{alternatives})(?![A-Za-z0-9])"
                )
            return self._pattern

    def clear(self) -> None:
        with self._lock:
            self._values.clear()
            self._pattern = None

    def mask(self, text: str) -> str:
        pattern = self._current_pattern()
        if pattern is None:
            return text
        return pattern.sub(lambda m: mask_identifier(m.group(0)), text)


_registry = _IdentifierRegistry()


def register_identifier(value: Any) -> None:
    """Mask *value* wherever it appears in masked output.

    Call this as soon as a charge point ID is known, before it is logged.  Call
    it again before later log lines, since other identifiers may have displaced
    it.  Registering a known value only marks it as recently used.
    """
    _registry.add(value)


def clear_registered_identifiers() -> None:
    """Forget all registered identifiers (for tests)."""
    _registry.clear()


def anonymize_payload(obj: Any, *, mask_strings: bool = True) -> Any:
    """Return a copy of a decoded OCPP frame, payload or snoop record with identifiers masked.

    With mask_strings=False, only values under known keys are masked, and other
    strings are left for the caller to mask.
    """
    return _anonymize_node(obj, mask_strings, _MAX_NESTED_JSON)


def _anonymize_node(obj: Any, mask_strings: bool, nested_json: int) -> Any:
    if isinstance(obj, dict):
        # Register identifiers first so that other strings in the same object
        # that mention them are masked too.
        for key, value in obj.items():
            if key in IDENTIFIER_KEYS:
                register_identifier(value)
        is_secret = _names_secret_setting(obj)
        return {
            key: _mask_setting_value(value)
            if (is_secret and key in _SETTING_VALUE_KEYS)
            else _mask_variable_attributes(value)
            if (is_secret and key == "variableAttribute")
            else _anonymize_value(key, value, mask_strings, nested_json)
            for key, value in obj.items()
        }
    if isinstance(obj, list):
        return [_anonymize_node(item, mask_strings, nested_json) for item in obj]
    if isinstance(obj, str) and mask_strings:
        return _anonymize_string(obj, nested_json)
    return obj


def _anonymize_value(key: Any, value: Any, mask_strings: bool, nested_json: int) -> Any:
    if isinstance(value, (str, int)) and not isinstance(value, bool):
        if key in ID_TAG_KEYS:
            return mask_id_tag(str(value))
        if key in IDENTIFIER_KEYS:
            return mask_identifier(str(value))
        if isinstance(key, str) and _SECRET_NAME_RE.search(key):
            return _mask_setting_value(value)
    return _anonymize_node(value, mask_strings, nested_json)


def _names_secret_setting(obj: dict) -> bool:
    """Return whether a dict describes a setting whose value is a secret.

    OCPP 1.6 has {"key": <name>, "value": ...}.  OCPP 2.0.1 has
    {"variable": {"name": <name>}, "attributeValue": ...}, and in reports
    {"variable": {...}, "variableAttribute": [{"value": ...}]}.
    """
    variable = obj.get("variable")
    names = (obj.get("key"), variable.get("name") if isinstance(variable, dict) else None)
    return any(isinstance(name, str) and _SECRET_NAME_RE.search(name) for name in names)


def _mask_setting_value(value: Any) -> Any:
    return value if value is None or value == "" else _SECRET_MASK


def _mask_variable_attributes(attributes: Any) -> Any:
    """Mask the values in the variableAttribute list of a secret 2.0.1 variable."""
    if not isinstance(attributes, list):
        return _mask_setting_value(attributes)
    return [
        {k: _mask_setting_value(v) if k in _SETTING_VALUE_KEYS else v for k, v in item.items()}
        if isinstance(item, dict)
        else _mask_setting_value(item)
        for item in attributes
    ]


def _anonymize_string(text: str, nested_json: int) -> str:
    """Mask a string field, decoding it first if it holds JSON, as DataTransfer often does."""
    if nested_json > 0 and text.lstrip()[:1] in ("{", "["):
        try:
            decoded = json.loads(text)
        except (ValueError, RecursionError):
            pass
        else:
            masked = _anonymize_node(decoded, True, nested_json - 1)
            return text if masked == decoded else json.dumps(masked)
    return _mask_text(text)


class JsonLog:
    """Logging argument that formats a decoded frame as JSON.

    Encoding is deferred until the record is written, and masking sees the
    decoded frame rather than text.
    """

    __slots__ = ("obj",)

    def __init__(self, obj: Any) -> None:
        self.obj = obj

    def __str__(self) -> str:
        return json.dumps(self.obj)

    __repr__ = __str__


def _mask_match(match: re.Match, mask: Callable[[str], str]) -> str:
    """Replace the _VALUE part of a match."""
    if match.group("num") is not None:
        return match.group("prefix") + mask(match.group("num"))
    vq = match.group("vq")
    # Undo JSON's optional escaping of "/" so the value gets its usual code.
    value = match.group("value").replace("\\/", "/")
    return f"{match.group('prefix')}{vq}{mask(value)}{vq}"


def _mask_tag_match(match: re.Match) -> str:
    return _mask_match(match, mask_id_tag)


def _mask_and_register(value: str) -> str:
    register_identifier(value)
    return mask_identifier(value)


def _mask_id_match(match: re.Match) -> str:
    return _mask_match(match, _mask_and_register)


def _mask_secret_match(match: re.Match) -> str:
    quote = match.group("sq") or ""
    return f"{match.group('prefix')}{quote}{_SECRET_MASK}{quote}"


def _mask_request_line(match: re.Match) -> str:
    value = match.group("value")
    register_identifier(value)
    return f"{match.group('prefix')}{mask_identifier(value)}{match.group('suffix')}"


def anonymize_text(text: str) -> str:
    """Mask idTags, charger identifiers and secrets in free text."""
    return _mask_text(_shorten_truncated_preview(text))


def _mask_text(text: str) -> str:
    text = _TAG_TEXT_RE.sub(_mask_tag_match, text)
    text = _SENSOR_REPR_RE.sub(_mask_tag_match, text)
    text = _ID_TEXT_RE.sub(_mask_id_match, text)
    text = _REQUEST_LINE_RE.sub(_mask_request_line, text)
    text = _SECRET_SETTING_RE.sub(_mask_secret_match, text)
    text = _SECRET_FIELD_RE.sub(_mask_secret_match, text)
    text = _AUTH_HEADER_RE.sub(rf"\g<prefix>{_SECRET_MASK}", text)
    text = _URL_USERINFO_RE.sub(rf"\g<prefix>{_SECRET_MASK}@", text)
    return _registry.mask(text)


def _anonymize_log_text(text: str) -> str:
    """Mask a log message, shortening it first if it is very long."""
    if len(text) <= MAX_LOG_LEN:
        return anonymize_text(text)
    masked = anonymize_text(text[:MAX_LOG_LEN])[:-_CUT_MARGIN]
    return f"{masked}... [truncated, {len(text)} characters]"


def anonymize_message_data(msg: MessageData, *, mask_strings: bool = True) -> MessageData:
    """Return a copy of a snoop stream message with identifiers masked."""
    register_identifier(msg.cp_id)
    return dataclasses.replace(
        msg,
        cp_id=mask_identifier(msg.cp_id) if msg.cp_id else msg.cp_id,
        payload=anonymize_payload(msg.payload, mask_strings=mask_strings),
    )


def anonymize_sensor(data: OCPPSensorData) -> OCPPSensorData:
    """Return a copy of a sensor reading with its CP ID and any idTag value masked.

    The CP ID is masked in every field, including unique_id, name and topic.
    """
    register_identifier(data.cp_id)
    masked = dataclasses.replace(
        data,
        **{
            f.name: _registry.mask(getattr(data, f.name))
            for f in dataclasses.fields(data)
            if isinstance(getattr(data, f.name), str)
        },
    )
    if data.unique_id.endswith("_idtag") and isinstance(data.value, (str, int)):
        masked = dataclasses.replace(masked, value=mask_id_tag(str(data.value)))
    return masked


class IdentifierMaskingFilter(logging.Filter):
    """Logging filter that masks idTags, charger identifiers and secrets."""

    def filter(self, record: logging.LogRecord) -> bool:
        """Rewrite the record's message in place; never drop records."""
        if isinstance(record.args, tuple) and record.args:
            record.args = tuple(_safely_anonymize_arg(arg) for arg in record.args)
        try:
            message = record.getMessage()
        except Exception:  # noqa: BLE001
            # Leave malformed records for the logging machinery to report.
            return True
        masked = _anonymize_log_text(message)
        if masked != message:
            record.msg = masked
            record.args = None
        return True


def _safely_anonymize_arg(arg: Any) -> Any:
    """Mask an argument, or drop it if it can't be masked, e.g. if nested too deeply.

    An exception here would propagate to the code that is logging.
    """
    try:
        return _anonymize_arg(arg)
    except Exception as err:  # noqa: BLE001
        return f"<not logged: {type(err).__name__} while masking>"


def _anonymize_arg(arg: Any) -> Any:
    """Mask structured log arguments before they are formatted."""
    if isinstance(arg, OCPPSensorData):
        return anonymize_sensor(arg)
    if isinstance(arg, (JsonLog, MessageData, dict, list)):
        # For very long arguments, leave plain strings to the masking of the
        # formatted message, which is shortened first.
        mask_strings = len(repr(arg)) <= MAX_LOG_LEN
        if isinstance(arg, JsonLog):
            return JsonLog(anonymize_payload(arg.obj, mask_strings=mask_strings))
        if isinstance(arg, MessageData):
            return anonymize_message_data(arg, mask_strings=mask_strings)
        return anonymize_payload(arg, mask_strings=mask_strings)
    return arg


def _has_masking_filter(filterer: logging.Filterer) -> bool:
    return any(isinstance(existing, IdentifierMaskingFilter) for existing in filterer.filters)


def install_masking_on_handlers(logger: logging.Logger | None = None) -> None:
    """Mask identifiers in everything written by *logger*'s handlers (default: root).

    Handler-level filters see records propagated from every logger, including
    third-party libraries such as websockets.
    """
    logger = logger or logging.getLogger()
    for handler in logger.handlers:
        if not _has_masking_filter(handler):
            handler.addFilter(IdentifierMaskingFilter())


def package_logger_names(package_name: str, package_path: list[str]) -> list[str]:
    """Return the logger names of a package and all of its modules.

    Names follow the logging.getLogger(__name__) convention.  Modules are
    discovered from the filesystem without importing them, so this is safe to
    call during package import.  It does blocking directory reads, so call it
    at import time (or in an executor), not on an event loop.
    """
    names = [package_name]
    # pkgutil.walk_packages would import each subpackage to recurse into it;
    # recurse on paths instead so this is safe to call during package import.
    pending = [(package_name, list(package_path))]
    while pending:
        prefix, paths = pending.pop()
        for info in pkgutil.iter_modules(paths, prefix=f"{prefix}."):
            names.append(info.name)
            if info.ispkg:
                leaf = info.name.rsplit(".", 1)[1]
                pending.append((info.name, [os.path.join(p, leaf) for p in paths]))
    return names


def install_masking_on_loggers(names: list[str]) -> None:
    """Mask identifiers in records logged directly on each named logger.

    Logger-level filters only apply to records created on that exact logger,
    not on its children, so every module's logger needs its own filter.
    """
    for name in names:
        module_logger = logging.getLogger(name)
        if not _has_masking_filter(module_logger):
            module_logger.addFilter(IdentifierMaskingFilter())
