"""Verify idTag masking in payloads, free text and log records."""

import hashlib
import json
import logging
import time

import pytest

from custom_components.ha_ocpp_relay.shared import anonymize
from custom_components.ha_ocpp_relay.shared.anonymize import (
    IdentifierMaskingFilter,
    anonymize_payload,
    anonymize_text,
    clear_registered_identifiers,
    install_masking_on_loggers,
    package_logger_names,
    mask_id_tag,
    mask_identifier,
    register_identifier,
)
from custom_components.ha_ocpp_relay.shared.models import MessageData, OCPPSensorData

TAG = "050CCD9E810000"
OTHER_TAG = "050CCD9E820000"
CP_ID = "AE0012345678901234"


@pytest.fixture(autouse=True)
def _fresh_state(monkeypatch):
    # Codes are only 4 hex digits, so with a random key two different values
    # could occasionally collide.  A fixed key keeps the tests deterministic.
    monkeypatch.setattr(anonymize, "_HASH_KEY", b"test key")
    clear_registered_identifiers()
    yield
    clear_registered_identifiers()


def test_mask_is_stable_distinct_and_idempotent():
    masked = mask_id_tag(TAG)
    assert masked == mask_id_tag(TAG)
    assert masked != mask_id_tag(OTHER_TAG)
    assert TAG not in masked
    assert mask_id_tag(masked) == masked
    assert mask_id_tag("") == ""


def test_mask_depends_on_secret_key(monkeypatch):
    """Without the key, hashing candidate values must not reproduce the codes."""
    tags = [f"{i:04d}" for i in range(20)]
    before = [mask_id_tag(t) for t in tags]
    unkeyed = [f"anon-tag-{hashlib.sha256(t.encode()).hexdigest()[:4]}" for t in tags]
    assert before != unkeyed
    monkeypatch.setattr(anonymize, "_HASH_KEY", b"another key")
    assert [mask_id_tag(t) for t in tags] != before


def test_payload_ocpp16_and_201():
    frame16 = [2, "1", "StartTransaction", {"connectorId": 1, "idTag": TAG, "meterStart": 0}]
    result16 = [3, "1", {"idTagInfo": {"status": "Accepted", "parentIdTag": OTHER_TAG}}]
    frame201 = [2, "2", "TransactionEvent", {
        "idToken": {"idToken": TAG, "type": "ISO14443"},
        "groupIdToken": {"idToken": OTHER_TAG, "type": "Central"},
    }]
    masked = json.dumps([anonymize_payload(f) for f in (frame16, result16, frame201)])
    assert TAG not in masked and OTHER_TAG not in masked
    assert mask_id_tag(TAG) in masked and mask_id_tag(OTHER_TAG) in masked
    # Non-tag fields survive and the input is not modified.
    assert anonymize_payload(frame16)[3]["meterStart"] == 0
    assert frame16[3]["idTag"] == TAG


def test_text_forms():
    raw_json = json.dumps([2, "1", "Authorize", {"idTag": TAG}])
    raw_201 = json.dumps({"idToken": {"idToken": TAG, "type": "ISO14443"}})
    py_repr = repr({"connectorId": 1, "idTag": TAG})
    summary = f"connector=1 idTag={TAG!r}"
    sensor = repr(OCPPSensorData(
        cp_id="CP1", topic="1/idtag", unique_id="OCPP_CP1_1_idtag",
        name="C1 Id Tag CP CP1", value=TAG,
    ))
    for text in (raw_json, raw_201, py_repr, summary, sensor):
        masked = anonymize_text(text)
        assert TAG not in masked, text
        assert mask_id_tag(TAG) in masked, text
    assert anonymize_text("no tags here") == "no tags here"


def _record(msg, *args):
    return logging.LogRecord("test", logging.DEBUG, __file__, 1, msg, args, None)


def test_filter_masks_formatted_and_structured_args():
    flt = IdentifierMaskingFilter()

    rec = _record("Relayed CP -> CSMS: %s", json.dumps([2, "1", "Authorize", {"idTag": TAG}]))
    assert flt.filter(rec)
    assert TAG not in rec.getMessage()

    sensor = OCPPSensorData(
        cp_id="CP1", topic="1/idtag", unique_id="OCPP_CP1_1_idtag", name="n", value=TAG
    )
    rec = _record("Publishing %s", sensor)
    flt.filter(rec)
    assert TAG not in rec.getMessage()
    assert sensor.value == TAG  # the caller's object is not mutated

    msg = MessageData(event="Message", sender="CP", payload=[2, "1", "Authorize", {"idTag": TAG}])
    rec = _record("Handle %s and %d", msg, 7)
    flt.filter(rec)
    assert TAG not in rec.getMessage()
    assert rec.getMessage().endswith(" and 7")


def _integration_logger_names():
    return package_logger_names(
        "custom_components.ha_ocpp_relay", [str(anonymize.__file__).rsplit("/shared/", 1)[0]]
    )


def test_truncated_websockets_frame_log():
    # websockets shortens long frames in its debug log, cutting keys mid-name.
    text = '''< TEXT '[3, "a1", {"idTagInfo": {"status": "Accepted", ...tIdTag": "PARENT123"}}]' [76 bytes]'''
    masked = anonymize_text(text)
    assert "PARENT123" not in masked
    assert masked == '''< TEXT '[3, "a1", ...' [76 bytes]'''


def test_package_loggers_get_filter(caplog):
    names = _integration_logger_names()
    assert "custom_components.ha_ocpp_relay.relay.core" in names
    assert "custom_components.ha_ocpp_relay.snoop.parser" in names
    install_masking_on_loggers(names)
    core_logger = logging.getLogger("custom_components.ha_ocpp_relay.relay.core")
    assert any(isinstance(f, IdentifierMaskingFilter) for f in core_logger.filters)

    # Installing twice must not stack filters.
    count = len(core_logger.filters)
    install_masking_on_loggers(names)
    assert len(core_logger.filters) == count

    with caplog.at_level(logging.DEBUG, logger=core_logger.name):
        core_logger.debug("frame %s", json.dumps({"idTag": TAG}))
    assert TAG not in caplog.text
    assert mask_id_tag(TAG) in caplog.text


def test_identifier_mask_is_distinct_from_tag_mask():
    assert mask_identifier(CP_ID).startswith("anon-id-")
    assert mask_id_tag(TAG).startswith("anon-tag-")
    assert mask_identifier(CP_ID) == mask_identifier(CP_ID)
    assert mask_identifier(mask_identifier(CP_ID)) == mask_identifier(CP_ID)


def test_boot_notification_identifiers_masked():
    boot16 = [2, "1", "BootNotification", {
        "chargePointVendor": "Autel", "chargePointModel": "MaxiChargerAC",
        "chargePointSerialNumber": CP_ID, "chargeBoxSerialNumber": "BOX123456",
        "meterSerialNumber": "MTR123456", "iccid": "8931440400012345678", "imsi": "204080123456789",
        "firmwareVersion": "2.4.3.0",
    }]
    boot201 = [2, "2", "BootNotification", {
        "reason": "PowerUp",
        "chargingStation": {"model": "M", "vendorName": "V", "serialNumber": CP_ID,
                            "modem": {"iccid": "8931440400012345678", "imsi": "204080123456789"}},
    }]
    for frame in (boot16, boot201):
        for text in (json.dumps(anonymize_payload(frame)), anonymize_text(json.dumps(frame))):
            for secret in (CP_ID, "BOX123456", "MTR123456", "8931440400012345678", "204080123456789"):
                assert secret not in text, (secret, text)
            assert mask_identifier(CP_ID) in text
            # Non-identifying fields are kept.
            assert ("2.4.3.0" in text) or ("PowerUp" in text)


def test_registered_cp_id_masked_everywhere():
    register_identifier(CP_ID)
    lines = [
        f"Charge point connected: {CP_ID} (protocol=ocpp1.6)",
        f"Connecting charge point {CP_ID} to upstream CSMS at ws://ocpp.example.nl/1.6/vattenfall/{CP_ID}",
        f"Publishing data to topic ocpp/{CP_ID}/1/power",
        f"unique_id='OCPP_{CP_ID}_1_idtag'",
    ]
    for line in lines:
        masked = anonymize_text(line)
        assert CP_ID not in masked, line
        assert mask_identifier(CP_ID) in masked, line
    # A longer word that merely contains the ID is left alone.
    assert anonymize_text(f"X{CP_ID}9") == f"X{CP_ID}9"


def test_short_ids_not_registered_but_keyed_values_masked():
    register_identifier("CP1")
    assert anonymize_text("connector 1 on CP1") == "connector 1 on CP1"
    assert "CP1" not in anonymize_text('{"cp_id": "CP1"}')


def test_url_credentials_and_handshake_request_line():
    masked = anonymize_text("Connecting to wss://user:secret@csms.example.com/ocpp/X")
    assert "user" not in masked and "secret" not in masked
    assert "wss://***@csms.example.com" in masked

    # The websockets library logs the handshake before the relay sees the CP.
    masked = anonymize_text(f"< GET /{CP_ID} HTTP/1.1")
    assert CP_ID not in masked
    # ...and the ID is then known for later lines.
    assert CP_ID not in anonymize_text(f"Charge point connected: {CP_ID}")


def test_snoop_record_masked_consistently():
    record = {
        "event": "Message", "sender": "CP", "protocol": "ocpp1.6", "cp_id": CP_ID,
        "payload": [2, "1", "StartTransaction", {"connectorId": 1, "idTag": TAG}],
        "timestamp": "2026-11-15T09:52:47Z",
    }
    masked = anonymize_payload(record)
    assert masked["cp_id"] == mask_identifier(CP_ID)
    assert masked["payload"][3]["idTag"] == mask_id_tag(TAG)
    assert record["cp_id"] == CP_ID  # input untouched
    # Registered by the record, so later free text is masked too.
    assert CP_ID not in anonymize_text(f"for CP {CP_ID}")


def test_filter_masks_cp_id_in_structured_args():
    flt = IdentifierMaskingFilter()
    sensor = OCPPSensorData(
        cp_id=CP_ID, topic="1/power", unique_id=f"OCPP_{CP_ID}_1_power",
        name=f"C1 Power CP {CP_ID}", value=7.2,
    )
    rec = _record("Publishing data %s to topic %s", sensor, f"ocpp/{CP_ID}/1/power")
    flt.filter(rec)
    assert CP_ID not in rec.getMessage()
    assert "value=7.2" in rec.getMessage()


def test_truncated_frame_preview_keeps_only_frame_start():
    # The cut leaves a key fragment ('i"') that cannot be recognized.
    text = '''< TEXT '[2, "b1", "BootNotification", {"chargePointVend...i": "204080123456789"}]' [240 bytes]'''
    masked = anonymize_text(text)
    assert "204080123456789" not in masked
    assert masked == '''< TEXT '[2, "b1", "BootNotification", ...' [240 bytes]'''
    # Complete previews are masked normally, not shortened.
    full = '''> TEXT '[2, "a1", "Authorize", {"idTag": "050CCD9E810000"}]' [51 bytes]'''
    assert anonymize_text(full) == full.replace("050CCD9E810000", mask_id_tag("050CCD9E810000"))


def test_payload_with_non_string_keys():
    payload = {1: 2, None: "x", "idTag": TAG}
    assert anonymize_payload(payload) == {1: 2, None: "x", "idTag": mask_id_tag(TAG)}


def test_registry_flood_does_not_block_new_ids():
    for i in range(5000):
        register_identifier(f"junk{i:05d}")
    register_identifier(CP_ID)
    assert CP_ID not in anonymize_text(f"Charge point connected: {CP_ID}")
    assert len(anonymize._registry._values) == anonymize._MAX_REGISTERED


def test_reregistering_keeps_id_masked_during_flood():
    register_identifier(CP_ID)
    for i in range(1000):
        register_identifier(f"junk{i:05d}")
        if i % 50 == 0:
            register_identifier(CP_ID)
    assert CP_ID not in anonymize_text(f"Relayed for CP {CP_ID}")


def test_overlong_values_not_registered():
    register_identifier("x" * (anonymize.MAX_IDENTIFIER_LEN + 1))
    assert not anonymize._registry._values


def test_masking_long_word_is_not_quadratic():
    # Quadratic matching takes about half a minute at this length.
    start = time.perf_counter()
    anonymize_text("a" * anonymize.MAX_LOG_LEN)
    assert time.perf_counter() - start < 5


@pytest.mark.parametrize("as_args", [False, True])
def test_huge_log_message_is_masked_quickly_and_shortened(as_args):
    # Identifiers chosen to make the registry pattern slow on runs of dashes.
    for i in range(100):
        register_identifier("-" * (27 + i) + "z")
    frame = [{"idTag": TAG}, "-" * 2**20]
    rec = _record("Malformed: %r", frame) if as_args else _record(f"Malformed: {frame!r}")
    start = time.perf_counter()
    IdentifierMaskingFilter().filter(rec)
    assert time.perf_counter() - start < 5
    message = rec.getMessage()
    assert TAG not in message
    assert mask_id_tag(TAG) in message
    assert len(message) <= anonymize.MAX_LOG_LEN
    assert "[truncated, " in message
    # A second filter, e.g. on a handler, leaves the message alone.
    IdentifierMaskingFilter().filter(rec)
    assert rec.getMessage() == message


@pytest.mark.parametrize("form", ['{"idTag": "%s"}', "for CP %s now", "wss://user:%s@host/"])
def test_cut_inside_a_value_does_not_leak_it(form):
    secret = CP_ID
    register_identifier(secret)
    text = form % secret
    # Place the cut at every position in and around the value.
    for offset in range(len(text) + 1):
        padding = " " * (anonymize.MAX_LOG_LEN - offset)
        rec = _record(padding + text + " " * 100)
        IdentifierMaskingFilter().filter(rec)
        assert secret[:4] not in rec.getMessage(), offset


def test_long_message_without_identifiers_is_untouched_below_limit():
    text = "x " * (anonymize.MAX_LOG_LEN // 2)
    rec = _record(text)
    IdentifierMaskingFilter().filter(rec)
    assert rec.getMessage() == text


SECRET = "s3cret,K'ey\"@9"

SECRET_FRAMES = [
    [2, "1", "ChangeConfiguration", {"key": "AuthorizationKey", "value": SECRET}],
    [2, "1", "ChangeConfiguration", {"value": SECRET, "key": "WifiPassword"}],
    [3, "1", {"configurationKey": [
        {"key": "HeartbeatInterval", "readonly": False, "value": "300"},
        {"key": "AuthorizationKey", "readonly": False, "value": SECRET},
    ]}],
    [2, "1", "SetVariables", {"setVariableData": [
        {"attributeValue": SECRET, "component": {"name": "SecurityCtrlr"},
         "variable": {"name": "BasicAuthPassword"}},
    ]}],
    [2, "1", "NotifyReport", {"reportData": [
        {"component": {"name": "SecurityCtrlr"}, "variable": {"name": "BasicAuthPassword"},
         "variableAttribute": [{"type": "Actual", "value": SECRET}]},
    ]}],
    [2, "1", "SetNetworkProfile", {"connectionData": {"apn": {"apnPassword": SECRET}}}],
    [2, "1", "GetDiagnostics", {"location": "ftp://ftpuser:s3cret@9@files.example/x"}],
    [2, "1", "DataTransfer", {"vendorId": "V", "data": json.dumps({"password": SECRET})}],
]


@pytest.mark.parametrize("frame", SECRET_FRAMES, ids=lambda f: str(f[2])[:20])
def test_secrets_masked_in_recordings_and_logs(frame):
    original = json.dumps(frame)
    outputs = [json.dumps(anonymize_payload(frame))]
    for arg in (anonymize.JsonLog(frame), frame):
        rec = _record("frame %s for %s", arg, "CP")
        IdentifierMaskingFilter().filter(rec)
        outputs.append(rec.getMessage())
    for text in outputs:
        assert "s3cret" not in text and "ftpuser" not in text and "ey" not in text.replace(
            "Key", "").replace("key", ""), text
        assert "***" in text
    assert json.dumps(frame) == original  # input untouched


def test_harmless_settings_are_kept():
    frame = [3, "1", {"configurationKey": [
        {"key": "HeartbeatInterval", "readonly": False, "value": "300"},
        {"key": "AuthorizationKey", "readonly": False},
        {"key": "MeterValueSampleInterval", "readonly": False, "value": "60"},
    ]}]
    assert anonymize_payload(frame) == frame
    assert anonymize_text(json.dumps(frame)) == json.dumps(frame)


@pytest.mark.parametrize("text", [
    '[2, "1", "ChangeConfiguration", {"key": "AuthorizationKey", "value": "s3cret\\"x"}]',
    "key='AuthorizationKey' value='s3cret'",
    "variables=[SecurityCtrlr/BasicAuthPassword='s3cret']",
    '"data": "{\\"password\\": \\"s3cret\\"}"',
    "wss://h/path?password=s3cret&x=1",
    "location='ftp://u:s3cret@host/x'",
    '"location": "ftp:\\/\\/u:s3cret@host\\/x"',
    "> Authorization: Basic s3cret",
])
def test_secrets_masked_in_text(text):
    masked = anonymize_text(text)
    assert "s3cret" not in masked, masked
    assert "***" in masked
    assert anonymize_text(masked) == masked


@pytest.mark.parametrize("tag, field", [
    (12345678, "12345678"), ("AB/CD1234", "AB/CD1234"),
])
def test_numeric_and_slash_tags(tag, field):
    frame = [2, "1", "Authorize", {"idTag": tag}]
    expected = mask_id_tag(field)
    assert anonymize_payload(frame)[3]["idTag"] == expected
    raw = json.dumps(frame).replace("/", "\\/")
    assert expected in anonymize_text(raw) and field not in anonymize_text(raw)


def test_tags_inside_json_strings():
    inner = {"idTag": TAG, "more": json.dumps({"idToken": OTHER_TAG})}
    frame = [2, "1", "DataTransfer", {"vendorId": "V", "data": json.dumps(inner)}]
    for text in (json.dumps(anonymize_payload(frame)), anonymize_text(json.dumps(frame))):
        assert TAG not in text and OTHER_TAG not in text
        assert mask_id_tag(TAG) in text and mask_id_tag(OTHER_TAG) in text
    # A string without anything to mask keeps its exact formatting.
    plain = [2, "1", "DataTransfer", {"data": '{"a":1,  "b":[ ]}'}]
    assert anonymize_payload(plain) == plain


def test_unmaskable_arguments_do_not_raise():
    deep = TAG
    for _ in range(100_000):
        deep = [deep]
    for arg in (deep, anonymize.JsonLog(deep), {"idTag": "\ud800"}):
        rec = _record("frame %s for %s", arg, "CP")
        assert IdentifierMaskingFilter().filter(rec)
        assert TAG not in rec.getMessage()


HOSTILE = {
    name: unit for name, unit in {
        "letters": "a", "digits": "1", "spaces": " ", "dashes": "-", "backslashes": "\\",
        "quotes": "\"", "escaped quotes": "\\\"", "idTag": "idTag", "idTag spaces": "idTag" + " " * 50,
        "idTag open": "idTag='", "idTag slashes": "idTag=\"\\/", "cp_id": "cp_id=\"\\/ ",
        "password": "password", "password open": "password='", "password mixed": "password=\"\\\"",
        "password eq": "password=", "password spaces": "password" + " " * 50,
        "password quote": "password\"", "password value": "password\" value", "value": "value",
        "password gap": "password\"" + "," * 99, "password val open": "password\" value='",
        "urls": "://", "url users": "://a:b", "url at": "://@", "at": "@", "escaped url": ":\\/\\/a",
        "auth": "authorization: ", "auth basic": "authorization: basic ", "get": "GET /", "get segs": "/a",
        "sensor": "unique_id='a_idtag', ", "sensor name": "unique_id='a_idtag', name='",
    }.items()
}


@pytest.mark.parametrize("prefix", ["", "password=\"", "idTag=\"", "GET ", "://", "unique_id='"])
def test_masking_time_is_linear(prefix):
    """Doubling hostile input must not quadruple the masking time."""
    def seconds(unit, length):
        text = prefix + (unit * (length // len(unit) + 1))[:length]
        best = float("inf")
        for _ in range(3):
            start = time.perf_counter()
            anonymize_text(text)
            best = min(best, time.perf_counter() - start)
        return best

    for name, unit in HOSTILE.items():
        short, long = seconds(unit, 8_000), seconds(unit, 32_000)
        # Four times the input: about 4x if linear, 16x if quadratic.  The
        # constant absorbs timer noise on very fast cases.
        assert long < 8 * short + 0.02, (prefix, name, short, long)
