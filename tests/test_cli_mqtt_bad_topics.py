"""Verify that readings with unusual IDs can't stop the MQTT publisher (no broker needed)."""

import asyncio
import json
from types import SimpleNamespace

import paho.mqtt.client as mqtt_client
import pytest

from relay_server.common.types import SensorData
from relay_server.mqtt.mqttpublish import MQTTPublisher


class FakeMQTT:
    """Record publications, rejecting the topics that paho rejects."""

    def __init__(self) -> None:
        self.published: list[tuple[str, dict]] = []
        self._paho = mqtt_client.Client(mqtt_client.CallbackAPIVersion.VERSION2)

    def publish(self, topic, payload, qos, retain):
        self._paho.publish(topic, payload, qos, retain)  # raises for an invalid topic
        self.published.append((topic, json.loads(payload)))
        return SimpleNamespace(rc=mqtt_client.MQTT_ERR_SUCCESS, wait_for_publish=lambda: None)

    def disconnect(self):
        pass

    def loop_stop(self):
        pass


def _sensor(cp_id: str, topic: str = "1/status") -> SensorData:
    return SensorData(
        cp_id=cp_id, topic=topic, unique_id=f"OCPP_{cp_id}_{topic}".replace("/", "_"),
        name="Status", value="Available",
    )


def _publisher() -> MQTTPublisher:
    publisher = MQTTPublisher("localhost")
    publisher._mqtt = FakeMQTT()
    publisher._connected = True
    publisher._connected_event.set()
    return publisher


async def _run(publisher: MQTTPublisher, *readings: SensorData) -> list[tuple[str, dict]]:
    for reading in readings:
        await publisher.publish_data(reading)
    publisher.stop()
    await asyncio.wait_for(publisher.run(), timeout=20)
    return publisher._mqtt.published


@pytest.mark.parametrize("cp_id, expected", [
    ("CP-001", "CP-001"), ("CP+1", "CP_1"), ("CP#1", "CP_1"), ("CP\x001", "CP_1"),
])
async def test_topics_are_valid(cp_id, expected):
    published = dict(await _run(_publisher(), _sensor(cp_id)))
    assert published[f"ocpp/{expected}/1/status/state"] == {"value": "Available"}
    # Discovery must point Home Assistant at the topic that is really used.
    config = published[f"homeassistant/device/ocpp/OCPP_{expected}_1_status/config"]
    (component,) = config["components"].values()
    assert component["state_topic"] == f"ocpp/{expected}/1/status/state"


async def test_failed_reading_is_skipped(caplog):
    # paho rejects topics longer than 65535 bytes.
    published = dict(await _run(_publisher(), _sensor("CP-BAD", "x" * 70000), _sensor("CP-001")))
    assert "Failed to publish" in caplog.text
    assert published["ocpp/CP-001/1/status/state"] == {"value": "Available"}
