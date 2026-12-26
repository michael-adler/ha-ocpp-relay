"""Parser that converts snooped OCPP payloads into normalized Home Assistant sensors."""

from datetime import datetime, timezone
import logging
import re
from typing import Any

from ..shared.models import OCPPSensorData

# Limits on what one charge point can make the parser and its users store.  A
# large home charger has at most a few hundred sensors.
MAX_SENSORS_PER_CP = 500
MAX_SENSOR_ID_LEN = 255
MAX_TRANSACTIONS_PER_CP = 100
MAX_OCCUPIED_PER_CP = 100

# Connector statuses that mean no cable is plugged in.  "Unavailable" and
# "Faulted" are in neither set, since a cable can be plugged in or not.
FREE_STATUSES = frozenset({"Available", "Reserved"})
OCCUPIED_STATUSES = frozenset({
    "Preparing", "Charging", "SuspendedEV", "SuspendedEVSE", "Finishing",  # OCPP 1.6
    "Occupied",  # OCPP 2.0.1
})


class OCPPFilter:
    """Stateful parser for OCPP snoop messages into Home Assistant sensor data."""

    _protocol_version_re = re.compile(r"([0-9]+\.[0-9]+(\.[0-9]+)?)")
    _MANUFACTURER_UNSET = object()

    def __init__(self) -> None:
        """Initialize the instance state."""
        self._logger = logging.getLogger(__name__)
        self._manufacturer: dict[str, object | str | None] = {}
        # Maps cp_id -> transaction_id -> connector/evse id so a StopTransaction
        # or TransactionEvent(Ended), which may not carry the connector itself,
        # can still find the idTag sensor to clear.
        self._transaction_connector: dict[str, dict[Any, Any]] = {}
        # Occupied connectors per charge point, as (cable id, connector id).  The
        # cable id is the one used in sensor IDs: the connector in OCPP 1.6 and
        # the EVSE, which can have several connectors, in OCPP 2.0.1.
        self._occupied: dict[str, set[tuple[Any, Any]]] = {}
        # Cable ids per charge point whose transaction has ended but whose idTag
        # is still shown because the cable is plugged in.
        self._idtag_to_clear: dict[str, set[Any]] = {}
        # Sensor IDs seen per charge point, and the ones already warned about.
        self._sensor_ids: dict[str, set[str]] = {}
        self._sensor_limit_warned: set[str] = set()
        # Sensor ID -> sample time and value of the latest energy reading.
        self._latest_energy: dict[str, tuple[datetime, float]] = {}

    def _remember_transaction(self, cp_id: str, transaction_id: Any, connector_id: Any) -> None:
        """Record which connector a transaction uses, dropping the oldest if there are too many."""
        transactions = self._transaction_connector.setdefault(cp_id, {})
        transactions.pop(transaction_id, None)  # move an active transaction to the end
        transactions[transaction_id] = connector_id
        if len(transactions) > MAX_TRANSACTIONS_PER_CP:
            del transactions[next(iter(transactions))]

    def _is_occupied(self, cp_id: str, cable_id: Any) -> bool:
        """Return whether a cable is known to be plugged in."""
        return any(cable == cable_id for cable, _ in self._occupied.get(cp_id, ()))

    def _start_idtag(
        self, cp_id: str, timestamp: str, cable_id: Any, id_tag: str
    ) -> list[OCPPSensorData]:
        """Show the idTag of a transaction that has started."""
        self._idtag_to_clear.get(cp_id, set()).discard(cable_id)
        return [self._new_idtag_sensor(cp_id, timestamp, cable_id, id_tag)]

    def _end_idtag(self, cp_id: str, timestamp: str, cable_id: Any) -> list[OCPPSensorData]:
        """Clear the idTag of a transaction that has ended, once the cable is unplugged.

        A charging schedule can end the transaction long before that.  Without a
        status that shows the connector is occupied, the idTag is cleared now.
        """
        if self._is_occupied(cp_id, cable_id):
            self._idtag_to_clear.setdefault(cp_id, set()).add(cable_id)
            return []
        return [self._new_idtag_sensor(cp_id, timestamp, cable_id, None)]

    def _update_occupied(
        self, cp_id: str, timestamp: str, cable_id: Any, connector_id: Any, status: Any
    ) -> list[OCPPSensorData]:
        """Record a connector status; return the cleared idTag sensor if the cable was unplugged."""
        occupied = self._occupied.setdefault(cp_id, set())
        if status in OCCUPIED_STATUSES:
            if len(occupied) < MAX_OCCUPIED_PER_CP:
                occupied.add((cable_id, connector_id))
        elif status in FREE_STATUSES:
            occupied.discard((cable_id, connector_id))
            to_clear = self._idtag_to_clear.get(cp_id, set())
            if cable_id in to_clear and not self._is_occupied(cp_id, cable_id):
                to_clear.remove(cable_id)
                return [self._new_idtag_sensor(cp_id, timestamp, cable_id, None)]
        return []

    def _limit_sensors(self, sensors: list[OCPPSensorData]) -> list[OCPPSensorData]:
        """Drop new sensors beyond the limit for their charge point.

        Home Assistant keeps every sensor in its entity registry, so a charger
        must not be able to create any number of them.  Known sensors always
        pass.  The IDs are kept when a charger disconnects, since otherwise it
        could get around the limit by reconnecting.
        """
        accepted = []
        for sensor in sensors:
            known = self._sensor_ids.setdefault(sensor.cp_id, set())
            if sensor.unique_id not in known:
                if (
                    len(known) >= MAX_SENSORS_PER_CP
                    or len(sensor.unique_id) > MAX_SENSOR_ID_LEN
                ):
                    if sensor.cp_id not in self._sensor_limit_warned:
                        self._sensor_limit_warned.add(sensor.cp_id)
                        self._logger.warning(
                            "Ignoring new sensors for CP %s: more than %d sensors, or an ID "
                            "longer than %d characters",
                            sensor.cp_id,
                            MAX_SENSORS_PER_CP,
                            MAX_SENSOR_ID_LEN,
                        )
                    continue
                known.add(sensor.unique_id)
            accepted.append(sensor)
        return accepted

    def _drop_late_energy(self, sensors: list[OCPPSensorData]) -> list[OCPPSensorData]:
        """Drop energy readings that were sampled before one already seen.

        Some chargers send clock-aligned readings several seconds late, after
        newer periodic ones.  The meter would seem to go backward and then rise
        again, which Home Assistant can count as consumption.  A reading must be
        both older and lower to be dropped, so a charger whose clock is set back
        keeps working.  The latest readings are kept when a charger disconnects,
        since it may send queued old readings after it reconnects.
        """
        accepted = []
        for sensor in sensors:
            if sensor.device_class == "energy":
                try:
                    sampled = datetime.fromisoformat(str(sensor.timestamp).replace("Z", "+00:00"))
                    value = float(sensor.value)
                except (TypeError, ValueError):
                    accepted.append(sensor)
                    continue
                if sampled.tzinfo is None:
                    sampled = sampled.replace(tzinfo=timezone.utc)
                latest = self._latest_energy.get(sensor.unique_id)
                if latest is not None and sampled < latest[0] and value < latest[1]:
                    self._logger.debug(
                        "Ignoring late energy reading %s from %s for CP %s",
                        value,
                        sensor.timestamp,
                        sensor.cp_id,
                    )
                    continue
                self._latest_energy[sensor.unique_id] = (sampled, value)
            accepted.append(sensor)
        return accepted

    def _cached_manufacturer(self, cp_id: str) -> str | None:
        """Return normalized cache value for sensor payloads."""
        value = self._manufacturer.get(cp_id, self._MANUFACTURER_UNSET)
        return None if value is self._MANUFACTURER_UNSET else value

    @staticmethod
    def _field(msg: Any, key: str, default=None):
        """Read a message field from dict payloads or dataclass/object envelopes."""
        if isinstance(msg, dict):
            return msg.get(key, default)
        return getattr(msg, key, default)

    def filter(self, msg: Any) -> list[OCPPSensorData] | None:
        """Translate one snoop envelope into zero or more normalized sensors.

        A charger controls the payload, and any field can have an unexpected
        type.  A message that can't be parsed is logged and skipped, since an
        exception would end the caller's snoop connection for every charger.
        """
        try:
            sensors = self._filter_message(msg)
            return self._drop_late_energy(self._limit_sensors(sensors)) if sensors else sensors
        except Exception as err:  # noqa: BLE001
            self._logger.warning(
                "Skipping OCPP message that can't be parsed (%s: %s): %r (cp_id=%s)",
                type(err).__name__,
                err,
                self._field(msg, "payload"),
                self._field(msg, "cp_id"),
            )
            return None

    def _filter_message(self, msg: Any) -> list[OCPPSensorData] | None:
        """Parse one snoop envelope; may raise if a field has an unexpected type.

        This is the protocol boundary where raw OCPP message arrays become
        stable sensor records consumed by the Home Assistant sensor platform.
        """
        event = self._field(msg, "event")

        # Reset the manufacturer cache when a charge point reconnects so that a
        # new BootNotification can update the stored vendor information.
        if event in ("Connection", "Disconnection"):
            cp_id = self._field(msg, "cp_id") or "unknown"
            self._manufacturer.pop(cp_id, None)
            self._transaction_connector.pop(cp_id, None)
            self._occupied.pop(cp_id, None)
            self._idtag_to_clear.pop(cp_id, None)
            return None

        if event != "Message":
            return None
        if self._field(msg, "sender") != "CP":
            return None

        cp_id = self._field(msg, "cp_id") or "unknown"
        protocol_raw = self._field(msg, "protocol")
        protocol = None
        if protocol_raw:
            # Extract version number from protocol string, e.g. "ocpp1.6", "OCPP2.0.1"
            match = self._protocol_version_re.search(protocol_raw)
            if match:
                protocol = match.group(1)
            else:
                self._logger.warning(
                    "Unknown OCPP protocol format: %r (cp_id=%s)",
                    protocol_raw,
                    cp_id,
                )
                protocol = None

        ocpp = self._field(msg, "payload")
        # OCPP CALL frames are [2, unique_id, action, payload].
        if not isinstance(ocpp, list) or len(ocpp) < 4:
            return None
        if ocpp[0] != 2:
            return None

        # Cache vendor/manufacturer per charge point when a matching frame appears.
        if cp_id not in self._manufacturer:
            self._manufacturer[cp_id] = self._MANUFACTURER_UNSET
        if self._manufacturer[cp_id] is self._MANUFACTURER_UNSET:
            manufacturer = self._get_manufacturer(ocpp)
            if manufacturer is not None:
                self._manufacturer[cp_id] = manufacturer

        manufacturer = self._cached_manufacturer(cp_id)

        timestamp = self._field(msg, "timestamp")
        if ocpp[2] == "Heartbeat":
            # Heartbeat does not carry measured values; use receive timestamp as sensor state.
            return [
                OCPPSensorData(
                    cp_id=cp_id,
                    topic="heartbeat",
                    unique_id=f"OCPP_{cp_id}_heartbeat",
                    name=f"Heartbeat CP {cp_id}",
                    device_class="timestamp",
                    value=timestamp,
                    manufacturer=manufacturer,
                    timestamp=timestamp,
                )
            ]

        # Route based on normalized protocol version
        if protocol == "1.6":
            return self._filter_ocpp16(cp_id, timestamp, ocpp)
        elif protocol in ("2.0", "2.0.1"):
            return self._filter_ocpp20(cp_id, timestamp, ocpp)
        else:
            self._logger.warning(
                "Unsupported or unknown OCPP protocol version: %r (parsed: %r, cp_id=%s)",
                protocol_raw,
                protocol,
                cp_id,
            )
            return None

    def _get_manufacturer(self, ocpp: list) -> str | None:
        """Extract vendor/manufacturer information from DataTransfer or BootNotification frames."""
        action = ocpp[2]
        payload = ocpp[3]
        if action == "DataTransfer" and isinstance(payload, dict):
            return payload.get("vendorId")
        if action == "BootNotification" and isinstance(payload, dict):
            # OCPP 1.6
            vendor = payload.get("chargePointVendor")
            if vendor:
                return vendor
            # OCPP 2.0.1
            charging_station = payload.get("chargingStation")
            if isinstance(charging_station, dict):
                return charging_station.get("vendorName")
        return None

    def _new_meter_data(
        self,
        cp_id: str,
        timestamp: str,
        value_type: str,
        evse_id: str,
        location: str,
        value,
        unit: str,
        phase: str | None = None,
    ) -> OCPPSensorData | None:
        """Build one normalized measurement sensor from a sampled value row."""
        value_type = (value_type or "Energy.Active.Import.Register").replace(".", "-")

        if value_type.startswith("Current"):
            device_class = "current"
            state_class = "measurement"
        elif value_type.startswith("Energy"):
            device_class = "energy"
            state_class = "total_increasing"
        elif value_type.startswith("Power"):
            device_class = "power"
            state_class = "measurement"
        elif value_type.startswith("Voltage"):
            device_class = "voltage"
            state_class = "measurement"
        else:
            return None

        location = location or "Outlet"
        topic = f"{evse_id}/{location}/{value_type}"
        if phase:
            topic = f"{topic}/{phase}"
        unique_id = f"OCPP_{cp_id}_{topic}".replace("/", "_")

        # Map W/Wh to kW/kWh, convert value, update unit and name
        if unit == "W":
            unit = "kW"
            try:
                value = float(value) / 1000
            except (TypeError, ValueError):
                pass
        elif unit == "Wh":
            unit = "kWh"
            try:
                value = float(value) / 1000
            except (TypeError, ValueError):
                pass

        if evse_id is None:
            name = f"{value_type.replace('-', ' ')} {location}"
        else:
            name = f"C{evse_id} {value_type.replace('-', ' ')} {location}"
        if phase:
            name = f"{name} {phase}"
        name = f"{name} CP {cp_id}"

        return OCPPSensorData(
            cp_id=cp_id,
            topic=topic,
            unique_id=unique_id,
            name=name,
            value=value,
            manufacturer=self._cached_manufacturer(cp_id),
            device_class=device_class,
            state_class=state_class,
            unit=unit,
            timestamp=timestamp,
        )

    def _new_idtag_sensor(
        self, cp_id: str, timestamp: str, cable_id: Any, id_tag: str | None
    ) -> OCPPSensorData:
        """Build the per-connector idTag sensor; id_tag=None clears it to HA's 'unknown' state."""
        topic = f"{cable_id}/idtag"
        unique_id = f"OCPP_{cp_id}_{cable_id}_idtag"
        return OCPPSensorData(
            cp_id=cp_id,
            topic=topic,
            unique_id=unique_id,
            name=f"C{cable_id} Id Tag CP {cp_id}",
            value=id_tag,
            manufacturer=self._cached_manufacturer(cp_id),
            timestamp=timestamp,
        )

    def _filter_ocpp16(self, cp_id: str, timestamp: str, ocpp: list) -> list[OCPPSensorData] | None:
        """Parse OCPP 1.6 CALL payloads into normalized telemetry sensors."""
        action = ocpp[2]
        payload = ocpp[3]

        if not isinstance(payload, dict):
            self._logger.warning(
                "OCPP 1.6 payload is not a dict: %r (cp_id=%s)",
                payload,
                cp_id,
            )
            return None

        if action == "BootNotification":
            vendor = payload.get("chargePointVendor", "")
            model = payload.get("chargePointModel", "")
            firmware = payload.get("firmwareVersion")
            vendor_value = f"{vendor} {model}".strip()
            sensors = [
                OCPPSensorData(
                    cp_id=cp_id,
                    topic="vendor",
                    unique_id=f"OCPP_{cp_id}_vendor",
                    name=f"Vendor CP {cp_id}",
                    value=vendor_value,
                    manufacturer=self._cached_manufacturer(cp_id),
                    timestamp=timestamp,
                )
            ]
            if firmware:
                sensors.append(
                    OCPPSensorData(
                        cp_id=cp_id,
                        topic="firmware",
                        unique_id=f"OCPP_{cp_id}_firmware",
                        name=f"Firmware CP {cp_id}",
                        value=firmware,
                        manufacturer=self._cached_manufacturer(cp_id),
                        timestamp=timestamp,
                    )
                )
            return sensors

        if action == "StatusNotification":
            cable_id = payload.get("connectorId")
            status = payload.get("status")
            if status is None:
                self._logger.warning(
                    "Missing 'status' in StatusNotification payload: %r (cp_id=%s)",
                    payload,
                    cp_id,
                )
                return None
            topic = f"{cable_id}/status"
            unique_id = f"OCPP_{cp_id}_{cable_id}_status"
            name = f"Status CP {cp_id}" if cable_id is None else f"C{cable_id} Status CP {cp_id}"
            return [
                OCPPSensorData(
                    cp_id=cp_id,
                    topic=topic,
                    unique_id=unique_id,
                    name=name,
                    value=status,
                    manufacturer=self._cached_manufacturer(cp_id),
                    timestamp=timestamp,
                )
            ] + self._update_occupied(cp_id, timestamp, cable_id, cable_id, status)

        if action == "StartTransaction":
            connector_id = payload.get("connectorId")
            id_tag = payload.get("idTag")
            if connector_id is None or id_tag is None:
                self._logger.warning(
                    "Missing 'connectorId' or 'idTag' in StartTransaction payload: %r (cp_id=%s)",
                    payload,
                    cp_id,
                )
                return None
            return self._start_idtag(cp_id, timestamp, connector_id, id_tag)

        if action == "StopTransaction":
            # StopTransaction.req carries transactionId but not connectorId; the
            # connector was learned earlier from StartTransaction/MeterValues.
            transaction_id = payload.get("transactionId")
            connector_id = self._transaction_connector.get(cp_id, {}).pop(transaction_id, None)
            if connector_id is None:
                self._logger.warning(
                    "Unknown connector for StopTransaction transactionId=%r (cp_id=%s)",
                    transaction_id,
                    cp_id,
                )
                return None
            return self._end_idtag(cp_id, timestamp, connector_id)

        if action == "MeterValues":
            messages: list[OCPPSensorData] = []
            meter_values = payload.get("meterValue") or payload.get("meterValues")
            if not isinstance(meter_values, list):
                self._logger.warning(
                    "Missing or invalid 'meterValue' in MeterValues payload: %r (cp_id=%s)",
                    payload,
                    cp_id,
                )
                return None
            connector_id = payload.get("connectorId")
            transaction_id = payload.get("transactionId")
            if connector_id is not None and transaction_id is not None:
                # StartTransaction.req does not carry the CSMS-assigned transactionId,
                # so learn the connector mapping here for later StopTransaction lookup.
                self._remember_transaction(cp_id, transaction_id, connector_id)
            for meter_value in meter_values:
                # Prefer per-sample timestamp when present
                local_ts = meter_value.get("timestamp") if isinstance(meter_value, dict) else None
                sampled_values = (
                    meter_value.get("sampledValue")
                    or meter_value.get("sampledValues")
                    if isinstance(meter_value, dict)
                    else None
                )
                if not isinstance(sampled_values, list):
                    self._logger.warning(
                        "Missing or invalid 'sampledValue' in meterValue: %r (cp_id=%s)",
                        meter_value,
                        cp_id,
                    )
                    continue
                # Only add phase to the sensor identity if more than one phase is present
                phases_present = {
                    sv.get("phase") for sv in sampled_values if isinstance(sv, dict) and sv.get("phase")
                }
                multi_phase = len(phases_present) > 1
                for sampled_value in sampled_values:
                    if not isinstance(sampled_value, dict):
                        self._logger.warning(
                            "Invalid sampledValue entry: %r (cp_id=%s)",
                            sampled_value,
                            cp_id,
                        )
                        continue
                    # Resolve unit and multiplier (unitOfMeasure can be a string or dict)
                    unit_obj = sampled_value.get("unitOfMeasure")
                    unit = sampled_value.get("unit")
                    multiplier = None
                    if isinstance(unit_obj, str):
                        # unitOfMeasure is a string representing the unit directly
                        unit = unit_obj
                    elif isinstance(unit_obj, dict):
                        # unitOfMeasure is a structured dict with unit and multiplier
                        if "unit" in unit_obj:
                            unit = unit_obj.get("unit")
                        multiplier = unit_obj.get("multiplier")

                    value = sampled_value.get("value")
                    if multiplier is not None:
                        try:
                            value = float(value) * (10 ** int(multiplier))
                        except Exception:
                            pass

                    sensor = self._new_meter_data(
                        cp_id,
                        local_ts or timestamp,
                        sampled_value.get("measurand"),
                        connector_id,
                        sampled_value.get("location"),
                        value,
                        unit,
                        sampled_value.get("phase") if multi_phase else None,
                    )
                    if sensor:
                        messages.append(sensor)
            return messages

        return None

    def _filter_ocpp20(self, cp_id: str, timestamp: str, ocpp: list) -> list[OCPPSensorData] | None:
        """Parse OCPP 2.0.1 CALL payloads into normalized telemetry sensors."""
        action = ocpp[2]
        payload = ocpp[3]

        if not isinstance(payload, dict):
            self._logger.warning(
                "OCPP 2.0.1 payload is not a dict: %r (cp_id=%s)",
                payload,
                cp_id,
            )
            return None

        if action == "BootNotification":
            charging_station = payload.get("chargingStation") or {}
            vendor = charging_station.get("vendorName", "") if isinstance(charging_station, dict) else ""
            model = charging_station.get("model", "") if isinstance(charging_station, dict) else ""
            firmware = charging_station.get("firmwareVersion") if isinstance(charging_station, dict) else None
            vendor_value = f"{vendor} {model}".strip()
            sensors = [
                OCPPSensorData(
                    cp_id=cp_id,
                    topic="vendor",
                    unique_id=f"OCPP_{cp_id}_vendor",
                    name=f"Vendor CP {cp_id}",
                    value=vendor_value,
                    manufacturer=self._cached_manufacturer(cp_id),
                    timestamp=timestamp,
                )
            ]
            if firmware:
                sensors.append(
                    OCPPSensorData(
                        cp_id=cp_id,
                        topic="firmware",
                        unique_id=f"OCPP_{cp_id}_firmware",
                        name=f"Firmware CP {cp_id}",
                        value=firmware,
                        manufacturer=self._cached_manufacturer(cp_id),
                        timestamp=timestamp,
                    )
                )
            return sensors

        if action == "StatusNotification":
            # Some implementations may use evseId or connectorId; likewise some
            # vendors still use 'status' field names. Accept common variants.
            cable_id = payload["evseId"] if "evseId" in payload else payload.get("connectorId")
            connector_status = payload.get("connectorStatus") or payload.get("status")
            if connector_status is None:
                self._logger.warning(
                    "Missing 'connectorStatus' in StatusNotification payload: %r (cp_id=%s)",
                    payload,
                    cp_id,
                )
                return None
            topic = f"{cable_id}/status"
            unique_id = f"OCPP_{cp_id}_{cable_id}_status"
            name = f"Status CP {cp_id}" if cable_id is None else f"C{cable_id} Status CP {cp_id}"
            # Connectors are numbered from 1 within each EVSE.  Connector 1 is
            # named after the EVSE alone, so an EVSE with one connector keeps
            # its established sensor.  Other connectors add their number.  The
            # name must not depend on which connectors have reported so far, or
            # it would change after a restart.
            connector_id = payload.get("connectorId")
            if "evseId" in payload and str(connector_id) not in ("None", "0", "1"):
                topic = f"{cable_id}/{connector_id}/status"
                unique_id = f"OCPP_{cp_id}_{cable_id}_{connector_id}_status"
                name = f"C{cable_id}-{connector_id} Status CP {cp_id}"
            return [
                OCPPSensorData(
                    cp_id=cp_id,
                    topic=topic,
                    unique_id=unique_id,
                    name=name,
                    value=connector_status,
                    manufacturer=self._cached_manufacturer(cp_id),
                    timestamp=timestamp,
                )
            ] + self._update_occupied(cp_id, timestamp, cable_id, connector_id, connector_status)

        if action == "TransactionEvent":
            event_type = payload.get("eventType")
            transaction_info = payload.get("transactionInfo") or {}
            transaction_id = transaction_info.get("transactionId")
            evse = payload.get("evse") or {}
            connector_id = evse.get("id")
            if connector_id is not None and transaction_id is not None:
                self._remember_transaction(cp_id, transaction_id, connector_id)
            elif connector_id is None and transaction_id is not None:
                # evse is optional per spec; fall back to what Started/Updated taught us.
                connector_id = self._transaction_connector.get(cp_id, {}).get(transaction_id)

            if event_type == "Started":
                id_token = payload.get("idToken") or {}
                id_tag = id_token.get("idToken")
                if connector_id is None or id_tag is None:
                    self._logger.warning(
                        "Missing 'evse.id' or 'idToken' in TransactionEvent(Started) payload: %r (cp_id=%s)",
                        payload,
                        cp_id,
                    )
                    return None
                return self._start_idtag(cp_id, timestamp, connector_id, id_tag)

            if event_type == "Ended":
                self._transaction_connector.get(cp_id, {}).pop(transaction_id, None)
                if connector_id is None:
                    self._logger.warning(
                        "Unknown connector for TransactionEvent(Ended) transactionId=%r (cp_id=%s)",
                        transaction_id,
                        cp_id,
                    )
                    return None
                return self._end_idtag(cp_id, timestamp, connector_id)

            return None

        if action == "MeterValues":
            messages: list[OCPPSensorData] = []
            meter_values = payload.get("meterValue") or payload.get("meterValues")
            if not isinstance(meter_values, list):
                self._logger.warning(
                    "Missing or invalid 'meterValue' in MeterValues payload: %r (cp_id=%s)",
                    payload,
                    cp_id,
                )
                return None
            evse_id = payload.get("evseId")
            for meter_value in meter_values:
                # Prefer per-sample timestamp when present
                local_ts = meter_value.get("timestamp") if isinstance(meter_value, dict) else None
                sampled_values = (
                    meter_value.get("sampledValue")
                    or meter_value.get("sampledValues")
                    if isinstance(meter_value, dict)
                    else None
                )
                if not isinstance(sampled_values, list):
                    self._logger.warning(
                        "Missing or invalid 'sampledValue' in meterValue: %r (cp_id=%s)",
                        meter_value,
                        cp_id,
                    )
                    continue
                # Only add phase to the sensor identity if more than one phase is present
                phases_present = {
                    sv.get("phase") for sv in sampled_values if isinstance(sv, dict) and sv.get("phase")
                }
                multi_phase = len(phases_present) > 1
                for sampled_value in sampled_values:
                    if not isinstance(sampled_value, dict):
                        self._logger.warning(
                            "Invalid sampledValue entry: %r (cp_id=%s)",
                            sampled_value,
                            cp_id,
                        )
                        continue
                    unit_obj = sampled_value.get("unitOfMeasure")
                    measurand = sampled_value.get("measurand") or "Energy.Active.Import.Register"
                    multiplier = None
                    if isinstance(unit_obj, str):
                        # unitOfMeasure is a string representing the unit directly
                        unit = unit_obj
                    elif isinstance(unit_obj, dict):
                        # unitOfMeasure is a structured dict with unit and multiplier
                        unit = unit_obj.get("unit")
                        multiplier = unit_obj.get("multiplier")
                    else:
                        unit = None
                    # Infer unit from measurand if not already set
                    if not unit:
                        if measurand.startswith("Power"):
                            unit = "W"
                        elif measurand.startswith("Current"):
                            unit = "A"
                        elif measurand.startswith("Voltage"):
                            unit = "V"
                        else:
                            unit = "Wh"

                    value = sampled_value.get("value")
                    if multiplier is not None:
                        try:
                            value = float(value) * (10 ** int(multiplier))
                        except Exception:
                            pass

                    sensor = self._new_meter_data(
                        cp_id,
                        local_ts or timestamp,
                        sampled_value.get("measurand"),
                        evse_id,
                        sampled_value.get("location"),
                        value,
                        unit,
                        sampled_value.get("phase") if multi_phase else None,
                    )
                    if sensor:
                        messages.append(sensor)
            return messages

        return None
