# EV Charger OCPP Relay for Home Assistant

[![](https://img.shields.io/badge/GitHub-View_Repository-blue?logo=github)](https://github.com/michael-adler/ha-ocpp-relay)
[![](https://img.shields.io/badge/Requires-Internet-critical)](#ev-charger-ocpp-relay-for-home-assistant)

EV chargers are typically controlled by the [Open Charge Point Protocol](https://openchargealliance.org/protocols/open-charge-point-protocol/) \(OCPP\). The protocol includes metering. For some users, connecting to a particular remote OCPP server is essential for electrical billing discounts or access control. The code here monitors OCPP traffic to track energy use but acts only as a relay between an EV charger and the remote Charge Point Management System \(CPMS\). The relay exposes a second socket where OCPP traffic can be monitored. Multiple clients may connect to the snoop service and each one receives the same read-only OCPP JSON stream.

Use this project if you want to continue using your vendor's OCPP server while monitoring energy use. If your goal is to run your own local OCPP server and no longer connect to a vendor-provided server, use the [OCPP HACS extension](https://github.com/lbbrhzn/ocpp/) instead.

The relay should work with any charge point. Data is forwarded blindly. It is derived from https://github.com/saisasidhar/ocpp-relay.

The provided HACS integration monitors OCPP messages and maps them to Home Assistant sensors. The repository also contains functionally equivalent command-line tools that share the same underlying libraries and implement the relay and MQTT sensor streams. Most Home Assistant users should choose the HACS integration. The alternate command-line tools can be installed on any host using pip install, without depending on Home Assistant libraries. 

## HACS installation

This integration is part of the HACS default repository list:

1. In Home Assistant, open HACS from the sidebar.
2. Search for **OCPP Relay** (optionally filter by Type: Integration) and click Download.
3. Restart Home Assistant. HACS will request a restart.

After downloading via HACS, add the integration:

[![Add OCPP Relay integration](https://img.shields.io/badge/Home%20Assistant-Add%20Integration-blue?logo=home-assistant&style=for-the-badge)](https://my.home-assistant.io/redirect/integration/?domain=ha_ocpp_relay)

1. Click the badge above to open the add integration dialog directly in your Home Assistant instance or, in Home Assistant, go to [Settings → Devices & Services → Add Integration](https://my.home-assistant.io/redirect/integration/?domain=ha_ocpp_relay) and search for **OCPP Relay**.
2. Follow the prompts to configure the integration.
3. Configure relay settings in the integration UI:
	- `Use local relay`: Whether Home Assistant should run the relay process. Most users should leave this enabled.
	   When enabled, the relay is run automatically in the background.
	- `Relay OCPP host` and `Relay OCPP port`: Relay bind address/port for charge points. When the relay is local the host is the Home Assistant server. This is the port to which your EV charger will connect.
	- `Relay snoop host` and `Relay snoop port`: Relay snoop bind address/port. Typically set to the local interface when the relay is local to Home Assistant. The snoop port contains the data stream of OCPP traffic that will be mapped to sensors. For local relays, change the port only if there is a conflict with some other service.
	- `CPMS URL`: Remote OCPP server to which the relay will connect, required when local relay is enabled.
	   Relays are typically web sockets, e.g. wss://gateway.example.com/ws/webSocket.
       Copy the URL that is currently set in your EV charger. Charger serial numbers are appended automatically.
	   Do not add a serial number here.
	- `Snoop socket`: URL used by the HA snoop client, configurable only when the relay is remote.

All settings are editable later from integration options.

## EV charger setup

After you have set up the OCPP relay integration, update your EV charger so that it connects to Home Assistant. When you set up the OCPP integration, you found the URL of the CPMS set in your charger and copied it to Home Assistant. Now change the URL set in your charger to connect to the OCPP relay port, for example: `ws://homeassistant.local:8500/`. If homeassistant.local isn't resolved by the charger, replace it with a DNS name you have defined or the IP address of your Home Assistant server.

Most chargers will append the ID of the charger automatically. Ensure that the URL that eventually reaches the OCPP relay ends with the ID.

## Debug logging and bug reports

When something goes wrong, a debug log is the most useful thing to attach to a [bug report](https://github.com/michael-adler/ha-ocpp-relay/issues). With debug logging enabled, the integration logs every OCPP message passing through the relay, so no extra tools are needed.

### Capturing a log in Home Assistant

1. Go to [Settings → Devices & Services](https://my.home-assistant.io/redirect/integrations/) and open **OCPP Relay**.
2. Open the three-dot menu and select **Enable debug logging**.
3. Reproduce the problem. For connection problems, let the log run from the charger connecting until it disconnects, ideally covering several cycles.
4. While debug logging is still on, select **Show logs** in the **Debug logging enabled** banner on the same page, then select **Download**. The file contains only the OCPP Relay entries.
5. Select **Disable debug logging**.

Submit the file from step 4. When you turn off debug logging in step 5, Home Assistant also downloads a log. That log contains entries from **all of Home Assistant**, not just OCPP Relay, and so includes much more information than the file from step 4. Entries from other integrations are not masked and may contain private details about your home.

**Show logs** requires Home Assistant 2026.11 or later, and it keeps only the most recent 5,000 OCPP Relay lines. Use the full log from step 5 only if your Home Assistant is older, or if the problem started longer ago than that. Review it carefully before posting.

Debug logs grow quickly, since chargers send meter readings frequently. Turn debug logging off once you have captured the problem.

### Privacy: review before posting

Bug reports on GitHub are public. The integration automatically masks personal identifiers in its log output:

- **idTags** (RFID card numbers and similar user tokens) are replaced with a code such as `anon-tag-9ba6`.
- **Charger identifiers** are replaced with a code such as `anon-id-65a1`. This covers the charge point ID, which is often the charger's serial number, wherever it appears, including in URLs, sensor IDs and MQTT topics. It also covers the serial-number and SIM card (ICCID, IMSI) fields of BootNotification messages.
- **Credentials embedded in URLs**, such as `wss://user:password@host/...` or `ftp://user:password@host/...`, are replaced with `***`.
- **Secret settings**, such as `AuthorizationKey` and any setting whose name contains a word like `password` or `secret`, have their value replaced with `***`.

Within a log, the same value produces the same code, so two cards or two chargers can still be told apart. The codes are derived using a random key that is never logged or stored, so they cannot be turned back into the original values. The key changes each time Home Assistant or a command-line tool starts, so codes can't be matched between logs from before and after a restart, or between the output of separate tools.

Masking can't recognize everything. In particular, chargers can send vendor-specific data in `DataTransfer` messages, in formats that may contain a card number or other private value in a form the integration doesn't know. Review the log before posting, and replace anything you consider private. For most users, the automatic obfuscation is sufficient.

### What to include in a report

- Home Assistant version and OCPP Relay version.
- Charger make, model, firmware version and OCPP version.
- Which CPMS the relay connects to.
- What you expected and what happened, with approximate times so the matching part of the log can be found.
- The debug log, covering the time of the problem.

### Command-line tools

The command-line tools enable debug logging with `-v`. Add `--anon` to mask idTags, charger identifiers and URL credentials in all output, including output from the WebSocket library. Long messages that the WebSocket library shortens in its log are cut down to their message type and action, because masking can't be done reliably on a shortened message. Unlike the Home Assistant integration, the command-line tools mask only when `--anon` is given. With `--anon`, `ocpp-snoop-recorder` also masks the recording it writes, so the file can be attached to a report. A masked recording can still be replayed with `ocpp-playback-server`, since each charger keeps a consistent masked ID:

```bash
ocpp-relay-server --cpms wss://<actual-ocpp-server>/ws/webSocket -v --anon
ocpp-snoop-recorder --snoop-socket ws://127.0.0.1:8501/ --output output.json --anon
```

## Repository layout

- `custom_components/ha_ocpp_relay/`: HACS custom integration.
- `relay_server/`: Standalone OCPP relay server and snoop websocket service.

## Architecture

The relay runs as a standalone process between the charge point and CPMS.
Home Assistant (installed via HACS) connects to the relay snoop websocket and
creates native sensor entities directly in Home Assistant. The stand-alone
variant is similar, but connects to an MQTT broker instead of directly to
the Home Assistant sensor API.

Arrows describe the direction in which websockets are opened, toward the listener,
and not the direction in which data flows. OCPP relay traffic is bidirectional and
snoop data flows from the relay toward the snoop client.

<img src="https://raw.githubusercontent.com/michael-adler/ha-ocpp-relay/refs/heads/main/docs/img/architecture.svg" style="width: 80%; height: auto;" alt="Diagram">

The relay supports multiple simultaneous EV charger connections and relays them to
individual, private OCPP server connections. Traffic from all relayed connections
is merged and forwarded to the snoop port. OCPP already tags each message with the
unique ID of each charger. Generated Home Assistant sensor names and MQTT topics
will include the ID.

## Deployment modes

### Single host with local relay (default)

- Enable local relay mode in integration options.
- The integration starts and supervises the relay process automatically.
- Default snoop socket is `ws://127.0.0.1:8501` (container-local relay snoop endpoint).
- If the relay process crashes, it is restarted automatically after 15 seconds.
- Direct your EV charger to the relay port on your Home Assistant instance, e.g. `ws://homeassistant.local:8500`.

### Separate relay host (alternate configuration)

If desired, the relay can run on a different machine than Home Assistant.

- Install the CLI tools on the relay host and start the relay with a reachable snoop bind address, for example:

```bash
ocpp-relay-server \
	--cpms wss://<actual-ocpp-server>/ws/webSocket \
	--snoop-host 0.0.0.0 \
	--snoop-port 8501
```

- Disable local relay mode in integration options.
- In the Home Assistant integration, set the snoop socket to the relay host, for example:
	`ws://relay-host-or-ip:8501/`.
- Ensure firewall/network rules allow Home Assistant to reach the relay snoop port.
- The snoop websocket has no application-layer authentication. Run it on a trusted network,
	or protect it with host firewall, VPN, and/or reverse proxy controls.
- Direct your EV charger to the websocket relay port on the relay host (default 8500).

## External helper scripts

The package also includes external CLI scripts. These share some of the library code but are not used when local relay is enabled.

- `ocpp-snoop2mqtt`: subscribes to the relay snoop websocket and publishes mapped telemetry to MQTT.
- `ocpp-snoop-recorder`: records the raw snoop websocket JSON stream to a file for later replay or analysis.
- `ocpp-snoop2another-csms`: forwards CP traffic from the snoop port to a secondary CSMS.

`ocpp-snoop2mqtt` is included for deployments where both the relay and MQTT client are run outside Home Assistant.

`ocpp-snoop-recorder` can be useful for debugging. It records a log of OCPP transactions that can be replayed later.

Example usage:

```bash
ocpp-snoop2mqtt --snoop-socket ws://127.0.0.1:8501/ --mqtt-broker-host localhost
ocpp-snoop-recorder --snoop-socket ws://127.0.0.1:8501/ --output output.json
ocpp-snoop2another-csms wss://secondary.example.com/ocpp
```

### ocpp-snoop2another-csms

This tool connects to the relay snoop port and opens an independent WebSocket connection to a secondary CSMS for each active charge point. It is read-only on the snoop side and never injects traffic into the primary relay. With this tool it is possible to manage and monitor the CP with one CSMS and monitor the same CP from another CSMS.

The secondary CSMS URL set on the command line is a base to which the CP ID is appended as a path
component, e.g. `wss://secondary.example.com/ocpp/CP-001`.

Only CALL frames originating from the CP are forwarded. The secondary CSMS may send CALL frames
such as `GetConfiguration` or `TriggerMessage`. Rather than returning an error,
most are left unanswered. Requests for the CP to generate a `BootRequest` and `Heartbeat` CALLs from
the secondary CSMS are the exception — the script synthesizes both message types
internally.

Consider this script experimental, especially since the script deliberately drops most CSMS-generated
requests.

## Configuration example

See `configs/configuration_example.yaml`. This configuration is used only by the command-line tools. HACS users can ignore it.
