<div align="center">
   <img src="assets/reliefconnect-logo.png" width="120" alt="Iloilo ReliefConnect Logo">
   <br>
   <img src="assets/reliefconnect-logo-text.png" width="300" alt="ILOILO RELIEFCONNECT">
   <div style="height: 8px;"></div>
   <b><font size="3">A Publish-Subscribe Barangay Relief & Disaster Alerts System</font></b>
   <br>
   <p><i>Developed for CCS 231 - Final Project by <b>TESSERA</b></i></p>

[![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=fff)](#)
[![HTML5](https://img.shields.io/badge/HTML5-E34F26?logo=html5&logoColor=fff)](#)
[![CSS3](https://img.shields.io/badge/CSS3-1572B6?logo=css3&logoColor=fff)](#)
[![JavaScript](https://img.shields.io/badge/JavaScript-F7DF1E?logo=javascript&logoColor=000)](#)

</div>

---

This project uses Python to send relief operation announcements to residents in Iloilo City. Residents can subscribe to their barangay's topic to receive updates about relief distribution schedules, pickup locations, and other announcements. They can also subscribe to other barangays if they want to receive those updates.

## Scenario

| Publisher               | Topic                    | Jaro Resident | La Paz Resident | City Volunteer |
| ----------------------- | ------------------------ | ------------- | --------------- | -------------- |
| Brgy. Tabuc Suba BDRRMC | `relief.jaro.tabuc_suba` | ✓             | —               | ✓              |
| Brgy. Tabuc Suba BDRRMC | `alerts.jaro.tabuc_suba` | ✓             | —               | ✓              |
| Brgy. Nabitasan BDRRMC  | `relief.lapaz.nabitasan` | —             | ✓               | ✓              |
| Brgy. Nabitasan BDRRMC  | `alerts.lapaz.nabitasan` | —             | ✓               | ✓              |
| Iloilo City CDRRMO      | `alerts.citywide`        | ✓             | ✓               | ✓              |

Relief topics carry distribution schedules, locations, and availability. Alert topics carry disaster warnings, evacuation instructions, and advisories. Each column shows a profile's default subscriptions.

## How it will work

```text
Iloilo City CDRRMO --------\
                            > Broker --> Matching subscribers
Barangay BDRRMC ----------/     |
                                 v
                         Persistent storage
                     (subscriptions and queues)
```

1. A subscriber connects to the broker with a stable subscriber ID and registers their topics.
2. A publisher sends an announcement with a topic to the broker.
3. The broker saves a queued copy for each matching subscriber before confirming acceptance to the publisher.
4. Online subscribers receive their queued messages. Messages for offline subscribers remain stored.
5. A subscriber acknowledges each received message. The broker removes that subscriber's queued copy only after receiving the acknowledgment.
6. When a subscriber reconnects, the broker sends any messages still waiting for acknowledgment.

This gives at-least-once delivery: a message may arrive more than once if an acknowledgment is lost. Each message will have an ID so subscribers can recognize duplicates. Delivery applies to messages accepted by the broker while the subscriber has a registered subscription; subscribing later does not fetch older announcements.

## Implementation

- Python broker, publisher client, and subscriber client in separate files.
- Socket connections with JSON messages for publishing, subscribing, delivery, and acknowledgments.
- SQLite storage for subscriptions and pending messages, so they can survive a broker restart.
- Topic-based filtering using exact topic names.
- Multiple publishers and subscribers connected at the same time.

- **Indirect communication (6.1).** Publishers address topics rather than named residents (space uncoupling). The broker can queue messages for an already registered resident who is offline (time uncoupling).
- **Topic-based filtering (6.3).** The broker uses case-sensitive topic keys. Matching on message attributes such as severity would be content-based filtering.
- **TCP streams and marshalling (4.2–4.3).** Each packet is one UTF-8 JSON line. The resident reads a complete line from the TCP stream before decoding it.
- **Message queues (6.4).** An unacknowledged delivery can be replayed. The inbox commits each message before the transport ACK and uses the message ID to prevent duplicate rows.

Section numbers refer to [Coulouris et al., _Distributed Systems: Concepts and Design_, 5th ed.](https://www.cdk5.net/).

## Setup and run

Run these PowerShell commands from the project root. Use Python with Tk support for the resident dashboard.

1. Install the dashboard dependency.

   ```powershell
   python -m pip install -r requirements.txt
   ```

2. Start the broker in its own terminal.

   ```powershell
   python broker.py
   ```

3. Start each resident profile in a separate terminal. Wait for the dashboards to show that they are connected.

   ```powershell
   python -m subscriber.resident_app jaro-resident
   python -m subscriber.resident_app la-paz-resident
   python -m subscriber.resident_app city-volunteer
   ```

4. Publish a local notice and a citywide notice from another terminal.

   ```powershell
   $env:PYTHONPATH = 'shared'
   python publisher/publisher.py --name "Brgy. Tabuc Suba BDRRMC" --topic relief.jaro.tabuc_suba --message "Relief pickup at the barangay hall at 9 AM."
   python publisher/publisher.py --name "Iloilo City CDRRMO" --topic alerts.citywide --message "Classroom demo citywide advisory."
   ```

   The Jaro Resident and City Volunteer receive the local notice. All three profiles receive the citywide notice.

The default address is `127.0.0.1:8765`. All programs accept `--host` and `--port`. For a classroom LAN demo, start the broker with `--host 0.0.0.0` and point clients at the broker computer's LAN IP address. The broker accepts `--database path/to/file.db`; its default is `relief.db` in the current directory.

## Subscriber behavior

Each profile uses its name from the launch command as its stable subscriber ID. Use `--id` for a separate resident and repeat `--topic <key>` to opt into extra topics from the table. The broker's subscription registration is additive. Leaving out a previously added topic on a later run keeps that subscription. A second simultaneous connection using the same ID is rejected.

If the connection drops, select **Connect** to recover pending notices. The dashboard saves received notices in `resident_notifications.db` and acknowledges each delivery after SQLite commits. An ACK confirms delivery to the inbox. A replay with the same ID is acknowledged again and appears only once. The current broker uses `hello`, `message`, and `ack` packets with `message_id` as the delivery key.

## Source guide and verification

| File                                     | Purpose                                                                                      |
| ---------------------------------------- | -------------------------------------------------------------------------------------------- |
| `broker.py`                              | Runs concurrent client sessions with asyncio, validates roles, and delivers queued messages. |
| `storage.py`                             | Stores subscriptions and durable queues in SQLite transactions.                              |
| `protocol.py`                            | Encodes and validates newline-delimited JSON frames, limited to 64 KiB.                      |
| `publisher.py`                           | Provides interactive and single-announcement publishing.                                     |
| `subscriber/resident_app.py`             | Displays the resident inbox and connection status.                                           |
| `subscriber/subscriber_client.py`        | Registers topics, passes announcements to a callback, and acknowledges deliveries.           |
| `subscriber/subscription_preferences.py` | Defines the exact topic keys for the three profiles.                                         |
| `subscriber/notification_manager.py`     | Stores and deduplicates notifications in the local SQLite inbox.                             |
