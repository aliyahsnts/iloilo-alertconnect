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

Run these commands in separate terminals from the project root.

1. Start the broker.
   ```powershell
   python backend/broker.py
   ```

2. Start the web dashboard.
   ```powershell
   python backend/web_server.py
   ```

3. Open [the dashboard](http://127.0.0.1:8000/). Each publisher starts on its default alerts topic. Use **Publish to** to pick an enabled destination. Expand **Manage publishing topics** to check or clear any of the five topics for that publisher.

The default address is `127.0.0.1:8765`. All programs accept `--host` and `--port`. For a classroom LAN demo, start the broker with `--host 0.0.0.0` and point clients at the broker computer's LAN IP address. The broker accepts `--database path/to/file.db`; its default is `relief.db` in the current directory.

## Publisher topic updates

- The five topics in the subscription matrix are available from each publisher's **Manage publishing topics** panel. Each publisher starts with the topics assigned to it in the matrix.
- The **Publish to** dropdown starts on the publisher's alerts topic, marks preset topics **Default**, and shows the exact broker topic key beneath the selection. The settings panel starts collapsed and displays the enabled-topic count.
- Topic changes apply independently to each publisher and survive browser refreshes while the web server runs. Restarting the web server restores the defaults. The broker still routes publications by the exact topic and each resident's subscriptions.

### Testing notes

The HTTP and TCP broker checks covered all five routes, per-publisher toggles, rejection of disabled and unknown topics, and clearing every enabled topic. JavaScript checks covered the default selection and badge, dropdown updates, the submitted topic key, and the disabled Publish button when the list is empty.

| Browser demo check | Expected result |
| --- | --- |
| Open the dashboard after restarting the web server. | The three panels select Tabuc Suba alerts, Nabitasan alerts, and Citywide alerts, respectively. Each displays a **Default** badge. The collapsed panels show 2, 2, and 1 enabled topics. |
| In the Citywide panel, enable **Tabuc Suba · Relief**, choose it in **Publish to**, and publish a demo notice after the residents are online. | The topic preview shows `relief.jaro.tabuc_suba`. Jaro Resident and City Volunteer receive the notice. |
| Clear **Tabuc Suba · Relief** in the Citywide panel while it is selected. | The dropdown falls back to **Citywide · Alerts**. The Jaro and La Paz publisher settings stay as they were. |
| Clear every topic for the Citywide publisher, then re-enable **Citywide · Alerts**. | The dropdown and **Publish to Broker** button are disabled while the list is empty. Re-enabling the topic restores both controls. |

## Subscriber behavior

In each resident panel, expand **Manage subscriptions** to check or clear any of the five topics. A **Default** badge identifies the profile's starting topics from the subscription matrix, even after a resident clears one. The **Subscribed** list and **Routing Table** show the active choices.

The broker saves changes under the resident's stable ID in SQLite. It applies the defaults on the first connection and keeps later choices, including an empty subscription list, across reconnects and restarts. Changes affect future publications. Previously queued notices continue through normal delivery and acknowledgment.

To test dynamic routing, check `relief.lapaz.nabitasan` in the Jaro resident panel and publish a new notice to that topic from the La Paz publisher. With all three residents online and their other choices at the defaults, all three receive it. Clear that topic for Jaro and publish a second notice. Only La Paz Resident and City Volunteer should receive the second notice.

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
