<div align="center">
   <img src="frontend/assets/alertconnect-logo.png" width="120" alt="Iloilo AlertConnect Logo">
   <br>
   <img src="frontend/assets/alertconnect-logo-text.png" width="300" alt="ILOILO ALERTCONNECT">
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

# Iloilo AlertConnect

Iloilo AlertConnect is a broker-based publish-subscribe system, written in Python, that sends disaster alerts and advisories to residents of Iloilo City. Barangay and city disaster offices publish alerts to topics. Residents subscribe to alerts for their own barangay, other barangays, or the whole city, and receive every matching alert, even ones published while they were offline.

## Scenario

| Publishers                   | Topic                    | Jaro Resident | La Paz Resident | City Volunteer |
| ---------------------------- | ------------------------ | ------------- | --------------- | -------------- |
| Jaro BDRRMC, Iloilo CDRRMO   | `alerts.jaro.tabuc_suba` | ✓             | —               | ✓              |
| La Paz BDRRMC, Iloilo CDRRMO | `alerts.lapaz.nabitasan` | —             | ✓               | ✓              |
| Iloilo CDRRMO                | `alerts.citywide`        | ✓             | ✓               | ✓              |

Alert topics carry disaster warnings, evacuation instructions, and advisories. Each resident column shows a profile's default subscriptions.

## How it works

![Iloilo AlertConnect architecture: three publishers send alerts to topics on the broker, which stores subscriptions and pending queues in SQLite and delivers each topic to its subscribers](frontend/assets/architectural-diagram.png)

1. A subscriber connects to the broker with a stable subscriber ID and registers its topics.
2. A publisher sends an alert with a topic to the broker.
3. The broker saves a queued copy for each matching subscriber in SQLite **before** confirming acceptance to the publisher.
4. Online subscribers receive their queued messages right away. Messages for offline subscribers stay stored.
5. A subscriber acknowledges (ACKs) each message it receives. The broker deletes that subscriber's queued copy only after the ACK arrives.
6. Any message still waiting for an ACK is resent every 5 seconds, and again whenever the subscriber reconnects.

This gives **at-least-once delivery**: a message may arrive more than once if an ACK is lost, but it is never silently dropped. Every message has a unique ID, so subscribers can recognise and discard duplicates. Each subscriber receives its messages in the order the broker accepted them. Delivery covers messages published while the subscriber has a registered subscription. Subscribing to a topic later does not fetch older alerts.

## Concepts applied

Section numbers refer to [Coulouris et al., _Distributed Systems: Concepts and Design_, 5th ed.](https://www.cdk5.net/)

- **Indirect communication (6.1).** Publishers address topics, not named residents (space uncoupling). The broker queues messages for a registered resident who is offline (time uncoupling).
- **Topic-based filtering (6.3).** The broker matches exact, case-sensitive topic keys. The dots in `alerts.jaro.tabuc_suba` only group related names. Each topic is a flat key, and wildcards such as `alerts.*` are not supported. Matching on message attributes such as severity would be content-based filtering.
- **TCP streams and marshalling (4.2–4.3).** Each message is one UTF-8 JSON object on its own line. Receivers read a complete line from the TCP stream before decoding it.
- **Message queues (6.4).** An unacknowledged delivery can be replayed. Subscribers use the message ID to avoid storing duplicates.

## Setup and run

### Requirements

- Python 3.10 or newer (developed on Python 3.11)
- No additional packages are needed. Everything uses the Python standard library, so there is no `requirements.txt`.
  The commands below use `python`. On macOS and Linux you may need `python3` instead.

### 1. Start the broker

Open a terminal in the project root and run:

```powershell
python backend/broker.py
```

You should see `Broker running at 127.0.0.1:8765. Press Ctrl+C to stop.` Leave this terminal open. It prints the broker's connections, redeliveries, and ACKs.

### 2. Start the web dashboard

Open a **second** terminal in the project root and run:

```powershell
python backend/web_server.py
```

### 3. Open the dashboard

Go to <http://127.0.0.1:8000/>. The header should show **Broker: Running**, and all three resident panels should show **Online**.

### Stopping and resetting

- To stop a program, press **Ctrl+C once** in its terminal and wait a second for it to exit.
- Subscriptions and queued messages are stored in `database/broker.db`. They survive restarts on purpose.
- To start a demo from a clean state, stop the broker and the web server, delete `database/broker.db`, then start the broker and the web server again. This clears every queued message and any subscription changes.

### Optional: command-line clients

These connect to the same broker, alongside the dashboard. Both accept `--host` and `--port` (default `127.0.0.1:8765`).

```powershell
# Send one alert, then exit
python backend/publisher.py --name "Test Publisher" --topic alerts.citywide --message "Test alert"

# Interactive mode: enter a topic and a message repeatedly
python backend/publisher.py --name "Test Publisher"

# Terminal resident. Profiles: jaro-resident, la-paz-resident, city-volunteer
python backend/subscriber.py jaro-resident

# Use a different subscriber ID, and subscribe to an extra topic
python backend/subscriber.py jaro-resident --id my-phone --topic alerts.lapaz.nabitasan
```

The terminal resident prints each alert as it arrives and accepts these commands: `subscribe <topic>`, `unsubscribe <topic>`, `disconnect`, `reconnect`, `dropacks on|off`, `status`, `inbox` (the 5 newest alerts), `help` and `quit`. Its inbox is kept in memory only.

Its subscriber ID defaults to the profile name (for example `jaro-resident`), which is separate from the dashboard's `web-jaro-resident`, so both can run at the same time. Terminal clients appear in the dashboard's **Terminal Clients** panel.

## Dashboard guide

| Area                         | What it does                                                                                                                                                                                                                                                                              |
| ---------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Header status**            | **Broker: Running** while at least one dashboard resident is connected to the broker, and **Broker: Stopped** when none are. **Monitoring API unavailable** means the web server can't be reached.                                                                                        |
| **Publisher panels**         | Three offices: Jaro BDRRMC, La Paz BDRRMC and Iloilo CDRRMO. Choose a topic in **Publish to** (the exact topic key is shown under it), pick a **Priority**, fill in **Title** and **Message**, then click **Publish to Broker**. **Fill Demo Alert** fills in a sample flood warning.     |
| **Publish notice**           | **Sent to N subscriber(s).** appears under the form after publishing. N is the number of subscribers that were online and received the alert right away. Copies for offline subscribers wait in their broker queues.                                                                      |
| **Published Alerts**         | The alerts that panel has published, with ID, title and the Sent to count. Alerts sent with `publisher.py` are listed under **Terminal Clients** instead.                                                                                                                                 |
| **Manage publishing topics** | Turns a publisher's topics on or off. The barangay offices have one topic each, and Iloilo CDRRMO has all three. A disabled topic also blocks the `publish` terminal command. These settings reset when the web server restarts.                                                          |
| **Resident status**          | **Online** (connected), **Disconnected** (after clicking **Disconnect**) or **Offline** (the connection was lost and the resident is retrying, for example while the broker is down). **Received** counts unique alerts in the inbox. **Queued at broker** counts messages not yet ACKed. |
| **Disconnect / Reconnect**   | Really closes or reopens that resident's connection to the broker.                                                                                                                                                                                                                        |
| **Drop ACKs**                | The resident keeps incoming messages but stops acknowledging them, simulating a lost ACK.                                                                                                                                                                                                 |
| **Waiting in broker queue**  | Lists the oldest 20 messages stored at the broker for that resident: _not delivered yet_ (resident offline) or _delivered, waiting for ACK_. The number in brackets is the full count. The list is read straight from `broker.db`, so it still works while the broker is stopped.         |
| **Subscribed**               | The resident's current topics. Topics from the profile's defaults are highlighted.                                                                                                                                                                                                        |
| **Manage subscriptions**     | Subscribes or unsubscribes the resident from any topic. **Default** marks the profile's starting topics. Changes are saved at the broker and survive restarts.                                                                                                                            |
| **Inbox**                    | The resident's 40 newest alerts, each with its priority badge, title, message, publisher, topic and time. A redelivered duplicate never adds a second card.                                                                                                                               |
| **Broker Monitor**           | **Delivery Statistics** (explained below) and a **Routing Table** showing which dashboard resident is subscribed to each topic.                                                                                                                                                           |
| **Terminal Clients**         | **Terminal Subscribers** lists subscribers started with `subscriber.py`, with their status, topics and queue count. **Alerts from Terminal Publishers** lists alerts sent with `publisher.py`.                                                                                            |
| **Broker Log**               | The latest 70 events: deliveries, ACKs, redeliveries, publishes, subscription changes, disconnections and reconnections of the dashboard residents, plus terminal subscribers connecting or disconnecting and alerts from terminal publishers.                                            |

**Delivery Statistics:**

| Metric                           | Meaning                                                                                             |
| -------------------------------- | --------------------------------------------------------------------------------------------------- |
| **Online Clients**               | Dashboard residents connected to the broker (0 to 3). Terminal subscribers are not counted.         |
| **Disconnected Clients**         | Dashboard residents not connected.                                                                  |
| **Queued Messages**              | Copies waiting for an ACK at the broker, for every subscriber including terminal ones.              |
| **Published Messages**           | Alerts published from the dashboard since the web server started.                                   |
| **Delivered Messages**           | Unique alerts in the three resident inboxes.                                                        |
| **Delivery Acknowledgment Rate** | ACKs sent by the dashboard residents compared with the messages they received, duplicates included. |
| **Duplicates Dropped**           | Redeliveries the dashboard residents recognised by message ID and discarded.                        |

## Terminal commands

Everything the dashboard buttons do can also be typed into the web server's terminal (the one running `web_server.py`). Type a command and press **Enter**. There is no prompt symbol, so log lines printed while you type stay readable. Commands and buttons use the same code, so a command typed in the terminal shows up on the dashboard within 3 seconds, and button clicks print in the terminal (except **Manage publishing topics**).

| Command                                                        | What it does                                                                                        | Example                                                                    |
| -------------------------------------------------------------- | --------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------- |
| `publish <publisher> <topic> "<title>" "<message>" [priority]` | Publishes an alert. The priority is `CRITICAL`, `WARNING` or `ADVISORY`, and defaults to `WARNING`. | `publish citywide jaro "Flood warning" "Water levels are rising" CRITICAL` |
| `subscribe <resident> <topic>`                                 | Subscribes a resident to a topic.                                                                   | `subscribe a lapaz`                                                        |
| `unsubscribe <resident> <topic>`                               | Unsubscribes a resident from a topic.                                                               | `unsubscribe a lapaz`                                                      |
| `disconnect <resident>`                                        | Closes the resident's connection to the broker, like the **Disconnect** button.                     | `disconnect a`                                                             |
| `reconnect <resident>`                                         | Reconnects the resident, which then catches up on its queued messages.                              | `reconnect a`                                                              |
| `dropacks <resident> on\|off`                                  | Turns **Drop ACKs** on or off for a resident.                                                       | `dropacks c on`                                                            |
| `status`                                                       | Shows each resident's connection, queue count, received count, Drop ACKs setting and topics.        | `status`                                                                   |
| `queue <resident>`                                             | Lists the messages waiting in that resident's broker queue.                                         | `queue a`                                                                  |
| `help`                                                         | Lists the commands.                                                                                 | `help`                                                                     |
| `quit`                                                         | Stops the web server. Ctrl+C also works.                                                            | `quit`                                                                     |

**Names you can use:**

| Kind       | Accepted names                                                                                                                                  |
| ---------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| Residents  | `a` or `jaro`, `b` or `lapaz`, `c` or `volunteer`                                                                                               |
| Publishers | `jaro` (Jaro BDRRMC), `lapaz` (La Paz BDRRMC), `citywide` or `cdrrmo` (Iloilo CDRRMO)                                                           |
| Topics     | `jaro`, `lapaz`, `citywide`, `tabuc_suba`, `nabitasan`, or the full name: `alerts.jaro.tabuc_suba`, `alerts.lapaz.nabitasan`, `alerts.citywide` |

Put quotes around titles and messages that contain spaces. The same rules apply as on the dashboard: a publisher can only post to its own topics, and only to topics enabled under **Manage publishing topics**. Unknown topics are rejected with an error such as `Error: Unknown topic: …`.

Turning a publisher's topics on or off is dashboard-only, because the page loads those settings once when it opens.

**Example: the at-least-once demo from the terminal**

```text
dropacks c on
publish citywide citywide "Curfew" "Stay indoors"
queue c
dropacks c off
```

`queue c` lists the alert as still waiting at the broker. Within about 5 seconds of `dropacks c off`, the terminal prints `Broker confirmed ACK: … removed from web-city-volunteer's queue`.

## Testing and demo

Run these tests in order, starting from a clean state: stop the broker, delete `database/broker.db`, start the broker and the web server, then open the dashboard. Each test lists what to do and what you should see. Every step can also be done with a [terminal command](#terminal-commands), and the log lines below print in the web server's terminal as well as the Broker Log.

### 1. Broker-based publish-subscribe system

**Goal:** publishers and subscribers never talk to each other directly. Everything passes through the broker.

1. In **Publisher 1 — Jaro**, click **Fill Demo Alert**, then **Publish to Broker**.
   **Expected:**

- The publisher shows **Sent to 2 subscriber(s).**, a count that comes from the broker's reply.
- The alert appears in Resident A's and Resident C's inboxes.
- The Broker Log shows, for each recipient: `Delivered alerts.jaro.tabuc_suba (…) to web-…`, then `… sent ACK for …`, then `Broker confirmed ACK: … removed from …'s queue`.

The publisher never names a resident. It sends to a topic, and the broker decides who receives it.

### 2. Multiple publishers and subscribers

**Goal:** several publishers and subscribers connected at the same time.

1. Publish one alert from each of the three publisher panels.
2. _(Optional)_ In a third terminal, run `python backend/subscriber.py city-volunteer` to add a terminal subscriber.
3. _(Optional)_ In a fourth terminal, run `python backend/publisher.py --name "Test Publisher" --topic alerts.citywide --message "Hello from the CLI"`.
   **Expected:**

- The Broker Monitor shows **Online Clients: 3**, the three dashboard residents, each on its own TCP connection.
- Every alert reaches every subscriber of its topic, whichever publisher sent it. A citywide alert reaches all three residents.
- With the optional steps, the terminal subscriber appears as **Online** under **Terminal Clients** and prints every alert. The CLI prints `Accepted … for N subscriber(s).`, its alert reaches the terminal subscriber and all dashboard residents, and it is listed under **Alerts from Terminal Publishers**.

### 3. Topic-based filtering

**Goal:** subscribers receive only the topics they are subscribed to.

1. Publish a **Nabitasan · Alerts** notice from **Publisher 2 — La Paz**.
2. In Resident A's panel, open **Manage subscriptions** and check `alerts.lapaz.nabitasan`.
3. Publish a second La Paz notice.
4. Uncheck `alerts.lapaz.nabitasan` for Resident A, then publish a third La Paz notice.
   **Expected:**

| Notice | Resident A (Jaro) | Resident B (La Paz) | Resident C (Volunteer) |
| ------ | ----------------- | ------------------- | ---------------------- |
| First  | —                 | ✓                   | ✓                      |
| Second | ✓                 | ✓                   | ✓                      |
| Third  | —                 | ✓                   | ✓                      |

- The **Routing Table** and Resident A's **Subscribed** list update after each change.
- Topics are exact and case-sensitive. Unknown topics are rejected:

```powershell
python backend/publisher.py --name Test --topic Alerts.Citywide --message x
```

prints `Publisher error: Unknown topic: Alerts.Citywide`.

### 4. At-least-once delivery guarantees

**Goal:** a message is kept and resent until the subscriber acknowledges it, and duplicates are handled.

1. Tick **Drop ACKs** on Resident C.
2. Publish a **Citywide · Alerts** notice from **Publisher 3 — Citywide**.
3. Wait 10–15 seconds.
4. Untick **Drop ACKs** on Resident C.
   **Expected while Drop ACKs is on:**

- The alert appears in Resident C's inbox **once**.
- Resident C's **Waiting in broker queue** box lists it as _delivered, waiting for ACK_, and **Queued at broker** stays at 1.
- About every 5 seconds the Broker Log shows `web-city-volunteer withheld ACK for …` and `Redelivery #2 of … to web-city-volunteer: duplicate dropped`, then #3, and so on. The broker terminal prints `Redelivered … to web-city-volunteer (attempt N, still no ACK)`.
- **Duplicates Dropped** in the Broker Monitor increases with each redelivery.
  **Expected after unticking:**

- On the next redelivery the resident sends its ACK, and the Broker Log shows `Broker confirmed ACK: … removed from web-city-volunteer's queue`.
- The queue box shows **Queue is empty.** and the inbox still has only one copy of the alert.
  This shows both halves of the guarantee: the broker never gives up on an unacknowledged message, and the subscriber uses the message ID to discard the extra copies.

### 5. Persistent/durable queues for offline subscribers

**Goal:** queued messages are stored on disk and survive a broker crash or restart, not just a subscriber going offline.

1. Click **Disconnect** on Resident A. Its status changes to **Disconnected** and the button to **Reconnect**.
2. Publish two alerts from **Publisher 1 — Jaro**.
3. Stop the broker: press **Ctrl+C** in its terminal, or close the terminal window to simulate a crash.
4. While the broker is stopped, check the queue on disk. Either look at Resident A's queue box, which reads `broker.db` directly, or run:

```powershell
python -c "import sqlite3; [print(r) for r in sqlite3.connect('database/broker.db').execute('SELECT subscriber_id, topic, created_at FROM pending')]"
```

5. _(Optional)_ Try to publish from any panel. The notice shows **Not sent: Broker unavailable: …**, because the publisher is never told an alert was accepted unless the broker stored it.
6. Start the broker again with `python backend/broker.py`. Leave Resident A disconnected for now.
   **Expected:**

- After step 2, Resident C receives both alerts immediately, while Resident A's queue box lists them as _not delivered yet_.
- During step 4 the header shows **Broker: Stopped** and Residents B and C show **Offline**, but both messages are still listed for `web-jaro-resident`. They exist only in `database/broker.db`, because the broker process is gone.
- After step 6, Residents B and C reconnect on their own, and Resident A's queue still lists both messages.
  A queue held only in memory would have been lost when the broker stopped. These messages survive because `storage.py` writes each queued copy to SQLite before the broker confirms the publish.

### 6. Subscriber disconnection and reconnection with message catch-up

**Goal:** a subscriber that comes back receives everything it missed, in order.

Continue from test 5, with Resident A still disconnected and two messages queued.

1. Publish one more alert from **Publisher 1 — Jaro**.
2. Click **Reconnect** on Resident A.
   **Expected:**

- The Broker Log shows `web-jaro-resident connected: catching up on 3 queued message(s)`, and the broker terminal prints the same.
- All three alerts appear in Resident A's inbox in publication order, each followed by an ACK in the log.
- Resident A's queue box shows **Queue is empty.** and **Queued at broker** returns to 0.
  **Optional, large backlog:** disconnect Resident A, publish 60 or more alerts, then reconnect. The whole backlog arrives within a few seconds and the queue returns to 0.

### Automated fault tests

`fault_test.py` runs eight fault-injection tests without the dashboard:

```powershell
python backend/fault_test.py
```

It starts its own broker on port 8899 with a temporary database, so it never touches `database/broker.db` or a demo that is already running. It takes about a minute, prints a PASS/FAIL table, and writes the details to `fault_test_results.md` in the project root.

| Test | Fault injected                                       | What it checks                                              |
| ---- | ---------------------------------------------------- | ----------------------------------------------------------- |
| F1   | Subscriber never ACKs (Drop ACKs)                    | Resends every 5 s, duplicates dropped, queue clears         |
| F2   | Subscriber offline while 3 alerts are published      | All 3 queued, delivered in order on reconnect               |
| F3   | Subscriber connection cut before it ACKs             | The same message is redelivered when it returns             |
| F4   | Broker process killed with alerts queued             | Queue survives on disk, clients reconnect, alerts delivered |
| F5   | Publishing while the broker is down                  | The publisher gets an error, nothing is half-saved          |
| F6   | 120 alerts published while a subscriber is offline   | Full catch-up, in order                                     |
| F7   | Eight kinds of invalid message                       | Each rejected with an error, broker keeps running           |
| F8   | 5 publishers sending 20 alerts each at the same time | All 100 delivered once, each publisher's order kept         |

## Source guide

| File                                  | Purpose                                                                                                          |
| ------------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| `backend/broker.py`                   | The broker. Handles concurrent clients with asyncio, routes alerts by topic, and resends unACKed ones.           |
| `backend/storage.py`                  | SQLite storage for subscriptions, per-subscriber durable queues, publications and presence.                      |
| `backend/protocol.py`                 | Encodes and validates newline-delimited JSON messages, limited to 64 KiB each.                                   |
| `backend/subscription_preferences.py` | The topic list, short topic names, and the three subscriber profiles with their default topics.                  |
| `backend/publisher.py`                | Publisher client and the three publisher profiles. Run it from the terminal for one alert or interactive use.    |
| `backend/subscriber.py`               | Subscriber client: registers topics, receives alerts, sends ACKs and drops duplicates. Also a terminal resident. |
| `backend/web_server.py`               | Serves the dashboard and runs its three publishers and three resident subscribers.                               |
| `backend/console.py`                  | The commands typed into the web server's terminal.                                                               |
| `backend/fault_test.py`               | Automated fault tests F1–F8.                                                                                     |
| `frontend/index.html`                 | The dashboard page and its publisher, Drop ACKs and Disconnect controls.                                         |
| `frontend/ui_monitor.js`              | Polls the web server every 3 seconds and fills in the dashboard.                                                 |
| `frontend/ui_theme.css`               | Colors, fonts and spacing.                                                                                       |
| `frontend/ui_components.css`          | Styles for each part of the dashboard.                                                                           |
| `frontend/assets/`                    | Logos and the architecture diagram.                                                                              |
| `database/broker.db`                  | Created by the broker on first run. Holds subscriptions and queued messages.                                     |

## Known limitations

- The broker and the web server always run on `127.0.0.1`, and the web server always uses port 8000. `broker.py` accepts `--port` and `--db`, but the dashboard always connects to port 8765 and reads `database/broker.db`, so keep the defaults when using the dashboard.
- Dashboard inboxes, published-alert lists, statistics, and publisher topic settings are kept in the web server's memory and reset when it restarts. The broker's queues and subscriptions are not affected.
- The header's **Broker: Running** status is based on the dashboard residents' connections. If all three residents are disconnected, it shows **Stopped** even though the broker is running.
- Subscribing to a topic does not fetch alerts that were published before the subscription.
- Publishing permissions are checked by the dashboard and its terminal commands, not by the broker. `publisher.py` can post to any known topic under any name.
- If the broker stores an alert but its reply to the publisher is lost, the publisher reports an error even though the alert was queued.
- Queues are first in, first out. A CRITICAL alert waits behind any backlog, because the priority is only text inside the message body.
- Unacknowledged messages are retried forever and never expire, so the queue of a subscriber that never returns keeps growing.
- There is one broker. While it is down nobody can publish or receive, although queued messages are kept on disk.
