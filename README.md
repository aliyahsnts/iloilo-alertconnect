# Barangay Relief Notification System

Initial implementation for Option 2: Build a Publish-Subscribe Messaging System.

This project uses Python to send relief operation announcements to residents in Iloilo City. Residents can subscribe to their barangay's topic to receive updates about relief distribution schedules, pickup locations, and other announcements. They can also subscribe to other barangays if they want to receive those updates.

This first version is a terminal application with a concurrent TCP broker and SQLite persistence. Comments in the source explain the protocol, queue lifecycle, and acknowledgment handling to guide future revisions.

## Scenario

The main publisher is the **Iloilo City Relief Operations Team**. A **Barangay Relief Coordinator** will act as a second publisher for local updates, so the demo includes at least two publishers.

The initial topics are:

- Brgy. Tabuc Suba
- Brgy. Calaparan
- Brgy. San Juan

Example subscribers:

| Subscriber | Barangay | Subscribed topics |
| --- | --- | --- |
| Subscriber A | Tabuc Suba | Tabuc Suba |
| Subscriber B | Calaparan | Calaparan |
| Subscriber C | San Juan | San Juan and Tabuc Suba |

For example, when the Iloilo City Relief Operations Team publishes a message under Tabuc Suba, only Subscribers A and C should receive it. Subscriber A can later subscribe to Calaparan or San Juan too.

If Subscriber A goes offline, messages matching their subscriptions will stay in their durable queue. Once they reconnect using the same subscriber ID, they should receive the pending messages.

## How it will work

```text
Iloilo City Relief Operations Team --\
                                     > Broker --> Matching subscribers
Barangay Relief Coordinator --------/     |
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

We will use topic-based filtering because announcements are grouped by barangay. Content-based filtering could support more specific rules, such as receiving only food distribution announcements, but would require checking message fields against each subscriber's rules. The design document will explain this trade-off with reference to Chapter 6.3.

## Setup and run

Run these commands from the project folder, with each client in a separate terminal. No third-party packages are needed.

1. Install Python 3.10 or later and check that it is available:

   ```bash
   python --version
   ```

2. Optionally check the dependency file (it contains no external dependencies):

   ```bash
   python -m pip install -r requirements.txt
   ```

3. Start the broker:

   ```bash
   python broker.py
   ```

4. Start subscriber clients:

   ```bash
   python subscriber.py --id subscriber-a --topic "Brgy. Tabuc Suba"
   python subscriber.py --id subscriber-b --topic "Brgy. Calaparan"
   python subscriber.py --id subscriber-c --topic "Brgy. San Juan" --topic "Brgy. Tabuc Suba"
   ```

5. Start the two publisher clients:

   ```bash
   python publisher.py --name "Iloilo City Relief Operations Team"
   python publisher.py --name "Barangay Relief Coordinator"
   ```

The publisher prompts for an exact topic name and announcement. Leave the topic blank to exit. You can also publish a single announcement:

```bash
python publisher.py --name "Iloilo City Relief Operations Team" --topic "Brgy. Tabuc Suba" --message "Relief distribution at the barangay hall tomorrow at 9 AM."
```

The default address is `127.0.0.1:8765`. All programs accept `--host` and `--port`. For a classroom LAN demo, start the broker with `--host 0.0.0.0` and point clients at the broker computer's LAN IP address. The broker accepts `--database path/to/file.db`; its default is `relief.db` in the current directory.

## Offline delivery demo

1. Start the broker and the three example subscribers above. Wait for their connected messages.
2. Publish to `Brgy. Tabuc Suba`. Only A and C receive it.
3. Stop A with Ctrl+C, then publish another announcement to that topic.
4. Optionally stop and restart the broker using the same database file.
5. Restart A with the same `--id`. A receives its queued announcement and acknowledges it automatically.

Subscriptions persist and are additive: reconnecting with extra `--topic` options adds subscriptions, and omitting them resumes the saved subscriptions. Topic names are case-sensitive, and any nonempty topic name is accepted. A second simultaneous connection using the same subscriber ID is rejected. Subscribers retry connection failures every three seconds.

Messages are acknowledged after the subscriber prints them. Display is not proof that a person read the announcement. An interrupted acknowledgment can cause a duplicate with the same message ID; this version displays that ID but does not suppress duplicates. Messages remain queued until acknowledgment, without an expiry period. Retrying a publish after losing its acceptance response may create a second message with a new ID.

## Source guide and verification

| File | Purpose |
| --- | --- |
| `broker.py` | Runs concurrent client sessions with asyncio, validates roles, and delivers queued messages. |
| `storage.py` | Stores subscriptions and durable queues in SQLite transactions. |
| `protocol.py` | Encodes and validates newline-delimited JSON frames, limited to 64 KiB. |
| `publisher.py` | Provides interactive and single-announcement publishing. |
| `subscriber.py` | Registers topics, displays deliveries, acknowledges, and reconnects. |
| `tests/test_system.py` | Tests routing, persistence, replay, acknowledgments, and protocol rejection. |

```bash
python -m unittest discover -s tests -v
```

This is a classroom prototype. It has no authentication, encryption, unsubscribe command, GUI, or SMS delivery. Subscriber IDs identify queues rather than authenticated users. Use only a trusted local demo network. SQLite operations run on the broker's event-loop thread, which keeps queue transactions straightforward for this initial small-scale system.

