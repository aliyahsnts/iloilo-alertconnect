# Barangay Relief Notification System

Project plan for Option 2: Build a Publish-Subscribe Messaging System.

This project will use Python to send relief operation announcements to residents in Iloilo City. Residents can subscribe to their barangay's topic to receive updates about relief distribution schedules, pickup locations, and other announcements. They can also subscribe to other barangays if they want to receive those updates.

The repository is still at the planning stage. The features and commands below describe the proposed implementation.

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

## Planned implementation

- Python broker, publisher client, and subscriber client in separate files.
- Socket connections with JSON messages for publishing, subscribing, delivery, and acknowledgments.
- SQLite storage for subscriptions and pending messages, so they can survive a broker restart.
- Topic-based filtering using exact topic names.
- Multiple publishers and subscribers connected at the same time.

We will use topic-based filtering because announcements are grouped by barangay. Content-based filtering could support more specific rules, such as receiving only food distribution announcements, but would require checking message fields against each subscriber's rules. The design document will explain this trade-off with reference to Chapter 6.3.

## Setup and run (planned)

These commands are placeholders until the Python files are added. Run them from the project folder, with each client in a separate terminal.

1. Install Python 3 and check that it is available:

   ```bash
   python --version
   ```

2. Install dependencies once `requirements.txt` is added:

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

The publisher client is planned to prompt for a topic and announcement. Connection settings and final command options will be documented after implementation.

