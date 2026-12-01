# Fault test results

Run on 2026-12-01 19:51 with Python 3.11.9 on Windows 10. 8 of 8 tests passed in 23 s.

| # | Fault | Requirement | Result | Time |
| --- | --- | --- | --- | --- |
| F1 | Lost ACK | At-least-once delivery | PASS | 14.9 s |
| F2 | Subscriber offline | Durable queues; disconnection and reconnection with catch-up | PASS | 0.7 s |
| F3 | Subscriber crash before ACK | At-least-once delivery | PASS | 0.2 s |
| F4 | Broker crash | Persistent/durable queues | PASS | 2.8 s |
| F5 | Publish while broker is down | Broker-based publish-subscribe | PASS | 2.5 s |
| F6 | Large backlog (120 alerts) | Disconnection and reconnection with catch-up | PASS | 0.9 s |
| F7 | Bad input | Broker-based publish-subscribe; topic-based filtering | PASS | 0.1 s |
| F8 | Concurrent publishers | Multiple publishers & subscribers | PASS | 0.5 s |

## F1 — Lost ACK

- **Fault injected:** Subscriber keeps the alert but never ACKs it (Drop ACKs).
- **Expected:** Broker keeps the message and resends it every 5 s; subscriber drops the duplicates; the queue clears once ACKs resume.
- **Observed:** Message 5a97941a stayed queued (1) and was resent 2 times in 11 s; the inbox showed it 1 time(s); queue cleared after the next resend was ACKed.
- **Result:** PASS

## F2 — Subscriber offline

- **Fault injected:** Subscriber closes its connection; 3 alerts are published while it is away.
- **Expected:** All 3 are queued for it; on reconnect it receives all 3, in publication order, and the queue empties.
- **Observed:** 0 of 3 were sent immediately and 3 were queued; after reconnecting it received ['offline 1', 'offline 2', 'offline 3'] and the queue went to 0.
- **Result:** PASS

## F3 — Subscriber crash before ACK

- **Fault injected:** Subscriber receives an alert, then its connection is cut before it sends the ACK.
- **Expected:** The broker keeps the alert and delivers the same message again when the subscriber returns.
- **Observed:** Message e65f2a3d was received, then the subscriber died; 1 copy stayed queued; on return it was redelivered with the same ID and the queue cleared.
- **Result:** PASS

## F4 — Broker crash

- **Fault injected:** The broker process is killed with 2 alerts queued for an offline subscriber, then restarted.
- **Expected:** The queued alerts survive on disk, online subscribers reconnect by themselves, and the offline subscriber still receives both alerts in order.
- **Observed:** With the broker dead, the database still held 2 queued alerts; the online subscriber reconnected by itself; the offline one received ['before crash 1', 'before crash 2'] and the queue went to 0.
- **Result:** PASS

## F5 — Publish while broker is down

- **Fault injected:** A publisher tries to send an alert while the broker process is not running.
- **Expected:** The publisher gets an error straight away (it is never told the alert was accepted), nothing is half-saved, and publishing works again once the broker is back.
- **Observed:** The publisher got ConnectionRefusedError; the alert was not found in the database; after restarting, publishing worked.
- **Result:** PASS

## F6 — Large backlog (120 alerts)

- **Fault injected:** 120 alerts are published while a subscriber is offline.
- **Expected:** All are queued; on reconnect all are delivered in order without stalling, and the queue empties.
- **Observed:** 120 were queued; after reconnecting, 120 arrived in 0.3 s, all in order; queue left: 0.
- **Result:** PASS

## F7 — Bad input

- **Fault injected:** 8 kinds of invalid message are sent straight to the broker.
- **Expected:** Each one is rejected with an ERROR reply, and the broker keeps running and serving other clients.
- **Observed:** malformed JSON → rejected ("Expecting value: line 1 column 1 (char 0)"); command before HELLO → rejected ("Send HELLO first"); unknown topic → rejected ("Unknown topic: alerts.unknown"); wrong-case topic → rejected ("Unknown topic: Alerts.Citywide"); body over 1000 characters → rejected ("body must be nonempty text of at most 1000 characters"); message over 64 KiB → rejected ("Separator is found, but chunk is longer than limit"); subscriber trying to publish → rejected ("Only publishers can publish"); unknown command → rejected ("Unknown command: SELFDESTRUCT"). Broker still running and still accepting normal alerts.
- **Result:** PASS

## F8 — Concurrent publishers

- **Fault injected:** 5 publishers each send 20 alerts at the same time.
- **Expected:** All 100 reach the subscriber exactly once in its inbox, each publisher's alerts stay in order, and nothing is left queued.
- **Observed:** 100 unique alerts received (0 duplicate deliveries dropped), each publisher in order; queue left: 0; publisher errors: 0.
- **Result:** PASS
