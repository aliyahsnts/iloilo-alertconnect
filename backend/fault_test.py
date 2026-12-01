# fault_test.py
# this file runs the fault tests for the fault test report. each test injects a fault on purpose (a lost ACK, a crash, bad input, ...) and checks the system still behaves the way it should.
# it starts its own broker on a test port with a fresh test database, so it never touches database/broker.db or a demo that's already running.
#     python backend/fault_test.py
# it prints a pass/fail table and writes the details to fault_test_results.md in the project folder.

import json
import platform
import socket
import subprocess
import sys
import tempfile
import threading
import time
from datetime import datetime
from pathlib import Path

from protocol import connect, encode, receive
from publisher import Publisher, publish_alert
from storage import Storage
from subscriber import Subscriber

HERE = Path(__file__).resolve().parent
RESULTS_FILE = HERE.parent / "fault_test_results.md"
HOST = "127.0.0.1"
TEST_PORT = 8899  # not the real broker's 8765, so a running demo isn't affected
JARO, LA_PAZ, CITY = "alerts.jaro.tabuc_suba", "alerts.lapaz.nabitasan", "alerts.citywide"

results = []  # one dict per test, for the table and the results file


# ======= helpers =======================================

# wait_until - keep checking a condition until it's true or time runs out
def wait_until(check, timeout=10.0, step=0.1):
    end = time.time() + timeout
    while time.time() < end:
        if check():
            return True
        time.sleep(step)
    return check()


# TestBroker - a broker of our own, on the test port, with a throwaway database
class TestBroker:

    def __init__(self):
        self.folder = Path(tempfile.mkdtemp(prefix="reliefconnect_fault_test_"))
        self.db = self.folder / "fault_test.db"
        self.log_path = self.folder / "broker.log"
        self.proc = None

    # start - run broker.py and wait until it accepts connections
    def start(self):
        log = open(self.log_path, "a")
        self.proc = subprocess.Popen(
            [sys.executable, "-u", str(HERE / "broker.py"), "--port", str(TEST_PORT), "--db", str(self.db)],
            stdout=log, stderr=subprocess.STDOUT)
        if not wait_until(self.accepting, timeout=10):
            raise RuntimeError("the test broker didn't start (is port 8899 in use?)")

    def accepting(self):
        try:
            socket.create_connection((HOST, TEST_PORT), timeout=0.3).close()
            return True
        except OSError:
            return False

    # crash - kill the broker process straight away, like a crash or a power cut
    def crash(self):
        self.proc.kill()
        self.proc.wait()

    def running(self):
        return self.proc is not None and self.proc.poll() is None

    def stop(self):
        if self.running():
            self.proc.terminate()
            self.proc.wait()

    # queued - how many messages are waiting in this subscriber's queue, read from the database file
    def queued(self, subscriber_id):
        with Storage(self.db, read_only=True) as db:
            return db.count_pending(subscriber_id)


# new_subscriber - start a subscriber on the test broker and wait until it's online
def new_subscriber(subscriber_id, topics):
    logs = []
    sub = Subscriber(subscriber_id, topics, host=HOST, port=TEST_PORT, log=logs.append)
    sub.logs = logs
    sub.start()
    if not wait_until(lambda: sub.online, timeout=5):
        raise RuntimeError(f"{subscriber_id} couldn't connect")
    return sub


# publish - publish one alert as Iloilo CDRRMO (allowed on every topic) and return the broker's reply
def publish(topic, title):
    return publish_alert("citywide", topic, "WARNING", title, "fault test", host=HOST, port=TEST_PORT)


# titles - the titles in a subscriber's inbox, oldest first
def titles(sub):
    return [m["body"].split("\n")[0].replace("[WARNING] ", "") for m in reversed(sub.state(10_000)["inbox"])]


# raw_client - talk to the broker directly, to send things a normal client never would
def raw_client():
    sock = socket.create_connection((HOST, TEST_PORT), timeout=5)
    return sock, sock.makefile("rb")


def raw_reply(stream):
    line = stream.readline()
    return json.loads(line) if line else {"type": "<connection closed>"}


# record - save a test result and print it
def record(number, name, requirement, fault, expected, observed, passed, started):
    seconds = time.time() - started
    results.append({"number": number, "name": name, "requirement": requirement, "fault": fault,
                    "expected": expected, "observed": observed, "passed": passed, "seconds": seconds})
    print(f"  {'PASS' if passed else 'FAIL'}  F{number} {name}  ({seconds:.1f}s)")
    if not passed:
        print(f"        observed: {observed}")


# ======= the fault tests =======================================

# F1 - lost ACK: the subscriber gets the alert but its ACK never reaches the broker
def test_lost_ack(broker):
    started = time.time()
    sub = new_subscriber("ft-lost-ack", [CITY])
    sub.set_drop_acks(True)
    message_id = publish(CITY, "lost ack test")["message_id"]
    time.sleep(11)  # long enough for at least two 5-second resends
    queued_while_dropping = broker.queued("ft-lost-ack")
    resends = sub.duplicates
    copies_in_inbox = titles(sub).count("lost ack test")
    sub.set_drop_acks(False)
    cleared = wait_until(lambda: broker.queued("ft-lost-ack") == 0, timeout=7)
    passed = queued_while_dropping == 1 and resends >= 2 and copies_in_inbox == 1 and cleared
    record(1, "Lost ACK", "At-least-once delivery",
           "Subscriber keeps the alert but never ACKs it (Drop ACKs).",
           "Broker keeps the message and resends it every 5 s; subscriber drops the duplicates; "
           "the queue clears once ACKs resume.",
           f"Message {message_id[:8]} stayed queued ({queued_while_dropping}) and was resent {resends} times in 11 s; "
           f"the inbox showed it {copies_in_inbox} time(s); queue {'cleared' if cleared else 'did NOT clear'} "
           "after the next resend was ACKed.",
           passed, started)
    sub.disconnect()


# F2 - subscriber goes offline while alerts are published
def test_subscriber_offline(broker):
    started = time.time()
    sub = new_subscriber("ft-offline", [JARO])
    sub.disconnect()
    wait_until(lambda: not sub.online, timeout=3)
    sent_right_away = [publish(JARO, f"offline {i}")["sent_recipients"] for i in (1, 2, 3)]
    queued_while_away = broker.queued("ft-offline")
    sub.reconnect()
    caught_up = wait_until(lambda: len(titles(sub)) == 3 and broker.queued("ft-offline") == 0, timeout=5)
    order = titles(sub)
    passed = sent_right_away == [0, 0, 0] and queued_while_away == 3 and caught_up and \
        order == ["offline 1", "offline 2", "offline 3"]
    record(2, "Subscriber offline", "Durable queues; disconnection and reconnection with catch-up",
           "Subscriber closes its connection; 3 alerts are published while it is away.",
           "All 3 are queued for it; on reconnect it receives all 3, in publication order, and the queue empties.",
           f"0 of 3 were sent immediately and {queued_while_away} were queued; after reconnecting it received "
           f"{order} and the queue went to {broker.queued('ft-offline')}.",
           passed, started)
    sub.disconnect()


# F3 - subscriber crashes after receiving an alert but before ACKing it
def test_subscriber_crash(broker):
    started = time.time()
    hello = {"type": "HELLO", "role": "subscriber", "subscriber_id": "ft-crash", "topics": [CITY],
             "initialize_topics": True, "listen": True}
    sock, stream, _ = connect(hello, HOST, TEST_PORT)
    message_id = publish(CITY, "crash test")["message_id"]
    first = receive(stream)  # the alert arrives...
    sock.close()             # ...and the subscriber dies without sending its ACK
    stream.close()
    wait_until(lambda: broker.queued("ft-crash") == 1, timeout=3)
    queued_after_crash = broker.queued("ft-crash")
    sub = new_subscriber("ft-crash", [CITY])  # the same subscriber comes back
    got_again = wait_until(lambda: any(m["message_id"] == message_id for m in sub.state()["inbox"]), timeout=5)
    cleared = wait_until(lambda: broker.queued("ft-crash") == 0, timeout=3)
    passed = first.get("message_id") == message_id and queued_after_crash == 1 and got_again and cleared
    record(3, "Subscriber crash before ACK", "At-least-once delivery",
           "Subscriber receives an alert, then its connection is cut before it sends the ACK.",
           "The broker keeps the alert and delivers the same message again when the subscriber returns.",
           f"Message {message_id[:8]} was received, then the subscriber died; {queued_after_crash} copy stayed "
           f"queued; on return it was {'redelivered with the same ID' if got_again else 'NOT redelivered'} "
           f"and the queue {'cleared' if cleared else 'did NOT clear'}.",
           passed, started)
    sub.disconnect()


# F4 - the broker crashes while messages are waiting in a queue
def test_broker_crash(broker):
    started = time.time()
    away = new_subscriber("ft-broker-crash", [JARO])
    online = new_subscriber("ft-stays-online", [CITY])
    away.disconnect()
    wait_until(lambda: not away.online, timeout=3)
    publish(JARO, "before crash 1")
    publish(JARO, "before crash 2")
    broker.crash()  # kill -9 style: no clean shutdown, nothing saved on the way out
    on_disk_while_down = broker.queued("ft-broker-crash")  # the database file is still readable
    broker.start()
    reconnected = wait_until(lambda: online.online, timeout=6)
    away.reconnect()
    caught_up = wait_until(lambda: titles(away) == ["before crash 1", "before crash 2"]
                           and broker.queued("ft-broker-crash") == 0, timeout=6)
    passed = on_disk_while_down == 2 and reconnected and caught_up
    record(4, "Broker crash", "Persistent/durable queues",
           "The broker process is killed with 2 alerts queued for an offline subscriber, then restarted.",
           "The queued alerts survive on disk, online subscribers reconnect by themselves, and the offline "
           "subscriber still receives both alerts in order.",
           f"With the broker dead, the database still held {on_disk_while_down} queued alerts; the online "
           f"subscriber {'reconnected by itself' if reconnected else 'did NOT reconnect'}; the offline one "
           f"received {titles(away)} and the queue went to {broker.queued('ft-broker-crash')}.",
           passed, started)
    away.disconnect()
    online.disconnect()


# F5 - a publisher tries to publish while the broker is down
def test_publish_while_down(broker):
    started = time.time()
    broker.crash()
    try:
        publish(CITY, "nobody home")
        error = None
    except OSError as e:
        error = type(e).__name__
    broker.start()
    with Storage(broker.db, read_only=True) as db:
        saved = any("nobody home" in p["body"] for p in db.recent_publications(limit=100))
    works_again = publish(CITY, "after restart")["message_id"] is not None
    passed = error is not None and not saved and works_again
    record(5, "Publish while broker is down", "Broker-based publish-subscribe",
           "A publisher tries to send an alert while the broker process is not running.",
           "The publisher gets an error straight away (it is never told the alert was accepted), nothing is "
           "half-saved, and publishing works again once the broker is back.",
           f"The publisher got {error or 'NO error'}; the alert was {'found' if saved else 'not found'} in the "
           f"database; after restarting, publishing {'worked' if works_again else 'failed'}.",
           passed, started)


# F6 - a big backlog builds up while a subscriber is offline
def test_large_backlog(broker):
    started = time.time()
    count = 120
    sub = new_subscriber("ft-backlog", [CITY])
    sub.disconnect()
    wait_until(lambda: not sub.online, timeout=3)
    with Publisher("Fault Test", HOST, TEST_PORT) as publisher:
        for i in range(count):
            publisher.publish(CITY, f"[WARNING] backlog {i:03d}\n\nfault test")
    queued = broker.queued("ft-backlog")
    reconnected_at = time.time()
    sub.reconnect()
    done = wait_until(lambda: len(titles(sub)) == count and broker.queued("ft-backlog") == 0, timeout=20)
    took = time.time() - reconnected_at
    in_order = titles(sub) == [f"backlog {i:03d}" for i in range(count)]
    passed = queued == count and done and in_order
    record(6, f"Large backlog ({count} alerts)", "Disconnection and reconnection with catch-up",
           f"{count} alerts are published while a subscriber is offline.",
           "All are queued; on reconnect all are delivered in order without stalling, and the queue empties.",
           f"{queued} were queued; after reconnecting, {len(titles(sub))} arrived in {took:.1f} s, "
           f"{'all in order' if in_order else 'NOT in order'}; queue left: {broker.queued('ft-backlog')}.",
           passed, started)
    sub.disconnect()


# F7 - bad or unexpected input reaches the broker
def test_bad_input(broker):
    started = time.time()
    checks = []

    def expect_error(label, lines, needs_hello=None):
        sock, stream = raw_client()
        if needs_hello:
            sock.sendall(encode(needs_hello))
            raw_reply(stream)  # READY
        for line in lines:
            sock.sendall(line)
        reply = raw_reply(stream)
        sock.close()
        checks.append((label, reply.get("type") == "ERROR", reply.get("detail", reply.get("type"))))

    publisher_hello = {"type": "HELLO", "role": "publisher", "name": "Fault Test"}
    subscriber_hello = {"type": "HELLO", "role": "subscriber", "subscriber_id": "ft-bad", "topics": [CITY],
                        "listen": False}
    expect_error("malformed JSON", [b"this is not json\n"])
    expect_error("command before HELLO", [encode({"type": "PUBLISH", "topic": CITY, "body": "x"})])
    expect_error("unknown topic", [encode({"type": "PUBLISH", "topic": "alerts.unknown", "body": "x"})],
                 publisher_hello)
    expect_error("wrong-case topic", [encode({"type": "PUBLISH", "topic": "Alerts.Citywide", "body": "x"})],
                 publisher_hello)
    expect_error("body over 1000 characters", [encode({"type": "PUBLISH", "topic": CITY, "body": "x" * 1001})],
                 publisher_hello)
    expect_error("message over 64 KiB", [b'{"type":"PUBLISH","topic":"alerts.citywide","body":"'
                                          + b"x" * 70_000 + b'"}\n'], publisher_hello)
    expect_error("subscriber trying to publish", [encode({"type": "PUBLISH", "topic": CITY, "body": "x"})],
                 subscriber_hello)
    expect_error("unknown command", [encode({"type": "SELFDESTRUCT"})], publisher_hello)

    still_running = broker.running()
    still_works = publish(CITY, "after bad input")["message_id"] is not None
    passed = all(ok for _, ok, _ in checks) and still_running and still_works
    rejected = "; ".join(f"{label} → {'rejected' if ok else 'NOT rejected'} (\"{detail}\")"
                         for label, ok, detail in checks)
    record(7, "Bad input", "Broker-based publish-subscribe; topic-based filtering",
           f"{len(checks)} kinds of invalid message are sent straight to the broker.",
           "Each one is rejected with an ERROR reply, and the broker keeps running and serving other clients.",
           f"{rejected}. Broker {'still running' if still_running else 'STOPPED'} and "
           f"{'still accepting' if still_works else 'NOT accepting'} normal alerts.",
           passed, started)


# F8 - several publishers send at the same moment
def test_concurrent_publishers(broker):
    started = time.time()
    publishers, each = 5, 20
    sub = new_subscriber("ft-concurrent", [CITY])
    errors = []

    def send_all(n):
        try:
            with Publisher(f"Publisher {n}", HOST, TEST_PORT) as publisher:
                for i in range(each):
                    publisher.publish(CITY, f"[WARNING] p{n}-{i:02d}\n\nfault test")
        except OSError as e:
            errors.append(str(e))

    threads = [threading.Thread(target=send_all, args=(n,)) for n in range(publishers)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    total = publishers * each
    done = wait_until(lambda: len(titles(sub)) == total and broker.queued("ft-concurrent") == 0, timeout=15)
    got = titles(sub)
    unique = len(set(got))
    per_publisher_order = all(
        [t for t in got if t.startswith(f"p{n}-")] == [f"p{n}-{i:02d}" for i in range(each)]
        for n in range(publishers))
    passed = not errors and done and unique == total and per_publisher_order
    record(8, "Concurrent publishers", "Multiple publishers & subscribers",
           f"{publishers} publishers each send {each} alerts at the same time.",
           f"All {total} reach the subscriber exactly once in its inbox, each publisher's alerts stay in order, "
           "and nothing is left queued.",
           f"{unique} unique alerts received ({sub.duplicates} duplicate deliveries dropped), "
           f"{'each publisher in order' if per_publisher_order else 'order NOT kept'}; "
           f"queue left: {broker.queued('ft-concurrent')}; publisher errors: {len(errors)}.",
           passed, started)
    sub.disconnect()


# ======= results =======================================

# write_results - save the results as a markdown file for the report
def write_results(total_seconds):
    passed = sum(r["passed"] for r in results)
    lines = [
        "# Fault test results",
        "",
        f"Run on {datetime.now().strftime('%Y-%m-%d %H:%M')} with Python {platform.python_version()} "
        f"on {platform.system()} {platform.release()}. {passed} of {len(results)} tests passed "
        f"in {total_seconds:.0f} s.",
        "",
        "| # | Fault | Requirement | Result | Time |",
        "| --- | --- | --- | --- | --- |",
    ]
    for r in results:
        lines.append(f"| F{r['number']} | {r['name']} | {r['requirement']} | "
                     f"{'PASS' if r['passed'] else 'FAIL'} | {r['seconds']:.1f} s |")
    for r in results:
        lines += ["", f"## F{r['number']} — {r['name']}", "",
                  f"- **Fault injected:** {r['fault']}",
                  f"- **Expected:** {r['expected']}",
                  f"- **Observed:** {r['observed']}",
                  f"- **Result:** {'PASS' if r['passed'] else 'FAIL'}"]
    RESULTS_FILE.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main():
    print("ReliefConnect fault tests (test broker on port 8899, throwaway database)\n")
    broker = TestBroker()
    broker.start()
    began = time.time()
    tests = [test_lost_ack, test_subscriber_offline, test_subscriber_crash, test_broker_crash,
             test_publish_while_down, test_large_backlog, test_bad_input, test_concurrent_publishers]
    try:
        for test in tests:
            try:
                test(broker)
            except Exception as error:  # a test that blows up counts as a failure, then we carry on
                number = tests.index(test) + 1
                record(number, test.__name__, "-", "-", "-", f"test crashed: {error!r}", False, time.time())
                if not broker.running():
                    broker.start()
    finally:
        broker.stop()
    total = time.time() - began
    write_results(total)
    passed = sum(r["passed"] for r in results)
    print(f"\n{passed} of {len(results)} passed in {total:.0f} s. Details saved to {RESULTS_FILE.name}")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        print("\nFault tests stopped.")