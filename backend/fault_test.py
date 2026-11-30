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
        self.folder = Path(tempfile.mkdtemp(prefix="alertconnect_fault_test_"))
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
    return s
