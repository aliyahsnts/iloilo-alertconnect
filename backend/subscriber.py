"""Subscriber client: connects a resident to the broker, receives alerts and acknowledges them.

Run it from the command line as one of the resident profiles:
    python backend/subscriber.py jaro-resident
The web dashboard's three residents are Subscriber objects from this file too.
"""

import argparse
import socket
import threading
import time
from datetime import datetime

from protocol import DEFAULT_HOST, DEFAULT_PORT, connect, encode, receive, required_text
from subscription_preferences import PROFILES, TOPICS, build_topic_filters

RECONNECT_SECONDS = 2  # wait before reconnecting after the broker goes away


def print_log(text):
    print(datetime.now().strftime("%H:%M:%S  ") + text, flush=True)


class Subscriber:
    """One resident's connection to the broker, with its own inbox.

    - Connects with a stable subscriber ID, so the broker keeps its subscriptions and
      queued messages while it is offline (durable queue) and sends them on reconnect.
    - ACKs every message it receives. The broker deletes its stored copy only after the ACK.
    - At-least-once delivery means the same message can arrive again, so the inbox ignores
      message IDs it already has. Duplicates are still ACKed, so the broker stops resending.
    - Reconnects on its own if the broker restarts, unless disconnect() was called.
    """

    def __init__(self, subscriber_id, default_topics, *, host=DEFAULT_HOST, port=DEFAULT_PORT,
                 log=print_log, on_message=None):
        self.subscriber_id = subscriber_id
        self.default_topics = list(default_topics)  # the broker applies these on the first connection only
        self.host, self.port = host, port
        self.log = log                # called with each log line
        self.on_message = on_message  # called with each new (non-duplicate) message
        self.lock = threading.RLock()
        self.inbox = []               # newest first
        self._seen = {}               # message_id -> inbox entry, for spotting duplicates
        self.online = False
        self.paused = False           # True after disconnect(): stay offline until reconnect()
        self.drop_acks = False        # demo switch: keep messages but never ACK them (a "lost" ACK)
        self.received = self.acks_sent = self.duplicates = 0
        self._sock = None

    def hello(self, *, listen=True):
        # listen=False opens a short side connection (for SUBSCRIBE/UNSUBSCRIBE) that the broker
        # does not treat as this resident going online.
        return {"type": "HELLO", "role": "subscriber", "subscriber_id": self.subscriber_id,
                "topics": self.default_topics, "initialize_topics": True, "listen": listen}

    # ======= connection =======================================

    def start(self):
        """Run in a background thread (used by the web dashboard)."""
        threading.Thread(target=self.run, daemon=True).start()

    def run(self):
        """Stay connected to the broker until the program ends, reconnecting when needed."""
        while True:
            with self.lock:
                stay_offline = self.paused
            if stay_offline:
                time.sleep(0.5)  # wait for reconnect()
                continue
            try:
                self._listen()
            except (OSError, ValueError) as error:  # broker down, connection lost, or bad frame
                with self.lock:
                    self._sock = None
                    was_online, self.online = self.online, False
                    by_user = self.paused
                if was_online:
                    self.log(f"{self.subscriber_id} disconnected (Disconnect pressed): "
                             "new alerts will wait in its broker queue" if by_user
                             else f"{self.subscriber_id} disconnected: {error}")
                if not by_user:
                    time.sleep(RECONNECT_SECONDS)

    def _listen(self):
        sock, stream, ready = connect(self.hello(), self.host, self.port, timeout=5)
        with sock, stream:
            sock.settimeout(None)  # alerts can arrive at any time
            with self.lock:
                if self.paused:  # disconnect() was called while we were connecting
                    raise ConnectionError("disconnect requested")
                self._sock = sock
                self.online = True
            backlog = ready.get("queued", 0)  # messages the broker stored while we were away
            self.log(f"{self.subscriber_id} connected"
                     + (f": catching up on {backlog} queued message(s)" if backlog else ""))
            while True:
                self._handle(sock, receive(stream))

    def _handle(self, sock, msg):
        if msg.get("type") == "ACK_OK":
            # the broker deleted its stored copy, so this is the end of the handshake
            self.log(f"Broker confirmed ACK: {msg.get('message_id', '?')[:8]} "
                     f"removed from {self.subscriber_id}'s queue")
            return
        if msg.get("type") != "MESSAGE":
            return
        message_id = required_text(msg, "message_id")
        short_id = message_id[:8]
        with self.lock:
            self.received += 1
            existing = self._seen.get(message_id)
            if existing is None:
                msg["attempts"] = 1
                self.inbox.insert(0, msg)
                self._seen[message_id] = msg
                self.log(f"Delivered {msg['topic']} ({short_id}) to {self.subscriber_id}")
            else:
                existing["attempts"] += 1
                self.duplicates += 1
                self.log(f"Redelivery #{existing['attempts']} of {short_id} to "
                         f"{self.subscriber_id}: duplicate dropped")
            withhold_ack = self.drop_acks
        if existing is None and self.on_message:
            self.on_message(msg)
        if withhold_ack:
            self.log(f"{self.subscriber_id} withheld ACK for {short_id}; broker will resend it")
            return
        # ACK even duplicates, so the broker stops resending them.
        sock.sendall(encode({"type": "ACK", "message_id": message_id}))
        with self.lock:
            self.acks_sent += 1
        self.log(f"{self.subscriber_id} sent ACK for {short_id}")

    def disconnect(self):
        """Really close the connection. The broker queues new alerts until reconnect()."""
        with self.lock:
            self.paused = True
            sock = self._sock
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)  # wakes run(), which then closes it
            except OSError:
                pass

    def reconnect(self):
        with self.lock:
            self.paused = False

    # ======= settings =======================================

    def set_drop_acks(self, enabled):
        with self.lock:
            self.drop_acks = enabled
        self.log(f"{self.subscriber_id}: Drop ACKs {'ON' if enabled else 'OFF'}")

    def subscribe(self, topic):
        self._change_subscription(topic, True)

    def unsubscribe(self, topic):
        self._change_subscription(topic, False)

    def _change_subscription(self, topic, subscribed):
        # Saved by the broker, so the choice survives reconnects and broker restarts.
        if topic not in TOPICS:
            raise ValueError(f"Unknown topic: {topic}")
        command = "SUBSCRIBE" if subscribed else "UNSUBSCRIBE"
        sock, stream, _ = connect(self.hello(listen=False), self.host, self.port, timeout=5)
        with sock, stream:
            sock.sendall(encode({"type": command, "topic": topic}))
            if receive(stream).get("type") != command + "_OK":
                raise OSError("Broker did not confirm the subscription change")
        self.log(f"{self.subscriber_id} {'subscribed to' if subscribed else 'unsubscribed from'} {topic}")

    def state(self, inbox_limit=40):
        """A copy of this resident's current status, for the dashboard."""
        with self.lock:
            return {"online": self.online, "paused": self.paused, "drop_acks": self.drop_acks,
                    "received": self.received, "acks_sent": self.acks_sent,
                    "duplicates": self.duplicates, "inbox_count": len(self.inbox),
                    "inbox": [dict(m) for m in self.inbox[:inbox_limit]]}


def main():
    parser = argparse.ArgumentParser(description="Receive alerts as a resident in the terminal.")
    parser.add_argument("profile", choices=PROFILES, help="Resident profile (sets the default topics)")
    parser.add_argument("--id", help="Subscriber ID (default: the profile name)")
    parser.add_argument("--topic", choices=TOPICS, action="append", default=[],
                        help="Also subscribe to this topic. Repeat to add more.")
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    args = parser.parse_args()

    def show(message):
        print(f"\n  [{message['topic']}] from {message['publisher']}\n  "
              + message["body"].replace("\n", "\n  ") + "\n", flush=True)

    resident = Subscriber(args.id or args.profile, build_topic_filters(args.profile),
                          host=args.host, port=args.port, on_message=show)
    for topic in args.topic:
        resident.subscribe(topic)
    print(f"Listening as {resident.subscriber_id}. Press Ctrl+C to stop.")
    resident.run()


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError) as error:
        raise SystemExit(f"Subscriber error: {error}")
    except KeyboardInterrupt:
        print("\nSubscriber stopped.")