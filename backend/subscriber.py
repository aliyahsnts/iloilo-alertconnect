# subscriber.py
# this is the subscriber client, which connects a resident to the broker, receives alerts and ACKs them.
# run it from the terminal as one of the resident profiles:
#     python backend/subscriber.py jaro-resident
# the web dashboard's three residents are Subscriber objects from this file too.

import argparse
import socket
import threading
import time
from datetime import datetime

from protocol import DEFAULT_HOST, DEFAULT_PORT, connect, encode, receive, required_text
from subscription_preferences import PROFILES, TOPICS, build_topic_filters, resolve_topic

RECONNECT_SECONDS = 2  # how long to wait before reconnecting after the broker goes away

# print_log - print a log line with the time in front
def print_log(text):
    print(datetime.now().strftime("%H:%M:%S  ") + text, flush=True)

# one resident's connection to the broker, with its own inbox.
# - it connects with a stable subscriber ID, so the broker keeps its subscriptions and queued messages while it's offline (durable queue) and sends them when it comes back.
# - it ACKs every message it gets. the broker only deletes its stored copy after the ACK.
# - at-least-once delivery means the same message can arrive again, so the inbox ignores message IDs it already has. duplicates still get ACKed so the broker stops resending.
# - it reconnects by itself if the broker restarts, unless disconnect() was called.

class Subscriber:

    def __init__(self, subscriber_id, default_topics, *, host=DEFAULT_HOST, port=DEFAULT_PORT,
                 log=print_log, on_message=None):
        self.subscriber_id = subscriber_id
        self.default_topics = list(default_topics)  # the broker only applies these on the first connection
        self.host, self.port = host, port
        self.log = log                # called with each log line
        self.on_message = on_message  # called with each new (not duplicate) message
        self.lock = threading.RLock()
        self.inbox = []               # newest first
        self._seen = {}               # message_id -> inbox entry, for spotting duplicates
        self.online = False
        self.paused = False           # True after disconnect(): stay offline until reconnect()
        self.drop_acks = False        # demo switch: keep messages but never ACK them (a "lost" ACK)
        self.received = self.acks_sent = self.duplicates = 0
        self.topics = []              # current subscriptions, as last reported by the broker
        self._sock = None

    # hello - the HELLO message for this subscriber.
    # listen=False is for a short side connection (subscribe/unsubscribe) that the broker
    # doesn't count as this resident coming online.
    def hello(self, *, listen=True):
        return {"type": "HELLO", "role": "subscriber", "subscriber_id": self.subscriber_id,
                "topics": self.default_topics, "initialize_topics": True, "listen": listen}

    # ======= connection =======================================

    # start - run in a background thread (the web dashboard and the terminal both do this)
    def start(self):
        threading.Thread(target=self.run, daemon=True).start()

    # run - stay connected to the broker until the program ends, reconnecting when needed
    def run(self):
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
                    self.log(f"{self.subscriber_id} disconnected (disconnect requested): "
                             "new alerts will wait in its broker queue" if by_user
                             else f"{self.subscriber_id} disconnected: {error}")
                if not by_user:
                    time.sleep(RECONNECT_SECONDS)

    # _listen - connect once and handle messages until the connection ends
    def _listen(self):
        sock, stream, ready = connect(self.hello(), self.host, self.port, timeout=5)
        with sock, stream:
            sock.settimeout(None)  # alerts can arrive at any time
            with self.lock:
                if self.paused:  # disconnect() was called while we were connecting
                    raise ConnectionError("disconnect requested")
                self._sock = sock
                self.online = True
                self.topics = ready.get("topics", self.topics)
            backlog = ready.get("queued", 0)  # messages the broker kept while we were away
            self.log(f"{self.subscriber_id} connected"
                     + (f": catching up on {backlog} queued message(s)" if backlog else ""))
            while True:
                self._handle(sock, receive(stream))

    # _handle - deal with one message from the broker: store it (once), then ACK it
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
        # ACK even duplicates, so the broker stops resending them
        sock.sendall(encode({"type": "ACK", "message_id": message_id}))
        with self.lock:
            self.acks_sent += 1
        self.log(f"{self.subscriber_id} sent ACK for {short_id}")

    # disconnect - really close the connection. the broker queues new alerts until reconnect()
    def disconnect(self):
        with self.lock:
            self.paused = True
            sock = self._sock
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)  # wakes up run(), which then closes it
            except OSError:
                pass

    # reconnect - let run() connect again
    def reconnect(self):
        with self.lock:
            self.paused = False

    # ======= settings =======================================

    # set_drop_acks - turn the "lost ACK" demo switch on or off
    def set_drop_acks(self, enabled):
        with self.lock:
            self.drop_acks = enabled
        self.log(f"{self.subscriber_id}: Drop ACKs {'ON' if enabled else 'OFF'}")

    def subscribe(self, topic):
        self._change_subscription(topic, True)

    def unsubscribe(self, topic):
        self._change_subscription(topic, False)

    # _change_subscription - the broker saves it, so the choice survives reconnects and restarts
    def _change_subscription(self, topic, subscribed):
        if topic not in TOPICS:
            raise ValueError(f"Unknown topic: {topic}")
        command = "SUBSCRIBE" if subscribed else "UNSUBSCRIBE"
        sock, stream, _ = connect(self.hello(listen=False), self.host, self.port, timeout=5)
        with sock, stream:
            sock.sendall(encode({"type": command, "topic": topic}))
            reply = receive(stream)
            if reply.get("type") != command + "_OK":
                raise OSError("Broker did not confirm the subscription change")
        with self.lock:
            self.topics = reply.get("topics", self.topics)
        self.log(f"{self.subscriber_id} {'subscribed to' if subscribed else 'unsubscribed from'} {topic}")

    # state - a copy of this resident's current status, for the dashboard and the status command
    def state(self, inbox_limit=40):
        with self.lock:
            return {"online": self.online, "paused": self.paused, "drop_acks": self.drop_acks,
                    "topics": list(self.topics),
                    "received": self.received, "acks_sent": self.acks_sent,
                    "duplicates": self.duplicates, "inbox_count": len(self.inbox),
                    "inbox": [dict(m) for m in self.inbox[:inbox_limit]]}

# ======= terminal =======================================

HELP = """Commands (topics: jaro, lapaz, citywide or the full name)
  subscribe <topic>        unsubscribe <topic>
  disconnect               reconnect
  dropacks on|off
  status                   connection, Drop ACKs, topics and counts
  inbox                    the 5 newest alerts received
  help                     show this list
  quit                     stop the subscriber (Ctrl+C also works)"""

# show_message - print a new alert in the terminal
def show_message(message):
    print(f"\n  [{message['topic']}] from {message['publisher']}\n  "
          + message["body"].replace("\n", "\n  ") + "\n", flush=True)

# run_command - carry out one command typed in the terminal
def run_command(resident, line):
    words = line.split()
    if not words:
        return
    command, args = words[0].lower(), words[1:]
    if command in ("subscribe", "unsubscribe", "dropacks") and not args:
        raise ValueError(f"Usage: {command} <{'on|off' if command == 'dropacks' else 'topic'}>")

    if command == "help":
        print(HELP)
    elif command == "subscribe":
        resident.subscribe(resolve_topic(args[0]))
    elif command == "unsubscribe":
        resident.unsubscribe(resolve_topic(args[0]))
    elif command == "disconnect":
        resident.disconnect()
    elif command == "reconnect":
        resident.reconnect()
    elif command == "dropacks":
        if args[0].lower() not in ("on", "off"):
            raise ValueError("Use dropacks on or dropacks off")
        resident.set_drop_acks(args[0].lower() == "on")
    elif command == "status":
        s = resident.state()
        connection = "online" if s["online"] else ("disconnected" if s["paused"] else "offline, retrying")
        print(f"  {resident.subscriber_id}: {connection} | drop ACKs: {'on' if s['drop_acks'] else 'off'} "
              f"| received: {s['inbox_count']} | duplicates dropped: {s['duplicates']}")
        print(f"  topics: {', '.join(s['topics']) or 'none'}")
    elif command == "inbox":
        messages = resident.state(inbox_limit=5)["inbox"]
        if not messages:
            print("  No alerts yet.")
        for m in messages:
            print(f"  {m['message_id'][:8]}  {m['topic']:<24} {m['body'].splitlines()[0]}")
    elif command in ("quit", "exit"):
        raise KeyboardInterrupt
    else:
        raise ValueError(f"Unknown command: {command}. Type help for the list.")

def main():
    parser = argparse.ArgumentParser(description="Receive alerts as a resident in the terminal.")
    parser.add_argument("profile", choices=PROFILES, help="Resident profile (sets the default topics)")
    parser.add_argument("--id", help="Subscriber ID (default: the profile name)")
    parser.add_argument("--topic", choices=TOPICS, action="append", default=[],
                        help="Also subscribe to this topic. Repeat to add more.")
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    args = parser.parse_args()

    resident = Subscriber(args.id or args.profile, build_topic_filters(args.profile),
                          host=args.host, port=args.port, on_message=show_message)
    for topic in args.topic:
        resident.subscribe(topic)
    # listen in the background and wait for typed commands here. waiting on the keyboard
    # (not the network) is also what lets Ctrl+C stop it straight away on Windows.
    resident.start()
    print(f"Listening as {resident.subscriber_id}. Type a command and press Enter "
          "(help for the list). Ctrl+C or quit to stop.")
    while True:
        try:
            line = input()
        except EOFError:
            # no keyboard attached (started in the background or from a script),
            # so just keep receiving alerts. Ctrl+C still stops it.
            while True:
                time.sleep(1)
        try:
            run_command(resident, line)
        except ValueError as error:
            print(f"  Error: {error}")
        except OSError as error:
            print(f"  Broker unavailable: {error}")

if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError) as error:
        raise SystemExit(f"Subscriber error: {error}")
    except KeyboardInterrupt:
        print("\nSubscriber stopped.")