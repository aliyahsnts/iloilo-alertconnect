# web_server.py
# - connects the browser dashboard (index.html) to the broker.

# Run broker.py first, then this file from the same folder, then open http://127.0.0.1:8000/

import json
import shlex
import socket
import sqlite3
import threading
import time

from collections import deque
from datetime import datetime
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from protocol import DEFAULT_HOST, DEFAULT_PORT, encode, receive
from subscription_preferences import JARO_TOPICS, LA_PAZ_TOPICS, PROFILES, TOPICS

HTTP_PORT = 8000
BACKEND = Path(__file__).resolve().parent         
FRONTEND = BACKEND.parent / "frontend"            
BROKER_DB = BACKEND.parent / "database" / "broker.db"         
PRIORITIES = ("CRITICAL", "WARNING", "ADVISORY")

# The barangay publishers cover their own areas. Iloilo CDRRMO covers all three topics.
PUBLISHERS = {
    "jaro": ("Jaro BDRRMC", JARO_TOPICS),
    "lapaz": ("La Paz BDRRMC", LA_PAZ_TOPICS),
    "citywide": ("Iloilo CDRRMO", TOPICS),
}

# resident panel on the dashboard -> subscriber profile
RESIDENTS = {"a": "jaro-resident", "b": "la-paz-resident", "c": "city-volunteer"}

# Shared state. The HTTP threads read it, the listener threads write it.
lock = threading.RLock()
# The demo checkboxes can narrow these permissions until the web server restarts.
enabled_topics = {key: set(topics) for key, (_, topics) in PUBLISHERS.items()}
online = {key: False for key in RESIDENTS}
inbox = {key: [] for key in RESIDENTS}  # newest message first
published = []                          # newest publication first
logs = deque(maxlen=70)
# Demo switch: when on, the resident keeps the message but never ACKs it,
# like an ACK lost on the network. The broker should keep resending it.
drop_acks = {key: False for key in RESIDENTS}
stats = {"received": 0, "acks_sent": 0, "duplicates": 0}
# Disconnect / Reconnect: True while the user has taken a resident offline.
# Its socket is really closed, so the broker sees it leave and queues its messages.
paused = {key: False for key in RESIDENTS}
socks = {}  # key -> the resident's live socket, so Disconnect can close it

def log(text):
    """Add a line to the dashboard's Broker Log and print the same line in this terminal."""
    line = datetime.now().strftime("%H:%M:%S  ") + text
    with lock:
        logs.append(line)
    print(line, flush=True)

def read_broker_db(query, args=()):
    """Read-only look at the broker's SQLite file (queues and subscriptions live there)."""
    db = sqlite3.connect(BROKER_DB.as_uri() + "?mode=ro", uri=True)
    try:
        return db.execute(query, args).fetchall()
    finally:
        db.close()

def queued_for(subscriber_id):
    try:
        return read_broker_db("SELECT COUNT(*) FROM pending WHERE subscriber_id = ?",
                              (subscriber_id,))[0][0]
    except sqlite3.Error:
        return 0

def connect(hello):
    """Open a connection to the broker and say HELLO. receive() raises if the broker refuses."""
    sock = socket.create_connection((DEFAULT_HOST, DEFAULT_PORT), timeout=3)
    stream = None
    try:
        stream = sock.makefile("rb")
        sock.sendall(encode(hello))
        receive(stream)  # READY
        return sock, stream
    except (OSError, ValueError):
        if stream is not None:
            stream.close()
        sock.close()
        raise

# ======= publishing =======================================

def publisher_topic_settings():
    with lock:
        return {
            "allowed": {key: topics for key, (_, topics) in PUBLISHERS.items()},
            "enabled": {key: sorted(topics) for key, topics in enabled_topics.items()},
        }


def set_publisher_topic(area, topic, enabled):
    if not isinstance(area, str) or area not in PUBLISHERS:
        raise ValueError("Unknown publisher")
    if topic not in PUBLISHERS[area][1] or not isinstance(enabled, bool):
        raise ValueError("Invalid topic setting")
    with lock:
        selected = enabled_topics[area]
        if enabled:
            selected.add(topic)
        else:
            selected.discard(topic)
        return {"enabled": sorted(selected)}


def publish(area, topic, title, message, priority):
    if not isinstance(area, str) or area not in PUBLISHERS or topic not in PUBLISHERS[area][1]:
        raise ValueError("This publisher cannot post to that topic")
    with lock:
        if topic not in enabled_topics[area]:
            raise ValueError("This topic is disabled for the publisher")
    if priority not in PRIORITIES:
        raise ValueError("Invalid priority")
    title, message = str(title or "").strip(), str(message or "").strip()
    if not title or not message:
        raise ValueError("Title and message are required")

    name = PUBLISHERS[area][0]
    body = f"[{priority}] {title}\n\n{message}"  # the broker rejects bodies over 1000 characters

    sock, stream = connect({"type": "HELLO", "role": "publisher", "name": name})
    with sock, stream:
        sock.sendall(encode({"type": "PUBLISH", "topic": topic, "body": body}))
        reply = receive(stream)

    # The dashboard's "Sent to" count comes from successful broker sends.
    recipients = reply["sent_recipients"]
    with lock:
        published.insert(0, {"message_id": reply["message_id"], "area": area, "topic": topic,
                             "body": body, "recipients": recipients})
    log(f"{name} published {topic} to {recipients} subscriber(s)")
    return {"message_id": reply["message_id"], "recipients": recipients}

# ======= resident listeners (one thread each) =======================================

def resident_hello(key, *, listen=True):
    profile = RESIDENTS[key]
    return {"type": "HELLO", "role": "subscriber", "subscriber_id": "web-" + profile,
            "topics": list(PROFILES[profile][1]), "initialize_topics": True, "listen": listen}


def set_resident_subscription(key, topic, subscribed):
    if not isinstance(key, str) or key not in RESIDENTS:
        raise ValueError("Unknown resident")
    if topic not in TOPICS or not isinstance(subscribed, bool):
        raise ValueError("Invalid subscription setting")

    command = "SUBSCRIBE" if subscribed else "UNSUBSCRIBE"
    hello = resident_hello(key, listen=False)
    sock, stream = connect(hello)
    with sock, stream:
        sock.sendall(encode({"type": command, "topic": topic}))
        if receive(stream).get("type") != command + "_OK":
            raise OSError("Broker did not confirm the subscription change")

    log(f"{hello['subscriber_id']} {'subscribed to' if subscribed else 'unsubscribed from'} {topic}")
    return {"resident": key, "topic": topic, "subscribed": subscribed}


def listen(key):
    hello = resident_hello(key)
    subscriber_id = hello["subscriber_id"]
    while True:
        with lock:
            stay_offline = paused[key]
        if stay_offline:
            time.sleep(0.5)  # wait for the Reconnect button
            continue
        try:
            backlog = queued_for(subscriber_id)  # messages stored while it was away
            sock, stream = connect(hello)
            with sock, stream:
                sock.settimeout(None)  # wait for messages as long as needed
                with lock:
                    if paused[key]:  # Disconnect was pressed while we were connecting
                        raise ConnectionError("disconnect requested")
                    socks[key] = sock
                    online[key] = True
                log(f"{subscriber_id} connected"
                    + (f": catching up on {backlog} queued message(s)" if backlog else ""))

                while True:
                    msg = receive(stream)
                    if msg["type"] == "ACK_OK":
                        # broker deleted its stored copy, so this is the end of the handshake
                        log(f"Broker confirmed ACK: {msg.get('message_id', '?')[:8]} "
                            f"removed from {subscriber_id}'s queue")
                        continue
                    if msg["type"] != "MESSAGE":
                        continue
                    short_id = msg["message_id"][:8]
                    with lock:
                        stats["received"] += 1
                        # The broker may resend a message (at-least-once), so skip ones we already have.
                        existing = next((m for m in inbox[key]
                                         if m["message_id"] == msg["message_id"]), None)
                        if existing is None:
                            msg["attempts"] = 1
                            inbox[key].insert(0, msg)
                            log(f"Delivered {msg['topic']} ({short_id}) to {subscriber_id}")
                        else:
                            existing["attempts"] += 1
                            stats["duplicates"] += 1
                            log(f"Redelivery #{existing['attempts']} of {short_id} to "
                                f"{subscriber_id}: duplicate dropped")
                        withhold_ack = drop_acks[key]
                    if withhold_ack:
                        log(f"{subscriber_id} withheld ACK for {short_id}; broker will resend it")
                        continue
                    # ACK even duplicates, so the broker stops resending them.
                    sock.sendall(encode({"type": "ACK", "message_id": msg["message_id"]}))
                    with lock:
                        stats["acks_sent"] += 1
                    log(f"{subscriber_id} sent ACK for {short_id}")

        except (OSError, ValueError) as error:  # broker down, connection lost, or bad frame
            with lock:
                socks.pop(key, None)
                was_online, online[key] = online[key], False
                by_user = paused[key]
            if was_online:
                log(f"{subscriber_id} disconnected (Disconnect pressed): "
                    "new alerts will wait in its broker queue" if by_user
                    else f"{subscriber_id} disconnected: {error}")
            if not by_user:
                time.sleep(2)  # then try to reconnect automatically

def set_drop_acks(key, enabled):
    if key not in RESIDENTS or not isinstance(enabled, bool):
        raise ValueError("Unknown resident or invalid setting")
    with lock:
        drop_acks[key] = enabled
    log(f"web-{RESIDENTS[key]}: Drop ACKs {'ON' if enabled else 'OFF'}")
    return {"resident": key, "drop_acks": enabled}

def set_connection(key, connected):
    if key not in RESIDENTS or not isinstance(connected, bool):
        raise ValueError("Unknown resident or invalid setting")
    with lock:
        paused[key] = not connected
        sock = socks.get(key)
    if not connected and sock is not None:
        try:
            sock.shutdown(socket.SHUT_RDWR)  # wakes the listener thread, which then closes it
        except OSError:
            pass
    return {"resident": key, "connected": connected}

# ======= monitor data =======================================

def snapshot():
    # Queue sizes and subscriptions live in the broker's database, so read them from there.
    queued = {}
    routing = {topic: [] for topic in TOPICS}
    queue_items = {key: [] for key in RESIDENTS}  # what is waiting in each resident's broker queue
    key_for = {"web-" + profile: key for key, profile in RESIDENTS.items()}
    try:
        for subscriber_id, message_id, topic, body, created_at in read_broker_db(
            "SELECT subscriber_id, message_id, topic, body, created_at FROM pending "
            "WHERE subscriber_id LIKE 'web-%' ORDER BY sequence"
        ):
            key = key_for.get(subscriber_id)
            if key and len(queue_items[key]) < 20:
                queue_items[key].append({"message_id": message_id, "topic": topic,
                                         "body": body, "created_at": created_at})
        queued = dict(read_broker_db(
            "SELECT subscriber_id, COUNT(*) FROM pending GROUP BY subscriber_id"))
        for topic, subscriber_id in read_broker_db("SELECT topic, subscriber_id FROM subscriptions"):
            if topic in routing:
                routing[topic].append(subscriber_id)
    except sqlite3.Error:
        pass  # broker hasn't created broker.db yet

    with lock:
        connected = sum(online.values())
        received, acks = stats["received"], stats["acks_sent"]
        return {
            "drop_acks": dict(drop_acks),
            "paused": dict(paused),
            "queue_items": queue_items,
            "duplicates_dropped": stats["duplicates"],
            "ack_rate": f"{100 * acks / received:.0f}% ({acks}/{received})" if received else None,
            "running": connected > 0,
            "online_clients": connected,
            "disconnected_clients": len(online) - connected,
            "queued_messages": sum(queued.values()),
            "published_messages": len(published),
            "delivered_messages": sum(len(messages) for messages in inbox.values()),
            "subscribers": dict(online),
            "queued_by_subscriber": {key: queued.get("web-" + p, 0) for key, p in RESIDENTS.items()},
            "received_by_subscriber": {key: len(messages) for key, messages in inbox.items()},
            "inbox": {key: messages[:40] for key, messages in inbox.items()},  # newest 40 shown
            "publications": published[:40],
            "routing": routing,
            "subscription_defaults": {key: PROFILES[profile][1] for key, profile in RESIDENTS.items()},
            "logs": list(logs),
        }

# ======= HTTP =======================================

class Handler(SimpleHTTPRequestHandler):
    # Serves index.html, the CSS and the JS from this folder, plus the API routes.

    def __init__(self, *args, **kwargs):
      super().__init__(*args, directory=FRONTEND, **kwargs)

    def end_headers(self):
        # Stop the browser from reusing an old index.html / JS file after you edit them.
        self.send_header("Cache-Control", "no-store")
        super().end_headers()

    def send_json(self, data, status=200):
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/api/monitor":
            return self.send_json(snapshot())
        if self.path == "/api/publisher-topics":
            return self.send_json(publisher_topic_settings())
        return super().do_GET()

    def do_POST(self):
        if self.path not in ("/api/publish", "/api/drop-acks", "/api/connection",
                             "/api/publisher-topics", "/api/resident-subscriptions"):
            return self.send_json({"error": "Unknown endpoint"}, 404)
        try:
            data = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
            if self.path == "/api/drop-acks":
                return self.send_json(set_drop_acks(data.get("resident"), data.get("enabled")))
            if self.path == "/api/connection":
                return self.send_json(set_connection(data.get("resident"), data.get("connected")))
            if self.path == "/api/publisher-topics":
                return self.send_json(set_publisher_topic(data.get("area"), data.get("topic"),
                                                          data.get("enabled")))
            if self.path == "/api/resident-subscriptions":
                return self.send_json(set_resident_subscription(data.get("resident"), data.get("topic"),
                                                                data.get("subscribed")))
            self.send_json(publish(data.get("area"), data.get("topic"), data.get("title"),
                                   data.get("message"), data.get("priority", "WARNING")))
        except (ValueError, AttributeError) as error:  # bad input, or the broker replied ERROR
            self.send_json({"error": str(error)}, 400)
        except OSError as error:
            self.send_json({"error": f"Broker unavailable: {error}"}, 503)

    def log_message(self, *args):
        pass  # don't print a line for every 3-second monitor poll

# ======= terminal commands =======================================
# Everything the dashboard buttons do can also be typed here. Both use the same functions, so a command typed in the terminal shows up on the dashboard and vice versa.

# Short names accepted in commands, alongside the full names
RESIDENT_NAMES = {"a": "a", "jaro": "a", "b": "b", "lapaz": "b", "la-paz": "b",
                  "c": "c", "volunteer": "c", "city": "c"}
PUBLISHER_NAMES = {"jaro": "jaro", "lapaz": "lapaz", "la-paz": "lapaz",
                   "citywide": "citywide", "cdrrmo": "citywide", "city": "citywide"}
TOPIC_NAMES = {"jaro": "alerts.jaro.tabuc_suba", "tabuc_suba": "alerts.jaro.tabuc_suba",
               "lapaz": "alerts.lapaz.nabitasan", "nabitasan": "alerts.lapaz.nabitasan",
               "citywide": "alerts.citywide", "city": "alerts.citywide"}

HELP = """Commands (residents: a/jaro, b/lapaz, c/volunteer; topics: jaro, lapaz, citywide or the full name)
  publish <publisher> <topic> "<title>" "<message>" [CRITICAL|WARNING|ADVISORY]
        publisher: jaro, lapaz or citywide (Iloilo CDRRMO)
        e.g. publish citywide jaro "Flood warning" "Water levels are rising" CRITICAL
  subscribe <resident> <topic>      unsubscribe <resident> <topic>
  disconnect <resident>             reconnect <resident>
  dropacks <resident> on|off
  status                            show each resident's connection, queue and topics
  queue <resident>                  list the messages waiting in that resident's broker queue
  help                              show this list
  quit                              stop the web server (Ctrl+C also works)"""


def pick(names, value, kind):
    value = value.lower()
    if value in names:
        return names[value]
    if value in names.values():
        return value
    raise ValueError(f"Unknown {kind}: {value}")


def pick_topic(value):
    return value if value in TOPICS else pick(TOPIC_NAMES, value, "topic")


def on_off(value):
    if value.lower() not in ("on", "off"):
        raise ValueError("Use on or off")
    return value.lower() == "on"


def show_status():
    data = snapshot()
    for key, profile in RESIDENTS.items():
        subscriber_id = "web-" + profile
        state = "online" if data["subscribers"][key] else (
            "disconnected" if data["paused"][key] else "offline")
        topics = [t for t, subs in data["routing"].items() if subscriber_id in subs]
        print(f"  {key.upper()}  {subscriber_id:<22} {state:<12} "
              f"queued: {data['queued_by_subscriber'][key]:<3} received: "
              f"{data['received_by_subscriber'][key]:<3} drop ACKs: "
              f"{'on' if data['drop_acks'][key] else 'off'}")
        print(f"     topics: {', '.join(topics) or 'none'}")


def show_queue(key):
    items = snapshot()["queue_items"][key]
    if not items:
        print("  Queue is empty.")
    for item in items:
        title = item["body"].split("\n", 1)[0]
        print(f"  {item['message_id'][:8]}  {item['topic']:<24} {title}")


def run_command(line):
    words = shlex.split(line)
    if not words:
        return
    command, args = words[0].lower(), words[1:]

    def need(count, usage):
        if len(args) < count:
            raise ValueError(f"Usage: {usage}")

    if command == "help":
        print(HELP)
    elif command == "publish":
        need(4, 'publish <publisher> <topic> "<title>" "<message>" [priority]')
        priority = args[4].upper() if len(args) > 4 else "WARNING"
        result = publish(pick(PUBLISHER_NAMES, args[0], "publisher"), pick_topic(args[1]),
                         args[2], args[3], priority)
        print(f"  Published {result['message_id'][:8]} to {result['recipients']} subscriber(s).")
    elif command in ("subscribe", "unsubscribe"):
        need(2, f"{command} <resident> <topic>")
        set_resident_subscription(pick(RESIDENT_NAMES, args[0], "resident"),
                                  pick_topic(args[1]), command == "subscribe")
    elif command in ("disconnect", "reconnect"):
        need(1, f"{command} <resident>")
        set_connection(pick(RESIDENT_NAMES, args[0], "resident"), command == "reconnect")
    elif command == "dropacks":
        need(2, "dropacks <resident> on|off")
        set_drop_acks(pick(RESIDENT_NAMES, args[0], "resident"), on_off(args[1]))
    elif command == "status":
        show_status()
    elif command == "queue":
        need(1, "queue <resident>")
        show_queue(pick(RESIDENT_NAMES, args[0], "resident"))
    elif command in ("quit", "exit"):
        raise KeyboardInterrupt
    else:
        raise ValueError(f"Unknown command: {command}. Type help for the list.")


def console():
    """Read commands typed in this terminal while the dashboard keeps running."""
    while True:
        line = input()  # no prompt text, so log lines printing meanwhile stay readable
        try:
            run_command(line)
        except (ValueError, AttributeError) as error:  # bad input, or the broker replied ERROR
            print(f"  Error: {error}")
        except OSError as error:
            print(f"  Broker unavailable: {error}")


if __name__ == "__main__":
    for key in RESIDENTS:
        threading.Thread(target=listen, args=(key,), daemon=True).start()
    server = ThreadingHTTPServer(("127.0.0.1", HTTP_PORT), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    print(f"ReliefConnect dashboard: http://127.0.0.1:{HTTP_PORT}/  (start broker.py first)")
    print("Type a command and press Enter (help for the list). Ctrl+C or quit to stop.")
    log("Web server started")
    try:
        console()
    except (KeyboardInterrupt, EOFError):
        server.shutdown()
        print("\nWeb server stopped.")