# web_server.py
# - connects the browser dashboard (index.html) to the broker.

# Run broker.py first, then this file from the same folder, then open http://127.0.0.1:8000/

import json
import socket
import sqlite3
import threading
import time

from collections import deque
from datetime import datetime
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from protocol import DEFAULT_HOST, DEFAULT_PORT, encode, receive
from subscription_preferences import CITYWIDE_TOPICS, JARO_TOPICS, LA_PAZ_TOPICS, PROFILES, TOPICS

HTTP_PORT = 8000
BACKEND = Path(__file__).resolve().parent         
FRONTEND = BACKEND.parent / "frontend"            
BROKER_DB = BACKEND.parent / "database" / "broker.db"         
PRIORITIES = ("CRITICAL", "WARNING", "ADVISORY")

# Publisher key -> (name shown to residents, default demo topics).
PUBLISHERS = {
    "jaro": ("Brgy. Tabuc Suba BDRRMC", JARO_TOPICS),
    "lapaz": ("Brgy. Nabitasan BDRRMC", LA_PAZ_TOPICS),
    "citywide": ("Iloilo City CDRRMO", CITYWIDE_TOPICS),
}

# resident panel on the dashboard -> subscriber profile
RESIDENTS = {"a": "jaro-resident", "b": "la-paz-resident", "c": "city-volunteer"}

# Shared state. The HTTP threads read it, the listener threads write it.
lock = threading.RLock()
# Demo changes last until the web server restarts. Residents keep their own subscriptions.
enabled_topics = {key: set(defaults) for key, (_, defaults) in PUBLISHERS.items()}
online = {key: False for key in RESIDENTS}
inbox = {key: [] for key in RESIDENTS}  # newest message first
published = []                          # newest publication first
logs = deque(maxlen=70)
# Demo switch: when on, the resident keeps the message but never ACKs it,
# like an ACK lost on the network. The broker should keep resending it.
drop_acks = {key: False for key in RESIDENTS}
stats = {"received": 0, "acks_sent": 0, "duplicates": 0}

def log(text):
    with lock:
        logs.append(datetime.now().strftime("%H:%M:%S  ") + text)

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
    """Return the catalog, publisher presets, and current enabled selections."""
    with lock:
        return {
            "topics": TOPICS,
            "defaults": {key: defaults for key, (_, defaults) in PUBLISHERS.items()},
            "enabled": {
                key: [topic for topic in TOPICS if topic in selected]
                for key, selected in enabled_topics.items()
            },
        }


def set_publisher_topic(area, topic, enabled):
    """Update one publisher's demo selection without changing its presets."""
    if not isinstance(area, str) or area not in PUBLISHERS:
        raise ValueError("Unknown publisher")
    if topic not in TOPICS or not isinstance(enabled, bool):
        raise ValueError("Invalid topic setting")
    with lock:
        selected = enabled_topics[area]
        if enabled:
            selected.add(topic)
        else:
            selected.discard(topic)
        return {"enabled": [topic for topic in TOPICS if topic in selected]}


def publish(area, topic, title, message, priority):
    # Check the current server setting even if the browser has an older dropdown.
    with lock:
        if not isinstance(area, str) or area not in enabled_topics or topic not in TOPICS:
            raise ValueError("Unknown publisher or topic")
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
        try:
            sock, stream = connect(hello)
            with sock, stream:
                sock.settimeout(None)  # wait for messages as long as needed
                with lock:
                    online[key] = True
                log(f"{subscriber_id} connected")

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
                if online[key]:
                    log(f"{subscriber_id} disconnected: {error}")
                online[key] = False
            time.sleep(2)  # then try to reconnect

def set_drop_acks(key, enabled):
    if key not in RESIDENTS or not isinstance(enabled, bool):
        raise ValueError("Unknown resident or invalid setting")
    with lock:
        drop_acks[key] = enabled
    log(f"web-{RESIDENTS[key]}: Drop ACKs {'ON' if enabled else 'OFF'}")
    return {"resident": key, "drop_acks": enabled}

# ======= monitor data =======================================

def snapshot():
    # Queue sizes and subscriptions live in the broker's database, so read them from there.
    queued = {}
    routing = {topic: [] for topic in TOPICS}
    try:
        db = sqlite3.connect(BROKER_DB.as_uri() + "?mode=ro", uri=True)
        queued = dict(db.execute("SELECT subscriber_id, COUNT(*) FROM pending GROUP BY subscriber_id"))
        for topic, subscriber_id in db.execute("SELECT topic, subscriber_id FROM subscriptions"):
            if topic in routing:
                routing[topic].append(subscriber_id)
        db.close()
    except sqlite3.Error:
        pass  # broker hasn't created broker.db yet

    with lock:
        connected = sum(online.values())
        received, acks = stats["received"], stats["acks_sent"]
        return {
            "drop_acks": dict(drop_acks),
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
            "inbox": {key: messages[:40] for key, messages in inbox.items()},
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
        if self.path not in ("/api/publish", "/api/drop-acks", "/api/publisher-topics",
                             "/api/resident-subscriptions"):
            return self.send_json({"error": "Unknown endpoint"}, 404)
        try:
            data = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
            if self.path == "/api/drop-acks":
                return self.send_json(set_drop_acks(data.get("resident"), data.get("enabled")))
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

if __name__ == "__main__":
    for key in RESIDENTS:
        threading.Thread(target=listen, args=(key,), daemon=True).start()
    server = ThreadingHTTPServer(("127.0.0.1", HTTP_PORT), Handler)
    log("Web server started")
    print(f"ReliefConnect dashboard: http://127.0.0.1:{HTTP_PORT}/  (start broker.py first, Ctrl+C to stop)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nWeb server stopped.")
