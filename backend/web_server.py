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

# publisher key -> (name shown to residents, topics it is allowed to publish to)
PUBLISHERS = {
    "jaro": ("Jaro BDRRMC", JARO_TOPICS),
    "lapaz": ("La Paz BDRRMC", LA_PAZ_TOPICS),
    "citywide": ("Iloilo CDRRMO", TOPICS), #changed to topics since it already contains all five supported topics, so there's no need to list three separate tuples from before
}

# resident panel on the dashboard -> subscriber profile
RESIDENTS = {"a": "jaro-resident", "b": "la-paz-resident", "c": "city-volunteer"}

# Shared state. The HTTP threads read it, the listener threads write it.
lock = threading.RLock()
online = {key: False for key in RESIDENTS}
inbox = {key: [] for key in RESIDENTS}  # newest message first
published = []                          # newest publication first
logs = deque(maxlen=70)

def log(text):
    with lock:
        logs.append(datetime.now().strftime("%H:%M:%S  ") + text)

def connect(hello):
    """Open a connection to the broker and say HELLO. receive() raises if the broker refuses."""
    sock = socket.create_connection((DEFAULT_HOST, DEFAULT_PORT), timeout=3)
    stream = sock.makefile("rb")
    sock.sendall(encode(hello))
    receive(stream)  # READY
    return sock, stream

# ======= publishing =======================================

def publish(area, topic, title, message, priority):
    # The broker doesn't check who may post where, so we check it here.
    if area not in PUBLISHERS or topic not in PUBLISHERS[area][1]:
        raise ValueError("This publisher cannot post to that topic")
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

def listen(key):
    subscriber_id = "web-" + RESIDENTS[key]
    hello = {"type": "HELLO", "role": "subscriber", "subscriber_id": subscriber_id,
             "topics": list(PROFILES[RESIDENTS[key]][1])}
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
                    if msg["type"] != "MESSAGE":
                        continue  # e.g. ACK_OK
                    with lock:
                        # The broker may resend a message (at-least-once), so skip ones we already have.
                        if all(m["message_id"] != msg["message_id"] for m in inbox[key]):
                            inbox[key].insert(0, msg)
                            log(f"Delivered {msg['topic']} to {subscriber_id}")
                    # ACK even duplicates, so the broker stops resending them.
                    sock.sendall(encode({"type": "ACK", "message_id": msg["message_id"]}))

        except (OSError, ValueError) as error:  # broker down, connection lost, or bad frame
            with lock:
                if online[key]:
                    log(f"{subscriber_id} disconnected: {error}")
                online[key] = False
            time.sleep(2)  # then try to reconnect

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
        return {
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
            "logs": list(logs),
        }

# ======= HTTP =======================================

class Handler(SimpleHTTPRequestHandler):
    # Serves index.html, the CSS and the JS from this folder, plus two API routes.

    def __init__(self, *args, **kwargs):
      super().__init__(*args, directory=FRONTEND, **kwargs)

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
        return super().do_GET()

    def do_POST(self):
        if self.path != "/api/publish":
            return self.send_json({"error": "Unknown endpoint"}, 404)
        try:
            data = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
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
