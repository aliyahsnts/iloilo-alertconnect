# web_server.py
# Connects the browser dashboard (frontend/index.html) to the publish-subscribe system.
# The publishing, subscribing and broker logic live in publisher.py, subscriber.py and broker.py.
# This file only runs three dashboard residents, passes button clicks to them, and reports their state.
#
# Run broker.py first, then this file, then open http://127.0.0.1:8000/

import json
import sqlite3
import threading
from collections import deque
from datetime import datetime
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import console
from publisher import PUBLISHER_PROFILES, can_publish, publish_alert
from storage import DEFAULT_DB_PATH, Storage
from subscriber import Subscriber
from subscription_preferences import PROFILES, TOPICS

HTTP_PORT = 8000
FRONTEND = Path(__file__).resolve().parent.parent / "frontend"

# resident panel on the dashboard -> subscriber profile
RESIDENTS = {"a": "jaro-resident", "b": "la-paz-resident", "c": "city-volunteer"}


class Dashboard:
    """Everything the web page shows or changes. Shared by the HTTP threads and the terminal."""

    def __init__(self):
        self.lock = threading.Lock()  # guards logs, published and enabled_topics
        self.logs = deque(maxlen=70)
        self.published = []           # newest publication first, for the Published Alerts tables
        # The "Manage publishing topics" checkboxes narrow these until the web server restarts.
        self.enabled_topics = {key: set(topics) for key, (_, topics) in PUBLISHER_PROFILES.items()}
        self.residents = {key: Subscriber("web-" + profile, PROFILES[profile][1], log=self.log)
                          for key, profile in RESIDENTS.items()}

    def start(self):
        for resident in self.residents.values():
            resident.start()

    def log(self, text):
        """Add a line to the dashboard's Broker Log and print the same line in the terminal."""
        line = datetime.now().strftime("%H:%M:%S  ") + text
        with self.lock:
            self.logs.append(line)
        print(line, flush=True)

    def resident(self, key):
        if not isinstance(key, str) or key not in self.residents:
            raise ValueError("Unknown resident")
        return self.residents[key]

    # ======= publishers =======================================

    def publisher_topic_settings(self):
        with self.lock:
            return {"allowed": {key: topics for key, (_, topics) in PUBLISHER_PROFILES.items()},
                    "enabled": {key: sorted(topics) for key, topics in self.enabled_topics.items()}}

    def set_publisher_topic(self, area, topic, enabled):
        if not isinstance(area, str) or area not in PUBLISHER_PROFILES:
            raise ValueError("Unknown publisher")
        if not can_publish(area, topic) or not isinstance(enabled, bool):
            raise ValueError("Invalid topic setting")
        with self.lock:
            selected = self.enabled_topics[area]
            selected.add(topic) if enabled else selected.discard(topic)
            return {"enabled": sorted(selected)}

    def publish(self, area, topic, title, message, priority):
        if not isinstance(area, str) or not can_publish(area, topic):
            raise ValueError("This publisher cannot post to that topic")
        with self.lock:
            if topic not in self.enabled_topics[area]:
                raise ValueError("This topic is disabled for the publisher")
        result = publish_alert(area, topic, priority, title, message)
        recipients = result["sent_recipients"]  # the "Sent to" count: subscribers reached right away
        with self.lock:
            self.published.insert(0, {"message_id": result["message_id"], "area": area,
                                      "topic": topic, "body": result["body"],
                                      "recipients": recipients})
        offline = result["recipients"] - recipients  # copies the broker queued for offline subscribers
        self.log(f"{result['name']} published {topic} ({result['message_id'][:8]}): "
                 f"sent to {recipients} online subscriber(s), queued for {offline} offline")
        return {"message_id": result["message_id"], "recipients": recipients}

    # ======= residents =======================================

    def set_subscription(self, key, topic, subscribed):
        resident = self.resident(key)
        if not isinstance(subscribed, bool):
            raise ValueError("Invalid subscription setting")
        resident.subscribe(topic) if subscribed else resident.unsubscribe(topic)
        return {"resident": key, "topic": topic, "subscribed": subscribed}

    def set_connection(self, key, connected):
        resident = self.resident(key)
        if not isinstance(connected, bool):
            raise ValueError("Invalid setting")
        resident.reconnect() if connected else resident.disconnect()
        return {"resident": key, "connected": connected}

    def set_drop_acks(self, key, enabled):
        resident = self.resident(key)
        if not isinstance(enabled, bool):
            raise ValueError("Invalid setting")
        resident.set_drop_acks(enabled)
        return {"resident": key, "drop_acks": enabled}

    # ======= monitor data =======================================

    def snapshot(self):
        """All the data the dashboard displays, refreshed every 3 seconds by ui_monitor.js."""
        queued, routing = {}, {topic: [] for topic in TOPICS}
        queue_items = {key: [] for key in self.residents}
        try:
            # Queues and subscriptions live in the broker's database, so read them from there.
            with Storage(DEFAULT_DB_PATH, read_only=True) as db:
                queued = db.queued_counts()
                for key, resident in self.residents.items():
                    queue_items[key] = db.pending(resident.subscriber_id, limit=20)
                for topic, subscriber_id in db.subscriptions():
                    if topic in routing:
                        routing[topic].append(subscriber_id)
        except sqlite3.Error:
            pass  # the broker hasn't created broker.db yet

        states = {key: resident.state() for key, resident in self.residents.items()}
        received = sum(s["received"] for s in states.values())
        acks = sum(s["acks_sent"] for s in states.values())
        connected = sum(s["online"] for s in states.values())
        with self.lock:
            publications, logs = self.published[:40], list(self.logs)
            published_count = len(self.published)
        return {
            "running": connected > 0,
            "online_clients": connected,
            "disconnected_clients": len(states) - connected,
            "queued_messages": sum(queued.values()),
            "published_messages": published_count,
            "delivered_messages": sum(s["inbox_count"] for s in states.values()),
            "ack_rate": f"{100 * acks / received:.0f}% ({acks}/{received})" if received else None,
            "duplicates_dropped": sum(s["duplicates"] for s in states.values()),
            "subscribers": {key: s["online"] for key, s in states.items()},
            "paused": {key: s["paused"] for key, s in states.items()},
            "drop_acks": {key: s["drop_acks"] for key, s in states.items()},
            "queued_by_subscriber": {key: queued.get(r.subscriber_id, 0)
                                     for key, r in self.residents.items()},
            "queue_items": queue_items,
            "received_by_subscriber": {key: s["inbox_count"] for key, s in states.items()},
            "inbox": {key: s["inbox"] for key, s in states.items()},  # newest 40 per resident
            "publications": publications,
            "routing": routing,
            "subscription_defaults": {key: PROFILES[p][1] for key, p in RESIDENTS.items()},
            "logs": logs,
        }


dashboard = Dashboard()

# ======= HTTP =======================================

POST_ROUTES = {
    "/api/publish": lambda d: dashboard.publish(d.get("area"), d.get("topic"), d.get("title"),
                                                d.get("message"), d.get("priority", "WARNING")),
    "/api/publisher-topics": lambda d: dashboard.set_publisher_topic(d.get("area"), d.get("topic"),
                                                                     d.get("enabled")),
    "/api/resident-subscriptions": lambda d: dashboard.set_subscription(
        d.get("resident"), d.get("topic"), d.get("subscribed")),
    "/api/connection": lambda d: dashboard.set_connection(d.get("resident"), d.get("connected")),
    "/api/drop-acks": lambda d: dashboard.set_drop_acks(d.get("resident"), d.get("enabled")),
}


class Handler(SimpleHTTPRequestHandler):
    """Serves the files in frontend/ plus the JSON API routes above."""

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
            return self.send_json(dashboard.snapshot())
        if self.path == "/api/publisher-topics":
            return self.send_json(dashboard.publisher_topic_settings())
        return super().do_GET()

    def do_POST(self):
        route = POST_ROUTES.get(self.path)
        if route is None:
            return self.send_json({"error": "Unknown endpoint"}, 404)
        try:
            data = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
            self.send_json(route(data))
        except (ValueError, AttributeError) as error:  # bad input, or the broker replied ERROR
            self.send_json({"error": str(error)}, 400)
        except OSError as error:
            self.send_json({"error": f"Broker unavailable: {error}"}, 503)

    def log_message(self, *args):
        pass  # don't print a line for every 3-second monitor poll


if __name__ == "__main__":
    dashboard.start()
    server = ThreadingHTTPServer(("127.0.0.1", HTTP_PORT), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    print(f"ReliefConnect dashboard: http://127.0.0.1:{HTTP_PORT}/  (start broker.py first)")
    print("Type a command and press Enter (help for the list). Ctrl+C or quit to stop.")
    dashboard.log("Web server started")
    try:
        console.run(dashboard)
    except (KeyboardInterrupt, EOFError):
        server.shutdown()
        print("\nWeb server stopped.")