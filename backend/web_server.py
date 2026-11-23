# web_server.py
# - this file connects the browser dashboard (frontend/index.html) to the publish-subscribe system. the publishing, subscribing and broker logic live in publisher.py, subscriber.py and broker.py.
# - this file just runs the three dashboard residents, passes button clicks to them, and reports their state.

# run broker.py first, then this file, then open http://127.0.0.1:8000/

import json
import sqlite3
import threading
import time
from collections import deque
from datetime import datetime, timezone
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

# everything the web page shows or changes. the HTTP threads and the terminal both use it.
class Dashboard:

    def __init__(self):
        self.lock = threading.Lock()  # guards logs, published and enabled_topics
        self.logs = deque(maxlen=70)
        self.published = []           # newest publication first, for the Published Alerts tables
        self.own_ids = set()          # message IDs published from this dashboard
        # the "Manage publishing topics" checkboxes narrow these until the web server restarts
        self.enabled_topics = {key: set(topics) for key, (_, topics) in PUBLISHER_PROFILES.items()}
        self.residents = {key: Subscriber("web-" + profile, PROFILES[profile][1], log=self.log)
                          for key, profile in RESIDENTS.items()}

    # start - connect the three residents and start watching for terminal clients
    def start(self):
        for resident in self.residents.values():
            resident.start()
        threading.Thread(target=self.watch_terminal_clients, daemon=True).start()

    # is_terminal_subscriber - true for any subscriber that isn't one of the dashboard's residents
    def is_terminal_subscriber(self, subscriber_id):
        return subscriber_id not in {r.subscriber_id for r in self.residents.values()}

    # watch_terminal_clients - log what clients outside the dashboard do: subscribers started with
    # subscriber.py connecting or disconnecting, and alerts sent with publisher.py.
    # the broker records both in its database, so this checks there every second.
    def watch_terminal_clients(self):
        last_position, last_online = None, None
        while True:
            time.sleep(1)
            try:
                with Storage(DEFAULT_DB_PATH, read_only=True) as db:
                    new = db.recent_publications(limit=50, after=last_position or 0)
                    presence = db.presence()
            except sqlite3.Error:
                continue  # the broker hasn't started yet
            online = {sid for sid, p in presence.items()
                      if p["online"] and self.is_terminal_subscriber(sid)}
            if last_position is None:  # first look: remember how things are now and only log changes
                last_position = new[0]["position"] if new else 0
                last_online = online
                continue
            for sid in sorted(online - last_online):
                self.log(f"{sid} (terminal subscriber) connected")
            for sid in sorted(last_online - online):
                self.log(f"{sid} (terminal subscriber) disconnected: new alerts will wait in its broker queue")
            last_online = online

            for pub in reversed(new):  # oldest first
                age = (datetime.now(timezone.utc)
                       - datetime.fromisoformat(pub["created_at"])).total_seconds()
                if pub["sent"] is None or age < 1:
                    break  # still being delivered, or the dashboard hasn't recorded its own yet
                last_position = pub["position"]
                with self.lock:
                    ours = pub["message_id"] in self.own_ids
                if not ours:
                    self.log(f"{pub['publisher']} (terminal publisher) published {pub['topic']} "
                             f"({pub['message_id'][:8]}): sent to {pub['sent']} online subscriber(s), "
                             f"queued for {pub['recipients'] - pub['sent']} offline")

    # log - add a line to the dashboard's Broker Log and print the same line in the terminal
    def log(self, text):
        line = datetime.now().strftime("%H:%M:%S  ") + text
        with self.lock:
            self.logs.append(line)
        print(line, flush=True)

    # resident - get a resident by its panel key (a, b or c)
    def resident(self, key):
        if not isinstance(key, str) or key not in self.residents:
            raise ValueError("Unknown resident")
        return self.residents[key]

    # ======= publishers =======================================

    # publisher_topic_settings - which topics each office may use, and which are switched on
    def publisher_topic_settings(self):
        with self.lock:
            return {"allowed": {key: topics for key, (_, topics) in PUBLISHER_PROFILES.items()},
                    "enabled": {key: sorted(topics) for key, topics in self.enabled_topics.items()}}

    # set_publisher_topic - switch one of an office's topics on or off
    def set_publisher_topic(self, area, topic, enabled):
        if not isinstance(area, str) or area not in PUBLISHER_PROFILES:
            raise ValueError("Unknown publisher")
        if not can_publish(area, topic) or not isinstance(enabled, bool):
            raise ValueError("Invalid topic setting")
        with self.lock:
            selected = self.enabled_topics[area]
            selected.add(topic) if enabled else selected.discard(topic)
            return {"enabled": sorted(selected)}

    # publish - publish an alert from one of the dashboard's publisher panels
    def publish(self, area, topic, title, message, priority):
        if not isinstance(area, str) or not can_publish(area, topic):
            raise ValueError("This publisher cannot post to that topic")
        with self.lock:
            if topic not in self.enabled_topics[area]:
                raise ValueError("This topic is disabled for the publisher")
        result = publish_alert(area, topic, priority, title, message)
        recipients = result["sent_recipients"]  # the "Sent to" count: subscribers reached right away
        with self.lock:
            self.own_ids.add(result["message_id"])
            self.published.insert(0, {"message_id": result["message_id"], "area": area,
                                      "topic": topic, "body": result["body"],
                                      "recipients": recipients})
        offline = result["recipients"] - recipients  # copies the broker queued for offline subscribers
        self.log(f"{result['name']} published {topic} ({result['message_id'][:8]}): "
                 f"sent to {recipients} online subscriber(s), queued for {offline} offline")
        return {"message_id": result["message_id"], "recipients": recipients}

    # ======= residents =======================================

    # set_subscription - subscribe or unsubscribe a resident from a topic
    def set_subscription(self, key, topic, subscribed):
        resident = self.resident(key)
        if not isinstance(subscribed, bool):
            raise ValueError("Invalid subscription setting")
        resident.subscribe(topic) if subscribed else resident.unsubscribe(topic)
        return {"resident": key, "topic": topic, "subscribed": subscribed}

    # set_connection - disconnect or reconnect a resident
    def set_connection(self, key, connected):
        resident = self.resident(key)
        if not isinstance(connected, bool):
            raise ValueError("Invalid setting")
        resident.reconnect() if connected else resident.disconnect()
        return {"resident": key, "connected": connected}

    # set_drop_acks - turn Drop ACKs on or off for a resident
    def set_drop_acks(self, key, enabled):
        resident = self.resident(key)
        if not isinstance(enabled, bool):
            raise ValueError("Invalid setting")
        resident.set_drop_acks(enabled)
        return {"resident": key, "drop_acks": enabled}

    # ======= monitor data =======================================

    # snapshot - all the data the dashboard shows. ui_monitor.js asks for it every 3 seconds
    def snapshot(self):
        queued, routing = {}, {topic: [] for topic in TOPICS}
        queue_items = {key: [] for key in self.residents}
        presence, db_publications = {}, []
        try:
            # queues, subscriptions and terminal clients live in the broker's database
            with Storage(DEFAULT_DB_PATH, read_only=True) as db:
                queued = db.queued_counts()
                for key, resident in self.residents.items():
                    queue_items[key] = db.pending(resident.subscriber_id, limit=20)
                for topic, subscriber_id in db.subscriptions():
                    if topic in routing:
                        routing[topic].append(subscriber_id)
                presence = db.presence()
                db_publications = db.recent_publications(limit=60)
        except sqlite3.Error:
            pass  # the broker hasn't created broker.db yet

        # subscribers started from a terminal (subscriber.py), so not the dashboard's residents
        terminal_ids = ({sid for topic_subs in routing.values() for sid in topic_subs}
                        | set(presence) | set(queued))
        terminal_subscribers = [
            {"subscriber_id": sid,
             "online": presence.get(sid, {}).get("online", False),
             "last_seen": presence.get(sid, {}).get("last_seen"),
             "topics": [t for t, subs in routing.items() if sid in subs],
             "queued": queued.get(sid, 0)}
            for sid in sorted(terminal_ids) if self.is_terminal_subscriber(sid)]

        states = {key: resident.state() for key, resident in self.residents.items()}
        received = sum(s["received"] for s in states.values())
        acks = sum(s["acks_sent"] for s in states.values())
        connected = sum(s["online"] for s in states.values())
        with self.lock:
            own_ids = set(self.own_ids)
            publications, logs = self.published[:40], list(self.logs)
            published_count = len(self.published)
        # alerts sent with publisher.py, not from the dashboard's publisher panels
        terminal_publications = [
            {key: p[key] for key in ("message_id", "publisher", "topic", "body", "created_at",
                                     "recipients", "sent")}
            for p in db_publications if p["message_id"] not in own_ids][:20]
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
            "terminal_subscribers": terminal_subscribers,
            "terminal_publications": terminal_publications,
            "logs": logs,
        }


dashboard = Dashboard()

# ======= HTTP =======================================

# which dashboard method each button's request calls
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


# serves the files in frontend/ plus the JSON routes above
class Handler(SimpleHTTPRequestHandler):

    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=FRONTEND, **kwargs)

    def end_headers(self):
        # stop the browser from reusing an old index.html or JS file after you edit them
        self.send_header("Cache-Control", "no-store")
        super().end_headers()

    # send_json - reply with JSON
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