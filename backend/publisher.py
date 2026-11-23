# publisher.py
# - the publisher client. it sends alerts to the broker on a topic.
# run it from the terminal to publish one alert, or keep it open to publish several:
#     python backend/publisher.py --name "Test Publisher" --topic alerts.citywide --message "Test alert"
#     python backend/publisher.py --name "Test Publisher"
# the web dashboard uses the same Publisher class and publish_alert() function.

import argparse

from protocol import DEFAULT_HOST, DEFAULT_PORT, connect, encode, receive
from subscription_preferences import JARO_TOPICS, LA_PAZ_TOPICS, TOPICS

PRIORITIES = ("CRITICAL", "WARNING", "ADVISORY")

# the disaster offices that publish alerts: key -> (name shown to residents, topics it can use).
# the barangay offices cover their own area. Iloilo CDRRMO covers all three topics.
PUBLISHER_PROFILES = {
    "jaro": ("Jaro BDRRMC", JARO_TOPICS),
    "lapaz": ("La Paz BDRRMC", LA_PAZ_TOPICS),
    "citywide": ("Iloilo CDRRMO", TOPICS),
}

# a connection to the broker as a publisher. use it in a with-block
class Publisher:

    def __init__(self, name, host=DEFAULT_HOST, port=DEFAULT_PORT, timeout=10):
        self.name, self.host, self.port, self.timeout = name, host, port, timeout
        self.sock = self.stream = None

    def __enter__(self):
        hello = {"type": "HELLO", "role": "publisher", "name": self.name}
        self.sock, self.stream, _ = connect(hello, self.host, self.port, self.timeout)
        return self

    def __exit__(self, *exc):
        self.stream.close()
        self.sock.close()

    # publish - send one alert. the broker only replies after it has queued it for every subscriber.
    # the reply has message_id, recipients (copies queued) and sent_recipients (got it right away).
    def publish(self, topic, body):
        self.sock.sendall(encode({"type": "PUBLISH", "topic": topic, "body": body}))
        return receive(self.stream)


# can_publish - check if this disaster office is allowed to post to this topic
def can_publish(publisher_key, topic):
    profile = PUBLISHER_PROFILES.get(publisher_key)
    return profile is not None and topic in profile[1]


# format_alert - build the body as "[PRIORITY] Title\n\nMessage". the dashboard splits it back apart
def format_alert(priority, title, message):
    if priority not in PRIORITIES:
        raise ValueError("Invalid priority")
    title, message = str(title or "").strip(), str(message or "").strip()
    if not title or not message:
        raise ValueError("Title and message are required")
    return f"[{priority}] {title}\n\n{message}"  # the broker rejects bodies over 1000 characters


# publish_alert - publish a formatted alert as one of the offices in PUBLISHER_PROFILES.
# returns the broker's reply plus the office's name and the body that was sent.
def publish_alert(publisher_key, topic, priority, title, message,
                  host=DEFAULT_HOST, port=DEFAULT_PORT):
    if not can_publish(publisher_key, topic):
        raise ValueError("This publisher cannot post to that topic")
    body = format_alert(priority, title, message)
    name = PUBLISHER_PROFILES[publisher_key][0]
    with Publisher(name, host, port, timeout=5) as publisher:
        reply = publisher.publish(topic, body)
    return {**reply, "name": name, "body": body}

# ======= terminal =======================================

def main():
    parser = argparse.ArgumentParser(description="Publish alert announcements interactively "
                                                 "or with --topic and --message.")
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--name", required=True, help="Publisher name shown to residents")
    parser.add_argument("--topic")
    parser.add_argument("--message")
    args = parser.parse_args()
    if (args.topic is None) != (args.message is None):
        parser.error("--topic and --message must be supplied together")

    # send - publish and print the broker's answer
    def send(publisher, topic, body):
        result = publisher.publish(topic, body)
        print(f"Accepted {result['message_id']} for {result['recipients']} subscriber(s).")

    with Publisher(args.name, args.host, args.port) as publisher:
        if args.topic is not None:
            send(publisher, args.topic, args.message)
            return
        print("Enter exact topic names. Leave the topic blank to exit.")
        while topic := input("Topic: ").strip():
            send(publisher, topic, input("Announcement: ").strip())

if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError) as error:
        raise SystemExit(f"Publisher error: {error}")
    except (KeyboardInterrupt, EOFError):
        print("\nPublisher stopped.")