"""Receive announcements with a stable ID; reconnect to collect queued updates."""

import argparse
import time

from shared.protocol import DEFAULT_HOST, DEFAULT_PORT
from subscriber.subscriber_client import listen_for_announcements


def show_connected(subscriber_id):
    print(f"Connected as {subscriber_id}. Waiting for announcements...", flush=True)


def show_announcement(message):
    print(
        f"\n[{message['created_at']}] {message['topic']}\n"
        f"From: {message['publisher']}\n{message['body']}\n"
        f"Message ID: {message['message_id']}",
        flush=True,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--id", required=True, help="Reuse this ID after reconnecting")
    parser.add_argument("--topic", action="append", default=[], help="Repeat to add topics")
    args = parser.parse_args()
    while True:
        try:
            listen_for_announcements(
                args.host,
                args.port,
                args.id,
                args.topic,
                on_connected=show_connected,
                on_announcement=show_announcement,
            )
        except OSError as error:
            print(f"Connection lost: {error}. Retrying in 3 seconds...", flush=True)
            time.sleep(3)


if __name__ == "__main__":
    try:
        main()
    except ValueError as error:
        raise SystemExit(f"Subscriber error: {error}")
    except KeyboardInterrupt:
        print("\nSubscriber stopped; subscriptions remain saved.")
