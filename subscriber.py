"""Receive announcements with a stable ID; reconnect to collect queued updates."""

import argparse
import socket
import time

from protocol import DEFAULT_HOST, DEFAULT_PORT, encode, receive


def listen(args):
    with socket.create_connection((args.host, args.port), timeout=10) as sock:
        sock.settimeout(None)  # An idle subscriber may wait indefinitely.
        with sock.makefile("rb") as stream:
            sock.sendall(encode({"type": "hello", "role": "subscriber",
                                 "subscriber_id": args.id, "topics": args.topic}))
            receive(stream)
            print(f"Connected as {args.id}. Waiting for announcements...", flush=True)
            while True:
                message = receive(stream)
                # ACK only after displaying the announcement. If disconnected
                # before ACK, this message can appear again with the same ID.
                print(f"\n[{message['created_at']}] {message['topic']}\n"
                      f"From: {message['publisher']}\n{message['body']}\n"
                      f"Message ID: {message['message_id']}", flush=True)
                sock.sendall(encode({"type": "ack", "message_id": message["message_id"]}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--id", required=True, help="Reuse this ID after reconnecting")
    parser.add_argument("--topic", action="append", default=[], help="Repeat to add topics")
    args = parser.parse_args()
    while True:
        try:
            listen(args)
        except (OSError, ConnectionError) as error:
            print(f"Connection lost: {error}. Retrying in 3 seconds...", flush=True)
            time.sleep(3)


if __name__ == "__main__":
    try:
        main()
    except ValueError as error:
        raise SystemExit(f"Subscriber error: {error}")
    except KeyboardInterrupt:
        print("\nSubscriber stopped; subscriptions remain saved.")
