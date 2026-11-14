"""Publish relief announcements interactively or with --topic and --message."""

import argparse
import socket

from protocol import DEFAULT_HOST, DEFAULT_PORT, encode, receive


def publish(sock, stream, topic, body):
    sock.sendall(encode({"type": "publish", "topic": topic, "body": body}))
    result = receive(stream)
    print(f"Accepted {result['message_id']} for {result['recipients']} subscriber(s).")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--name", required=True)
    parser.add_argument("--topic")
    parser.add_argument("--message")
    args = parser.parse_args()
    if (args.topic is None) != (args.message is None):
        parser.error("--topic and --message must be supplied together")
    with socket.create_connection((args.host, args.port), timeout=10) as sock:
        with sock.makefile("rb") as stream:
            sock.sendall(encode({"type": "hello", "role": "publisher", "name": args.name}))
            receive(stream)
            if args.topic is not None:
                publish(sock, stream, args.topic, args.message)
                return
            print("Enter exact barangay topic names. Leave the topic blank to exit.")
            while topic := input("Topic: ").strip():
                publish(sock, stream, topic, input("Announcement: ").strip())


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, ConnectionError) as error:
        raise SystemExit(f"Publisher error: {error}")
    except (KeyboardInterrupt, EOFError):
        print("\nPublisher stopped.")
