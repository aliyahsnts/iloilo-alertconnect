"""Connect a resident to the broker and receive announcements."""

import socket

from shared.protocol import encode, receive, required_text

def listen_for_announcements(host, port, subscriber_id, topics, *, on_connected, on_announcement):
    """Register topics and acknowledge each announcement after its callback succeeds."""
    seen = set()  # message_ids already shown, so retries don't show twice
    with socket.create_connection((host, port), timeout=10) as sock:
        with sock.makefile("rb") as stream:
            sock.sendall(encode({
                "type": "HELLO",
                "role": "subscriber",
                "subscriber_id": subscriber_id,
                "topics": topics,
            }))
            if receive(stream).get("type") != "READY":
                raise ValueError("Expected the broker to confirm the connection")

            sock.settimeout(None)  # Announcements can arrive at any time.
            on_connected(subscriber_id)
            while True:
                message = receive(stream)
                if message.get("type") == "ACK_OK":
                    continue  # broker confirming the ACK
                if message.get("type") != "MESSAGE":
                    raise ValueError("Expected an announcement from the broker")
                message_id = required_text(message, "message_id")
                if message_id not in seen:
                    on_announcement(message)
                    seen.add(message_id)
                sock.sendall(encode({"type": "ACK", "message_id": message_id}))