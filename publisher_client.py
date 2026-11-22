
"""Handles communication between the publisher and broker."""

# This function establishes the connection needed to communicate the broker. 

import socket

from protocol import DEFAULT_HOST, DEFAULT_PORT, encode, receive #Import the existing functions and settings from protocol.py. DEFAULT_HOST and DEFAULT_PORT specify the broker's address. encode() converts dictionaries into data that can be sent. receive() reads responses sent by the broker.
from alert_manager import create_announcement #Import the function that validates and prepares announcements.


def connect_publisher(name):
    """Connect to the broker and register as a publisher."""

    # Publisher attempts to connect to 127.0.0.1:8765, the default address configured in protocol.py.
    sock = socket.create_connection(
        (DEFAULT_HOST, DEFAULT_PORT),
        timeout=10
    )

    try:
        stream = sock.makefile("rb")

        hello = {
            "type": "hello",
            "role": "publisher",
            "name": name
        }

        sock.sendall(encode(hello))

        response = receive(stream)

        if response.get("type", "").upper() != "READY":
            raise ValueError("Broker did not confirm the connection")

        print("Publisher connected successfully!")

        return sock, stream

    except Exception:
        sock.close()
        raise


def publish_announcement(sock, stream, topic, title, message):
    """Validate and send an announcement to the broker."""

    # Validate and prepare the announcement
    announcement = create_announcement(topic, title, message)

    # Send the announcement to the broker
    sock.sendall(encode(announcement))

    # Receive and verify the broker's response
    response = receive(stream)

    if response.get("type", "").upper() != "PUBLISHED":
        raise ValueError("Broker did not confirm the announcement")

    print("Announcement published successfully!")
    print("Message ID:", response["message_id"])
    print("Recipients:", response["recipients"])

    return response
