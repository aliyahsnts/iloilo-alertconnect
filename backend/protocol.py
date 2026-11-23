"""Shared newline-delimited JSON protocol used by the broker, publishers and subscribers."""

import json
import socket

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8765
MAX_FRAME_BYTES = 65536


def encode(message):
    """One JSON object per line lets TCP receivers find message boundaries."""
    frame = (json.dumps(message, ensure_ascii=False) + "\n").encode("utf-8")
    if len(frame) > MAX_FRAME_BYTES:
        raise ValueError("Message exceeds the 64 KiB protocol limit")
    return frame


def decode(frame):
    if not frame or len(frame) > MAX_FRAME_BYTES or not frame.endswith(b"\n"):
        raise ValueError("Expected a complete JSON line of at most 64 KiB")
    message = json.loads(frame)
    if not isinstance(message, dict):
        raise ValueError("Messages must be JSON objects")
    return message


def required_text(message, field, maximum=200):
    value = message.get(field)
    if not isinstance(value, str) or not value.strip() or len(value) > maximum:
        raise ValueError(f"{field} must be nonempty text of at most {maximum} characters")
    return value.strip()


def receive(stream):
    frame = stream.readline(MAX_FRAME_BYTES + 1)
    if not frame:
        raise ConnectionError("Broker closed the connection")
    message = decode(frame)
    if message.get("type") == "ERROR":
        raise ValueError(message["detail"])
    return message


def connect(hello, host=DEFAULT_HOST, port=DEFAULT_PORT, timeout=10):
    """Open a TCP connection to the broker and introduce this client with HELLO.

    Returns (sock, stream, ready): the socket, a reader for receive(), and the broker's
    READY reply. Raises if the broker is unreachable or refuses the HELLO.
    """
    sock = socket.create_connection((host, port), timeout=timeout)
    stream = None
    try:
        stream = sock.makefile("rb")
        sock.sendall(encode(hello))
        ready = receive(stream)
        if ready.get("type") != "READY":
            raise ValueError("Expected the broker to confirm the connection")
        return sock, stream, ready
    except (OSError, ValueError):
        if stream is not None:
            stream.close()
        sock.close()
        raise