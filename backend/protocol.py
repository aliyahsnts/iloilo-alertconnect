# protocol.py
# the shared message format used by the broker, publishers and subscribers. every message is one JSON object on its own line

import json
import socket

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8765
MAX_FRAME_BYTES = 65536

# encode - turn a message into one JSON line, so TCP receivers can tell where it ends
def encode(message):
    frame = (json.dumps(message, ensure_ascii=False) + "\n").encode("utf-8")
    if len(frame) > MAX_FRAME_BYTES:
        raise ValueError("Message exceeds the 64 KiB protocol limit")
    return frame


# decode - turn one received JSON line back into a message
def decode(frame):
    if not frame or len(frame) > MAX_FRAME_BYTES or not frame.endswith(b"\n"):
        raise ValueError("Expected a complete JSON line of at most 64 KiB")
    message = json.loads(frame)
    if not isinstance(message, dict):
        raise ValueError("Messages must be JSON objects")
    return message


# required_text - get a text field from a message, or complain if it's missing or too long
def required_text(message, field, maximum=200):
    value = message.get(field)
    if not isinstance(value, str) or not value.strip() or len(value) > maximum:
        raise ValueError(f"{field} must be nonempty text of at most {maximum} characters")
    return value.strip()


# receive - read the next message from the broker. an ERROR reply becomes a ValueError
def receive(stream):
    frame = stream.readline(MAX_FRAME_BYTES + 1)
    if not frame:
        raise ConnectionError("Broker closed the connection")
    message = decode(frame)
    if message.get("type") == "ERROR":
        raise ValueError(message["detail"])
    return message

# connect - open a connection to the broker and say HELLO. returns the socket, a stream to receive() from, and the broker's READY reply. raises if the broker can't be reached or refuses the HELLO.
def connect(hello, host=DEFAULT_HOST, port=DEFAULT_PORT, timeout=10):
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