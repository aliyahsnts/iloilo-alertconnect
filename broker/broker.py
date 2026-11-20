# broker.py 
# this file contains the code for the message broker. its responsibility is to accept TCP clients, manage subscriptions, route published alerts, push notifs, process ACKs and retry unacknowledged deliveries.

# import dependencies

import json
import socket
import socketserver
import sqlite3
import threading
import time

from database import CLIENTS, DEFAULT_DATABASE, Database
from protocol import FrameTooLarge, ProtocolError, read_message, send_message

RETRY_SECONDS = 5 # how long to wait before retrying an alert without an ACK
DEFAULT_TTL_SECONDS = 72 * 60 * 60 # alerts expire after 72 hours by default 

# [ CLIENT SESSION ] ==================================================================================
# class ClientSession contains related functions to track a connected client and its socket
class ClientSession:
    # initialize session for connected client, store socket, client id, and lock to send msgs safely
    def __init__(self, sock: socket.socket):
        self.sock = sock
        self.client_id = None
        self.send_lock = threading.Lock() # prevents messages from overlapping on one socket

    # sends a message to the client
    def send(self, message: dict):
        send_message(self.sock, message, send_lock=self.send_lock)

    # closes the connection even if the client already disconnected
    def close(self):
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass

# [ BROKER ] ==========================================================================================
# the main Broker class, which handles subscriptions, routing, and delivery of alerts
class Broker:
    def __init__(self, database=DEFAULT_DATABASE):
        self.db = Database(database)
        self.connections: dict[str, ClientSession] = {} # clients currently online
        self.connections_lock = threading.Lock() # protects the shared connections list
        self.stop_event = threading.Event()
        self.wake_dispatcher = threading.Event() # tells the delivery worker to check for alerts

    # checks if the client ID exists and has the expected role
    @staticmethod
    def _validate_client(client_id: str, role: str) -> dict:
        info = CLIENTS.get(client_id)
        if not info or info["role"] != role:
            raise ProtocolError(f"Unknown or unauthorized {role} ID")
        return info

    # checks if the publisher or subscriber is allowed to use the topic
    @classmethod
    def _check_topic(cls, client_id: str, topic: str, role: str):
        info = cls._validate_client(client_id, role)
        if not isinstance(topic, str) or topic not in info["allowed_topics"]:
            raise ProtocolError("Topic is not allowed for this client")

    # ---------- MAIN FUNCTIONS ------------------------------------------------------------

    # subscribe - subscriber can subscribe to a topic and receive future alerts
    def subscribe(self, topic: str, subscriber_id: str) -> list[str]:
        self._check_topic(subscriber_id, topic, "subscriber")
        return self.db.subscribe(subscriber_id, topic)

    # unsubscribe - removes the topic subscription. but keeps alerts already in queue
    def unsubscribe(self, topic: str, subscriber_id: str) -> list[str]:
        self._check_topic(subscriber_id, topic, "subscriber")
        return self.db.unsubscribe(subscriber_id, topic)

    def publish(self, event: dict, publisher_id: str) -> int:
        # checks the alert first, then saves it for all matching subscribers
        if not isinstance(event, dict):
            raise ProtocolError("PUBLISH must contain an event object")
        topic = event.get("topic")
        self._check_topic(publisher_id, topic, "publisher")

        # request ID helps avoid saving the same publication twice
        request_id = event.get("request_id")
        if not isinstance(request_id, str) or not 1 <= len(request_id) <= 100:
            raise ProtocolError("PUBLISH requires a nonempty request_id (max 100 characters)")
        
        payload = event.get("payload")
        if not isinstance(payload, dict) or not all(
            isinstance(payload.get(field), str) and payload[field].strip()
            for field in ("title", "message")
        ):
            raise ProtocolError("payload must contain nonempty title and message strings")
        
        # ttl = how long the alert stays valid
        ttl = event.get("ttl_seconds", DEFAULT_TTL_SECONDS)
        if type(ttl) is not int or not 1 <= ttl <= 604800:
            raise ProtocolError("ttl_seconds must be an integer from 1 to 604800")
        try:
            mid, count, created = self.db.store_publication(
                publisher_id, request_id, topic, payload, ttl
            )
        except ValueError as exc:
            raise ProtocolError(str(exc)) from exc
        self.wake_dispatcher.set()
        if created:
            print(f"[PUBLISH] #{mid} topic={topic} recipients={count}", flush=True)
        return mid

    # notify - tries to send an alert to an online subscriber. ACK is handled separately below
    def notify(self, event, subscriber_id: str) -> bool:
        with self.connections_lock:
            session = self.connections.get(subscriber_id)
        if session is None:
            return False
        try:
            session.send({
                "type": "NOTIFY",
                "message_id": event["message_id"],
                "publisher_id": event["publisher_id"],
                "topic": event["topic"],
                "payload": json.loads(event["payload"]),
            })
            return True
        except (OSError, ProtocolError):
            self.unregister(subscriber_id, session)
            session.close()
            return False

    # ------------- ACKs and pending alerts ----------------------------------------------

    # marks a message as received only for the subscriber who sent the ACK
    def acknowledge(self, subscriber_id: str, message_id: int):
        self._validate_client(subscriber_id, "subscriber")
        if type(message_id) is not int or message_id <= 0:
            raise ProtocolError("ACK requires a positive integer message_id")
        if not self.db.acknowledge(subscriber_id, message_id):
            raise ProtocolError("Unknown or expired message for this subscriber")
        self.wake_dispatcher.set()
        print(f"[ACK] #{message_id} from {subscriber_id}", flush=True)

    # adds a client to the list of online connections
    def register(self, client_id: str, session: ClientSession):
        with self.connections_lock:
            old_session = self.connections.get(client_id)
            self.connections[client_id] = session
        if old_session is not None and old_session is not session:
            old_session.close()  # one active session per demo client ID
        if CLIENTS[client_id]["role"] == "subscriber":
            self.db.reset_inflight(client_id)
        self.wake_dispatcher.set()

    # removes the client when its connection closes
    def unregister(self, client_id: str, session: ClientSession):
        with self.connections_lock:
            if self.connections.get(client_id) is session:
                del self.connections[client_id]

    def _dispatch_loop(self):
        while not self.stop_event.is_set():
            self.wake_dispatcher.wait(timeout=0.5)
            self.wake_dispatcher.clear()
            try:
                self.db.expire_old_deliveries()
                with self.connections_lock:
                    online = list(self.connections.items())
                for subscriber_id, _ in online:
                    if CLIENTS[subscriber_id]["role"] != "subscriber":
                        continue
                    event = self.db.oldest_undelivered(subscriber_id)
                    if event is None:
                        continue
                    last_sent = event["last_sent_at"]
                    if last_sent is not None and time.time() - last_sent < RETRY_SECONDS:
                        continue
                    if self.notify(event, subscriber_id):
                        self.db.mark_sent(subscriber_id, event["message_id"])
            except sqlite3.Error as exc:
                print(f"[DATABASE ERROR] {exc}", flush=True)
            except Exception as exc:
                print(f"[DISPATCH ERROR] {exc}", flush=True)

    # ------------- TCP protocol handling (server-side) -------------------

    # reads the command type and calls the right broker function
    def process_command(self, session: ClientSession, command: dict):
        command_type = command.get("type")
        if not isinstance(command_type, str):
            raise ProtocolError("Each command must include a string type")
        command_type = command_type.upper()
        request_id = command.get("request_id")

        # clients must identify themselves before sending other commands
        if command_type == "HELLO":
            if session.client_id is not None:
                raise ProtocolError("Already identified on this connection")
            client_id = command.get("client_id")
            if not isinstance(client_id, str) or client_id not in CLIENTS:
                raise ProtocolError("Unknown client ID")
            wants_notifications = command.get("receive_notifications", True)
            if not isinstance(wants_notifications, bool):
                raise ProtocolError("receive_notifications must be a boolean")
            session.client_id = client_id
            response = {
                "type": "HELLO_OK",
                "client_id": client_id,
                "role": CLIENTS[client_id]["role"],
            }
            if CLIENTS[client_id]["role"] == "subscriber":
                response["subscriptions"] = self.db.get_subscriptions(client_id)
            session.send(response)
            if CLIENTS[client_id]["role"] == "subscriber" and wants_notifications:
                self.register(client_id, session)
            print(f"[CONNECT] {client_id}", flush=True)
            return

        if session.client_id is None:
            raise ProtocolError("Send HELLO before any other command")
        client_id = session.client_id

        # handle subscribe, unsubscribe, publish, and ACK requests
        if command_type == "SUBSCRIBE":
            topics = self.subscribe(command.get("topic"), client_id)
            session.send({"type": "SUBSCRIBE_OK", "topic": command["topic"],
                          "subscriptions": topics, "request_id": request_id})
            
        elif command_type == "UNSUBSCRIBE":
            topics = self.unsubscribe(command.get("topic"), client_id)
            session.send({"type": "UNSUBSCRIBE_OK", "topic": command["topic"],
                          "subscriptions": topics, "request_id": request_id})
            
        elif command_type == "PUBLISH":
            message_id = self.publish(command, client_id)
            session.send({"type": "PUBLISH_OK", "message_id": message_id,
                          "request_id": request_id})
            
        elif command_type == "ACK":
            self.acknowledge(client_id, command.get("message_id"))
            session.send({"type": "ACK_OK", "message_id": command["message_id"]})

        else:
            raise ProtocolError(f"Unknown command: {command_type}")

    def run(self, host="127.0.0.1", port=8765):
        # starts the broker server and waits for TCP clients to connect
        broker = self

        # each connected client gets a handler for incoming messages
        class Handler(socketserver.StreamRequestHandler):
            def handle(self):
                session = ClientSession(self.request)
                try:
                    while True:
                        try:
                            command = read_message(self.rfile)
                        except EOFError:
                            break
                        except FrameTooLarge as exc:
                            session.send({"type": "ERROR", "message": str(exc)})
                            break
                        except ProtocolError as exc:
                            session.send({"type": "ERROR", "message": str(exc)})
                            continue
                        try:
                            broker.process_command(session, command)
                        except ProtocolError as exc:
                            session.send({"type": "ERROR", "message": str(exc),
                                          "request_id": command.get("request_id")})
                except (OSError, ConnectionError):
                    pass
                finally:
                    if session.client_id is not None:
                        broker.unregister(session.client_id, session)
                        print(f"[DISCONNECT] {session.client_id}", flush=True)
                    session.close()

        # allows the broker to handle multiple client connections at once
        class Server(socketserver.ThreadingTCPServer):
            allow_reuse_address = True
            daemon_threads = True

        # separate worker keeps delivering alerts while the server accepts commands
        worker = threading.Thread(target=self._dispatch_loop, name="delivery-worker", daemon=True)
        worker.start()
        try:
            with Server((host, port), Handler) as server:
                print(f"Iloilo ReliefConnect broker running at {host}:{port}", flush=True)
                print(f"Database: {self.db.filename}", flush=True)
                print("Press Ctrl+C to stop.", flush=True)
                try:
                    server.serve_forever(poll_interval=0.2)
                except KeyboardInterrupt:
                    print("\nStopping broker...", flush=True)
        finally:
            self.stop_event.set()
            self.wake_dispatcher.set()
            worker.join(timeout=3)
