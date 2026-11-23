# broker.py
# this file contains the topic-based message broker. publishers and subscribers connect to it over TCP.
# it observes at-least-once delivery (a message stays in storage until the subscriber ACKs it,
# and unacknowledged messages are re-sent every RETRY_SECONDS).

import argparse
import asyncio

from protocol import DEFAULT_HOST, DEFAULT_PORT, MAX_FRAME_BYTES, decode, encode, required_text
from storage import DEFAULT_DB_PATH, Storage
from subscription_preferences import TOPICS

RETRY_SECONDS = 5  # how long to wait before retrying an alert without an ACK

storage = None  # opened when the broker starts, so a test can give it its own database
online = {}  # subscriber_id -> writer, for subscribers connected right now
sent = {}    # subscriber_id -> message_ids already pushed and waiting for an ACK
sending = {}  # message_id -> subscribers reached before the publish reply
attempts = {}  # (subscriber_id, message_id) -> times pushed, so redeliveries can be logged

# ======= main functions =======================================

# check_topic - only accept the topics listed in subscription_preferences.py
def check_topic(topic):
    if topic not in TOPICS:
        raise ValueError(f"Unknown topic: {topic}")
    return topic

# send - send message
async def send(writer, message):
    writer.write(encode(message))
    await writer.drain()

# notify - push every queued message this subscriber has not been sent yet
async def notify(subscriber_id):
    writer = online.get(subscriber_id)
    if writer is None or writer.is_closing():
        return  # offline (messages stay queued in storage)
    already_sent = sent.setdefault(subscriber_id, set())
    try:
        for message in storage.pending(subscriber_id):
            message_id = message["message_id"]
            if message_id not in already_sent:
                await send(writer, {"type": "MESSAGE", **message})
                already_sent.add(message_id)
                key = (subscriber_id, message_id)
                attempts[key] = attempts.get(key, 0) + 1
                if attempts[key] > 1:
                    print(f"Redelivered {message_id[:8]} to {subscriber_id} "
                          f"(attempt {attempts[key]}, still no ACK)")
                # any notify pass can send a publication that's still in progress
                if message_id in sending:
                    sending[message_id].add(subscriber_id)
    except OSError:
        pass  # connection died. the handler's cleanup will remove it


# retry - forget what was sent, so anything still unacknowledged goes out again
async def retry_loop():
    while True:
        await asyncio.sleep(RETRY_SECONDS)
        sent.clear()
        for subscriber_id in list(online):
            await notify(subscriber_id)

# process - handle one command from a connected client
async def process(command, writer, session):
    kind = str(command.get("type", "")).upper()

    if kind == "HELLO":
        role = command.get("role")
        if role == "publisher":
            session["role"] = "publisher"
            session["name"] = required_text(command, "name")
        elif role == "subscriber":
            subscriber_id = required_text(command, "subscriber_id")
            topics = command.get("topics")
            initialize = command.get("initialize_topics", False)
            listen = command.get("listen", True)
            if not isinstance(topics, list) or not all(
                isinstance(t, str) and t.strip() for t in topics
            ):
                raise ValueError("topics must be a list of nonempty text")
            if not isinstance(initialize, bool) or not isinstance(listen, bool):
                raise ValueError("initialize_topics and listen must be booleans")
            storage.subscribe(subscriber_id, [check_topic(t.strip()) for t in topics],
                              initialize=initialize)
            session["role"] = "subscriber"
            session["id"] = subscriber_id
            # a subscription change can use its own connection while the resident keeps listening.
            # only a listening connection counts as online and gets queued messages pushed.
            backlog = 0
            if listen:
                online[subscriber_id] = writer
                storage.set_online(subscriber_id, True)
                sent.pop(subscriber_id, None)  # new connection: resend everything unacked
                backlog = storage.count_pending(subscriber_id)
                print(f"{subscriber_id} connected"
                      + (f": catching up on {backlog} queued message(s)" if backlog else ""))
        else:
            raise ValueError("role must be publisher or subscriber")
        # READY also tells a subscriber its topics and how many queued messages are about to catch it up
        await send(writer, {"type": "READY"} if role == "publisher" else
                   {"type": "READY", "queued": backlog, "topics": storage.topics_for(subscriber_id)})
        if session["role"] == "subscriber" and online.get(session["id"]) is writer:
            await notify(session["id"])
        return

    if "role" not in session:
        raise ValueError("Send HELLO first")

    if kind == "PUBLISH":
        if session["role"] != "publisher":
            raise ValueError("Only publishers can publish")
        topic = check_topic(required_text(command, "topic"))
        body = required_text(command, "body", maximum=1000)
        message_id, recipients = storage.publish(topic, session["name"], body)
        # offline recipients keep their queued copies. count each successful send once.
        reached = sending[message_id] = set()
        try:
            for subscriber_id in list(online):
                await notify(subscriber_id)
        finally:
            del sending[message_id]
        storage.record_sent(message_id, len(reached))
        print(f"{session['name']} published {topic} ({message_id[:8]}): sent to {len(reached)} "
              f"online subscriber(s), queued for {recipients - len(reached)} offline")
        await send(writer, {"type": "PUBLISHED", "message_id": message_id,
                            "recipients": recipients, "sent_recipients": len(reached)})

    elif kind in ("SUBSCRIBE", "UNSUBSCRIBE", "ACK"):
        if session["role"] != "subscriber":
            raise ValueError(f"Only subscribers can {kind.lower()}")
        if kind == "SUBSCRIBE":
            storage.subscribe(session["id"], [check_topic(required_text(command, "topic"))])
        elif kind == "UNSUBSCRIBE":
            storage.unsubscribe(session["id"], required_text(command, "topic"))
        else:
            message_id = required_text(command, "message_id")
            storage.acknowledge(session["id"], message_id)
            sent.get(session["id"], set()).discard(message_id)
            attempts.pop((session["id"], message_id), None)
            print(f"ACK from {session['id']} for {message_id[:8]}: removed from queue")
            # echo the ID so the subscriber can see which message the broker released
            await send(writer, {"type": "ACK_OK", "message_id": message_id})
            # catch-up: pending() sends 50 at a time, so each ACK lets the next queued one out
            await notify(session["id"])
            return
        await send(writer, {"type": kind + "_OK", "topics": storage.topics_for(session["id"])})

    else:
        raise ValueError(f"Unknown command: {kind}")

# one handler runs per connected client
async def handle_client(reader, writer):
    session = {}
    try:
        while True:
            try:
                line = await reader.readline()
                if not line:
                    break  # client disconnected
                await process(decode(line), writer, session)
            except ValueError as error:  # bad JSON, bad field, too large, etc.
                await send(writer, {"type": "ERROR", "detail": str(error)})
    except OSError:
        pass
    finally:
        # only remove this connection, not a newer one with the same ID
        if session.get("role") == "subscriber" and online.get(session["id"]) is writer:
            del online[session["id"]]
            storage.set_online(session["id"], False)
            print(f"{session['id']} disconnected: new messages will wait in its queue")
        writer.close()

async def main(port):
    server = await asyncio.start_server(
        handle_client, DEFAULT_HOST, port, limit=MAX_FRAME_BYTES + 1
    )
    asyncio.create_task(retry_loop())
    print(f"Broker running at {DEFAULT_HOST}:{port}. Press Ctrl+C to stop.")
    async with server:
        await server.serve_forever()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run the ReliefConnect message broker.")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--db", default=DEFAULT_DB_PATH, help="database file (default: database/broker.db)")
    args = parser.parse_args()
    storage = Storage(args.db)
    storage.reset_presence()  # the broker just started, so nobody is connected yet
    storage.remove_unknown_topics(TOPICS)  # drops subscriptions and queued copies for topics that no longer exist
    try:
        asyncio.run(main(args.port))
    except KeyboardInterrupt:
        print("\nBroker stopped.")