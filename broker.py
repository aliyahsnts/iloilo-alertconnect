"""Concurrent TCP broker. Run this before starting publishers/subscribers."""

import argparse
import asyncio
import contextlib
import logging

from protocol import DEFAULT_HOST, DEFAULT_PORT, MAX_FRAME_BYTES, decode, encode, required_text
from storage import Storage


class Broker:
    def __init__(self, database):
        self.storage = Storage(database)
        self.active_subscribers = set()

    async def send(self, writer, message):
        writer.write(encode(message))
        await writer.drain()

    async def deliver(self, subscriber_id, writer):
        # Keep a small window of unacknowledged deliveries. Reconnect clears
        # this in-memory set, allowing durable messages to be delivered again.
        sent = set()
        while True:
            queued = self.storage.pending(subscriber_id)
            sent.intersection_update(item["message_id"] for item in queued)
            for item in queued:
                if item["message_id"] not in sent:
                    await self.send(writer, {"type": "message", **item})
                    sent.add(item["message_id"])
            await asyncio.sleep(0.1)

    async def handle(self, reader, writer):
        subscriber_id = None
        delivery = None
        try:
            # Each connection declares its role before sending other commands.
            hello = decode(await asyncio.wait_for(reader.readline(), timeout=15))
            if hello.get("type") != "hello":
                raise ValueError("First message must be hello")
            role = hello.get("role")
            if role == "subscriber":
                identity = required_text(hello, "subscriber_id")
                topics = hello.get("topics", [])
                if not isinstance(topics, list) or len(topics) > 100:
                    raise ValueError("topics must be a list of at most 100 topic names")
                topics = [required_text({"topic": topic}, "topic") for topic in topics]
                if identity in self.active_subscribers:
                    raise ValueError("This subscriber ID already has an active connection")
                self.storage.subscribe(identity, topics)
                subscriber_id = identity
                self.active_subscribers.add(identity)
            elif role == "publisher":
                identity = required_text(hello, "name")
            else:
                raise ValueError("role must be publisher or subscriber")
            await self.send(writer, {"type": "ready"})
            if subscriber_id is not None:
                delivery = asyncio.create_task(self.deliver(subscriber_id, writer))
                # A failed delivery closes the socket so the reader also stops.
                delivery.add_done_callback(lambda task: writer.close())

            while frame := await reader.readline():
                message = decode(frame)
                if role == "publisher" and message.get("type") == "publish":
                    topic = required_text(message, "topic")
                    body = required_text(message, "body", maximum=8000)
                    message_id, recipients = self.storage.publish(topic, identity, body)
                    await self.send(writer, {"type": "accepted", "message_id": message_id,
                                             "recipients": recipients})
                elif role == "subscriber" and message.get("type") == "ack":
                    message_id = required_text(message, "message_id")
                    self.storage.acknowledge(subscriber_id, message_id)
                else:
                    raise ValueError("Command is not allowed for this connection role")
        except (ValueError, UnicodeError, asyncio.TimeoutError) as error:
            with contextlib.suppress(ConnectionError):
                await self.send(writer, {"type": "error", "detail": str(error)})
        except ConnectionError:
            pass
        except Exception:
            logging.exception("Client session failed")
        finally:
            if delivery is not None:
                delivery.cancel()
                with contextlib.suppress(asyncio.CancelledError, ConnectionError, ValueError):
                    await delivery
            if subscriber_id is not None:
                self.active_subscribers.discard(subscriber_id)
            writer.close()
            with contextlib.suppress(ConnectionError):
                await writer.wait_closed()


async def run(args):
    broker = Broker(args.database)
    try:
        server = await asyncio.start_server(
            broker.handle, args.host, args.port, limit=MAX_FRAME_BYTES
        )
        print(f"Broker listening on {args.host}:{args.port}; database: {args.database}", flush=True)
        async with server:
            await server.serve_forever()
    finally:
        # asyncio.run cancels client tasks on shutdown; close storage afterwards.
        clients = [task for task in asyncio.all_tasks() if task is not asyncio.current_task()]
        for task in clients:
            task.cancel()
        await asyncio.gather(*clients, return_exceptions=True)
        broker.storage.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default=DEFAULT_HOST)
    parser.add_argument("--port", type=int, default=DEFAULT_PORT)
    parser.add_argument("--database", default="relief.db")
    try:
        asyncio.run(run(parser.parse_args()))
    except KeyboardInterrupt:
        print("\nBroker stopped.")
