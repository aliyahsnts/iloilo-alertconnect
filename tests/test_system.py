"""Run with: python -m unittest discover -s tests -v"""

import asyncio
import tempfile
import unittest
from pathlib import Path

from broker import Broker
from protocol import MAX_FRAME_BYTES, decode, encode
from storage import Storage


class StorageTests(unittest.TestCase):
    def test_routing_durability_and_ack_ownership(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "test.db")
            store = Storage(path)
            try:
                store.subscribe("a", ["Brgy. Tabuc Suba"])
                store.subscribe("b", ["Brgy. Calaparan"])
                store.subscribe("c", ["Brgy. San Juan", "Brgy. Tabuc Suba"])
                message_id, count = store.publish("Brgy. Tabuc Suba", "City team", "Pickup at 9 AM")
                self.assertEqual(count, 2)
                self.assertEqual(store.pending("b"), [])
                self.assertEqual(store.pending("a")[0]["message_id"], message_id)
                store.acknowledge("a", message_id)
                self.assertEqual(store.pending("a"), [])
                self.assertEqual(store.pending("c")[0]["message_id"], message_id)
            finally:
                store.close()

            # Reopening simulates a broker restart, including saved subscriptions.
            store = Storage(path)
            try:
                self.assertEqual(store.pending("c")[0]["message_id"], message_id)
                store.subscribe("late", ["Brgy. Tabuc Suba"])
                self.assertEqual(store.pending("late"), [])
                _, count = store.publish("Brgy. Tabuc Suba", "Coordinator", "Second update")
                self.assertEqual(count, 3)
                _, count = store.publish("brgy. tabuc suba", "Coordinator", "Wrong case")
                self.assertEqual(count, 0)
            finally:
                store.close()


class BrokerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.broker = Broker(str(Path(self.directory.name) / "broker.db"))
        self.sessions = set()
        self.writers = []

        async def handle(reader, writer):
            task = asyncio.current_task()
            self.sessions.add(task)
            try:
                await self.broker.handle(reader, writer)
            finally:
                self.sessions.discard(task)

        self.server = await asyncio.start_server(handle, "127.0.0.1", 0, limit=MAX_FRAME_BYTES)
        self.port = self.server.sockets[0].getsockname()[1]

    async def asyncTearDown(self):
        self.server.close()
        await self.server.wait_closed()
        for writer in self.writers:
            writer.close()
        for task in list(self.sessions):
            task.cancel()
        await asyncio.gather(*self.sessions, return_exceptions=True)
        self.broker.storage.close()
        self.directory.cleanup()

    async def read(self, reader):
        return decode(await asyncio.wait_for(reader.readline(), timeout=2))

    async def connect(self, role, **fields):
        reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
        self.writers.append(writer)
        writer.write(encode({"type": "hello", "role": role, **fields}))
        await writer.drain()
        return reader, writer, await self.read(reader)

    async def test_delivery_reconnect_and_ack(self):
        sub, sub_writer, ready = await self.connect(
            "subscriber", subscriber_id="a", topics=["Brgy. Tabuc Suba"]
        )
        self.assertEqual(ready["type"], "ready")
        pub, pub_writer, _ = await self.connect("publisher", name="City team")
        pub_writer.write(encode({"type": "publish", "topic": "Brgy. Tabuc Suba",
                                 "body": "Relief pickup at 9 AM"}))
        accepted = await self.read(pub)
        delivered = await self.read(sub)
        self.assertEqual(accepted["recipients"], 1)
        self.assertEqual(delivered["message_id"], accepted["message_id"])

        # Lose the connection before ACK; the copy must remain for reconnect.
        sub_writer.close()
        await sub_writer.wait_closed()
        for _ in range(100):
            if "a" not in self.broker.active_subscribers:
                break
            await asyncio.sleep(0.01)
        sub, sub_writer, ready = await self.connect("subscriber", subscriber_id="a")
        self.assertEqual(ready["type"], "ready")
        replay = await self.read(sub)
        self.assertEqual(replay, delivered)
        sub_writer.write(encode({"type": "ack", "message_id": replay["message_id"]}))
        for _ in range(100):
            if not self.broker.storage.pending("a"):
                break
            await asyncio.sleep(0.01)
        self.assertEqual(self.broker.storage.pending("a"), [])

    async def test_duplicate_ids_and_invalid_commands_are_rejected(self):
        _, _, ready = await self.connect("subscriber", subscriber_id="a", topics=["One"])
        self.assertEqual(ready["type"], "ready")
        _, _, duplicate = await self.connect("subscriber", subscriber_id="a")
        self.assertEqual(duplicate["type"], "error")
        pub, writer, _ = await self.connect("publisher", name="Coordinator")
        writer.write(encode({"type": "ack", "message_id": "someone-elses-message"}))
        self.assertEqual((await self.read(pub))["type"], "error")

    async def test_two_publishers_route_to_matching_subscribers(self):
        sub, _, _ = await self.connect("subscriber", subscriber_id="a", topics=["One"])
        await self.connect("subscriber", subscriber_id="b", topics=["Two"])
        other, _, _ = await self.connect(
            "subscriber", subscriber_id="c", topics=["One", "Two"]
        )
        publishers = [await self.connect("publisher", name=name)
                      for name in ("City team", "Coordinator")]
        for index, (_, writer, _) in enumerate(publishers):
            writer.write(encode({"type": "publish", "topic": "One", "body": f"Update {index}"}))
        accepted = await asyncio.gather(*(self.read(reader) for reader, _, _ in publishers))
        self.assertEqual([item["recipients"] for item in accepted], [2, 2])
        first = [await self.read(sub), await self.read(sub)]
        third = [await self.read(other), await self.read(other)]
        self.assertEqual({item["message_id"] for item in first},
                         {item["message_id"] for item in third})
        self.assertEqual({item["publisher"] for item in first}, {"City team", "Coordinator"})
        self.assertEqual(self.broker.storage.pending("b"), [])

    async def test_bad_json_and_oversized_frames(self):
        for frame in (b"not-json\n", b"x" * (MAX_FRAME_BYTES + 1) + b"\n"):
            reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
            self.writers.append(writer)
            writer.write(frame)
            await writer.drain()
            self.assertEqual((await self.read(reader))["type"], "error")


if __name__ == "__main__":
    unittest.main()
