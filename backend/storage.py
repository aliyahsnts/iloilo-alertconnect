"""Durable subscriptions and per-subscriber queues, owned by the broker."""

import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path

DEFAULT_DB_PATH = Path(__file__).resolve().parent.parent / "database" / "broker.db"


class Storage:
    def __init__(self, path=DEFAULT_DB_PATH, *, read_only=False):
        """The broker opens this read-write. Other programs (the web dashboard) may open it
        read_only=True to display queues and subscriptions without changing anything."""
        if read_only:
            # mode=ro fails if the broker has not created the file yet (sqlite3.OperationalError)
            self.db = sqlite3.connect(Path(path).as_uri() + "?mode=ro", uri=True)
            self.db.row_factory = sqlite3.Row
            return
        # Only the broker's event-loop thread accesses a read-write connection.
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA foreign_keys = ON")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS subscriptions (
                subscriber_id TEXT NOT NULL,
                topic TEXT NOT NULL,
                PRIMARY KEY (subscriber_id, topic)
            );
            CREATE TABLE IF NOT EXISTS initialized_subscriptions (
                subscriber_id TEXT PRIMARY KEY NOT NULL
            );
            CREATE TABLE IF NOT EXISTS pending (
                sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                subscriber_id TEXT NOT NULL,
                message_id TEXT NOT NULL,
                topic TEXT NOT NULL,
                publisher TEXT NOT NULL,
                body TEXT NOT NULL,
                created_at TEXT NOT NULL,
                UNIQUE (subscriber_id, message_id)
            );
            CREATE INDEX IF NOT EXISTS pending_subscriber
                ON pending(subscriber_id, sequence);
        """)

    def remove_unknown_topics(self, valid_topics):
        """Delete subscriptions and queued copies for topics that no longer exist."""
        marks = ",".join("?" * len(valid_topics))
        with self.db:
            for table in ("subscriptions", "pending"):
                self.db.execute(f"DELETE FROM {table} WHERE topic NOT IN ({marks})",
                                tuple(valid_topics))

    def subscribe(self, subscriber_id, topics, *, initialize=False):
        with self.db:
            if initialize:
                # Record that the defaults were applied so an empty list survives reconnecting.
                cursor = self.db.execute(
                    "INSERT OR IGNORE INTO initialized_subscriptions VALUES (?)",
                    (subscriber_id,),
                )
                if cursor.rowcount == 0:
                    return
            self.db.executemany(
                "INSERT OR IGNORE INTO subscriptions VALUES (?, ?)",
                [(subscriber_id, topic) for topic in topics],
            )

    def unsubscribe(self, subscriber_id, topic):
        # Stop matching future alerts. Copies already queued still need an ACK.
        with self.db:
            self.db.execute(
                "DELETE FROM subscriptions WHERE subscriber_id = ? AND topic = ?",
                (subscriber_id, topic),
            )

    def publish(self, topic, publisher, body):
        message_id = str(uuid.uuid4())
        created_at = datetime.now(timezone.utc).isoformat()
        # Match the exact topic and queue each recipient before confirming the publish.
        with self.db:
            cursor = self.db.execute("""
                INSERT INTO pending
                    (subscriber_id, message_id, topic, publisher, body, created_at)
                SELECT subscriber_id, ?, topic, ?, ?, ?
                FROM subscriptions WHERE topic = ?
            """, (message_id, publisher, body, created_at, topic))
        return message_id, cursor.rowcount

    def pending(self, subscriber_id, limit=50):
        rows = self.db.execute("""
            SELECT message_id, topic, publisher, body, created_at
            FROM pending WHERE subscriber_id = ? ORDER BY sequence LIMIT ?
        """, (subscriber_id, limit)).fetchall()
        return [dict(row) for row in rows]

    def queued_counts(self):
        """subscriber_id -> number of messages waiting for that subscriber's ACK."""
        return {row[0]: row[1] for row in self.db.execute(
            "SELECT subscriber_id, COUNT(*) FROM pending GROUP BY subscriber_id")}

    def subscriptions(self):
        """Every (topic, subscriber_id) pair: the broker's routing table."""
        return [tuple(row) for row in self.db.execute(
            "SELECT topic, subscriber_id FROM subscriptions")]

    def count_pending(self, subscriber_id):
        return self.db.execute(
            "SELECT COUNT(*) FROM pending WHERE subscriber_id = ?", (subscriber_id,)
        ).fetchone()[0]

    def acknowledge(self, subscriber_id, message_id):
        # An ACK can only remove the copy belonging to this subscriber.
        with self.db:
            self.db.execute(
                "DELETE FROM pending WHERE subscriber_id = ? AND message_id = ?",
                (subscriber_id, message_id),
            )

    def close(self):
        self.db.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()