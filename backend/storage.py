# storage.py
# - the broker's SQLite storage: subscriptions and a durable queue for each subscriber. only the broker writes to it. the web dashboard can open it read-only to show what's inside

import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path

DEFAULT_DB_PATH = Path(__file__).resolve().parent.parent / "database" / "broker.db"

class Storage:
    # the broker opens this read-write. other programs (the web dashboard) can open it
    # with read_only=True to look at queues and subscriptions without changing anything.
    def __init__(self, path=DEFAULT_DB_PATH, *, read_only=False):
        if read_only:
            # mode=ro fails if the broker hasn't created the file yet (sqlite3.OperationalError)
            self.db = sqlite3.connect(Path(path).as_uri() + "?mode=ro", uri=True)
            self.db.row_factory = sqlite3.Row
            return
        # only the broker's event-loop thread uses a read-write connection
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
            -- every accepted publication, so the dashboard can also show alerts from terminal publishers
            CREATE TABLE IF NOT EXISTS publications (
                message_id TEXT PRIMARY KEY,
                publisher TEXT NOT NULL,
                topic TEXT NOT NULL,
                body TEXT NOT NULL,
                created_at TEXT NOT NULL,
                recipients INTEGER NOT NULL,  -- copies queued, one per subscriber of the topic
                sent INTEGER                  -- subscribers that were online and got it right away
            );
            -- which subscribers are connected, so the dashboard can show terminal subscribers
            CREATE TABLE IF NOT EXISTS presence (
                subscriber_id TEXT PRIMARY KEY,
                online INTEGER NOT NULL,
                last_seen TEXT NOT NULL
            );
        """)

    # remove_unknown_topics - delete subscriptions and queued copies for topics that no longer exist
    def remove_unknown_topics(self, valid_topics):
        marks = ",".join("?" * len(valid_topics))
        with self.db:
            for table in ("subscriptions", "pending"):
                self.db.execute(f"DELETE FROM {table} WHERE topic NOT IN ({marks})",
                                tuple(valid_topics))

    # subscribe - add topics for a subscriber.
    # with initialize=True the topics are only added on its very first connection.
    def subscribe(self, subscriber_id, topics, *, initialize=False):
        with self.db:
            if initialize:
                # remember the defaults were applied, so an empty list stays empty after reconnecting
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

    # unsubscribe - stop matching future alerts. copies already queued still need an ACK
    def unsubscribe(self, subscriber_id, topic):
        with self.db:
            self.db.execute(
                "DELETE FROM subscriptions WHERE subscriber_id = ? AND topic = ?",
                (subscriber_id, topic),
            )

    # publish - queue a copy for every subscriber of the exact topic, before the publish is confirmed
    def publish(self, topic, publisher, body):
        message_id = str(uuid.uuid4())
        created_at = datetime.now(timezone.utc).isoformat()
        with self.db:
            cursor = self.db.execute("""
                INSERT INTO pending
                    (subscriber_id, message_id, topic, publisher, body, created_at)
                SELECT subscriber_id, ?, topic, ?, ?, ?
                FROM subscriptions WHERE topic = ?
            """, (message_id, publisher, body, created_at, topic))
            self.db.execute(
                "INSERT INTO publications (message_id, publisher, topic, body, created_at, recipients) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (message_id, publisher, topic, body, created_at, cursor.rowcount),
            )
        return message_id, cursor.rowcount

    # record_sent - save how many subscribers got a publication right away
    def record_sent(self, message_id, sent):
        with self.db:
            self.db.execute("UPDATE publications SET sent = ? WHERE message_id = ?",
                            (sent, message_id))

    # recent_publications - newest publications first. `after` only returns rows added after that position
    def recent_publications(self, limit=40, after=0):
        rows = self.db.execute("""
            SELECT rowid AS position, message_id, publisher, topic, body, created_at, recipients, sent
            FROM publications WHERE rowid > ? ORDER BY rowid DESC LIMIT ?
        """, (after, limit)).fetchall()
        return [dict(row) for row in rows]

    # set_online - mark a subscriber as connected or disconnected
    def set_online(self, subscriber_id, online):
        with self.db:
            self.db.execute(
                "INSERT INTO presence VALUES (?, ?, ?) ON CONFLICT (subscriber_id) "
                "DO UPDATE SET online = excluded.online, last_seen = excluded.last_seen",
                (subscriber_id, int(online), datetime.now(timezone.utc).isoformat()),
            )

    # reset_presence - the broker just started, so nobody is connected yet
    def reset_presence(self):
        with self.db:
            self.db.execute("UPDATE presence SET online = 0")

    # presence - subscriber_id -> {"online": bool, "last_seen": ISO time}
    def presence(self):
        return {row["subscriber_id"]: {"online": bool(row["online"]), "last_seen": row["last_seen"]}
                for row in self.db.execute("SELECT * FROM presence")}

    # pending - the messages still waiting for this subscriber's ACK, oldest first
    def pending(self, subscriber_id, limit=50):
        rows = self.db.execute("""
            SELECT message_id, topic, publisher, body, created_at
            FROM pending WHERE subscriber_id = ? ORDER BY sequence LIMIT ?
        """, (subscriber_id, limit)).fetchall()
        return [dict(row) for row in rows]

    # queued_counts - subscriber_id -> how many messages are waiting for its ACK
    def queued_counts(self):
        return {row[0]: row[1] for row in self.db.execute(
            "SELECT subscriber_id, COUNT(*) FROM pending GROUP BY subscriber_id")}

    # subscriptions - every (topic, subscriber_id) pair, i.e. the broker's routing table
    def subscriptions(self):
        return [tuple(row) for row in self.db.execute(
            "SELECT topic, subscriber_id FROM subscriptions")]

    # topics_for - the topics this subscriber is subscribed to right now
    def topics_for(self, subscriber_id):
        return [row[0] for row in self.db.execute(
            "SELECT topic FROM subscriptions WHERE subscriber_id = ? ORDER BY rowid",
            (subscriber_id,))]

    # count_pending - how many messages are waiting for this subscriber
    def count_pending(self, subscriber_id):
        return self.db.execute(
            "SELECT COUNT(*) FROM pending WHERE subscriber_id = ?", (subscriber_id,)
        ).fetchone()[0]

    # acknowledge - an ACK only removes the copy that belongs to this subscriber
    def acknowledge(self, subscriber_id, message_id):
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