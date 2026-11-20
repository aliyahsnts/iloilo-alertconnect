"""Store received announcements in a local SQLite inbox."""

import sqlite3

from shared.protocol import required_text


def open_inbox(path):
    connection = sqlite3.connect(path)
    connection.row_factory = sqlite3.Row
    try:
        connection.execute("""
            CREATE TABLE IF NOT EXISTS notifications (
                sequence INTEGER PRIMARY KEY,
                subscriber_id TEXT NOT NULL,
                message_id TEXT NOT NULL,
                topic TEXT NOT NULL,
                publisher TEXT NOT NULL,
                body TEXT NOT NULL,
                created_at TEXT NOT NULL,
                UNIQUE (subscriber_id, message_id)
            )
        """)
    except sqlite3.Error:
        connection.close()
        raise
    return connection


def save_notification(connection, subscriber_id, message):
    """Commit an announcement and return whether it is new to this inbox."""
    # After a lost ACK, the broker can resend the same event (Coulouris et al.,
    # 2012, §6.4). The unique key makes replay safe, even after a restart.
    with connection:
        cursor = connection.execute("""
            INSERT INTO notifications
                (subscriber_id, message_id, topic, publisher, body, created_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT (subscriber_id, message_id) DO NOTHING
        """, (
            subscriber_id,
            required_text(message, "message_id"),
            required_text(message, "topic"),
            required_text(message, "publisher"),
            required_text(message, "body", maximum=8000),
            required_text(message, "created_at"),
        ))
    return cursor.rowcount == 1


def get_notifications(connection, subscriber_id):
    return connection.execute("""
        SELECT created_at, topic, publisher, body
        FROM notifications
        WHERE subscriber_id = ?
        ORDER BY sequence
    """, (subscriber_id,)).fetchall()
