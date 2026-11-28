from dataclasses import dataclass
from pathlib import Path
from time import time
from uuid import uuid4

from database import Database, as_database


@dataclass
class Message:
    sender: str
    text: str


class RequestConflict(ValueError):
    """A request ID was reused with different message content."""


@dataclass(frozen=True)
class MessageWrite:
    position: int
    created: bool


@dataclass(frozen=True)
class OutboxEntry:
    id: int
    channel: str
    claim_token: str


class MessageStore:
    def __init__(self, source: Database | Path) -> None:
        self.database = as_database(source)

    def append(
        self, channel: str, sender: str, text: str, *,
        request_id: str | None = None, notify_via_redis: bool = False,
    ) -> MessageWrite:
        with self.database.connection() as db:
            # Reserve the next position and insert the message in the same write transaction.
            if db.postgres:
                db.execute("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))", (channel,))
            else:
                db.execute("BEGIN IMMEDIATE")
            if request_id is not None:
                saved = db.execute(
                    """
                    SELECT r.position, m.text
                    FROM message_requests AS r
                    JOIN messages AS m ON m.channel = r.channel AND m.position = r.position
                    WHERE r.channel = ? AND r.sender = ? AND r.request_id = ?
                    """,
                    (channel, sender, request_id),
                ).fetchone()
                if saved is not None:
                    position, original_text = saved
                    if text != original_text:
                        raise RequestConflict("request_id already used with different message text.")
                    return MessageWrite(position, created=False)

            position = db.execute(
                "SELECT COALESCE(MAX(position), 0) + 1 FROM messages WHERE channel = ?",
                (channel,),
            ).fetchone()[0]
            db.execute(
                "INSERT INTO messages (channel, position, sender, text) VALUES (?, ?, ?, ?)",
                (channel, position, sender, text),
            )
            if request_id is not None:
                db.execute(
                    "INSERT INTO message_requests (channel, sender, request_id, position) VALUES (?, ?, ?, ?)",
                    (channel, sender, request_id, position),
                )
            if notify_via_redis:
                db.execute(
                    "INSERT INTO notification_outbox (channel, position) VALUES (?, ?)",
                    (channel, position),
                )
            return MessageWrite(position, created=True)

    def claim_notification(self, lease_seconds: float) -> OutboxEntry | None:
        with self.database.connection() as db:
            now = db.server_time() if db.postgres else time()
            selection = """
                SELECT id, channel FROM notification_outbox
                WHERE available_at <= ? ORDER BY available_at, id LIMIT 1
                """
            if db.postgres:
                selection += " FOR UPDATE SKIP LOCKED"
            pending = db.execute(selection, (now,)).fetchone()
            if pending is None:
                return None

            entry_id, channel = pending
            claim_token = uuid4().hex
            now = db.server_time() if db.postgres else time()
            # The conditional UPDATE also protects SQLite, which has no row locking.
            claimed = db.execute(
                """
                UPDATE notification_outbox SET claim_token = ?, available_at = ?
                WHERE id = ? AND available_at <= ?
                """,
                (claim_token, now + lease_seconds, entry_id, now),
            ).rowcount
            if claimed:
                return OutboxEntry(entry_id, channel, claim_token)
            return None

    def acknowledge_notification(self, entry: OutboxEntry) -> None:
        with self.database.connection() as db:
            db.execute(
                "DELETE FROM notification_outbox WHERE id = ? AND claim_token = ?",
                (entry.id, entry.claim_token),
            )

    def retry_notification(self, entry: OutboxEntry, delay: float) -> None:
        with self.database.connection() as db:
            now = db.server_time() if db.postgres else time()
            db.execute(
                """
                UPDATE notification_outbox SET claim_token = NULL, available_at = ?
                WHERE id = ? AND claim_token = ?
                """,
                (now + delay, entry.id, entry.claim_token),
            )

    def read(self, channel: str, after: int, limit: int | None) -> list[Message]:
        with self.database.connection() as db:
            query = """
                SELECT sender, text FROM messages
                WHERE channel = ? AND position > ?
                ORDER BY position
                """
            arguments = (channel, after)
            if limit is not None:
                query += " LIMIT ?"
                arguments = (*arguments, limit)
            rows = db.execute(query, arguments)
            return [Message(sender, text) for sender, text in rows]

    def last_position(self, channel: str) -> int:
        with self.database.connection() as db:
            return db.execute(
                "SELECT COALESCE(MAX(position), 0) FROM messages WHERE channel = ?",
                (channel,),
            ).fetchone()[0]
