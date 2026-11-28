import sqlite3
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from time import time
from uuid import uuid4

DEFAULT_DB_PATH = Path(__file__).resolve().parent / ".build-mcp" / "history.sqlite3"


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
    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path.expanduser()
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.db_path)) as db:
            db.execute(
                """
                CREATE TABLE IF NOT EXISTS messages (
                    channel TEXT NOT NULL,
                    position INTEGER NOT NULL CHECK (position > 0),
                    sender TEXT NOT NULL,
                    text TEXT NOT NULL,
                    PRIMARY KEY (channel, position)
                ) WITHOUT ROWID
                """
            )

            db.execute(
                """
                CREATE TABLE IF NOT EXISTS notification_outbox (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    channel TEXT NOT NULL,
                    position INTEGER NOT NULL CHECK (position > 0),
                    available_at REAL NOT NULL DEFAULT 0,
                    claim_token TEXT,
                    UNIQUE (channel, position)
                )
                """
            )
            db.execute(
                "CREATE INDEX IF NOT EXISTS outbox_ready ON notification_outbox (available_at, id)"
            )

            db.execute(
                """
                CREATE TABLE IF NOT EXISTS message_requests (
                    channel TEXT NOT NULL,
                    sender TEXT NOT NULL,
                    request_id TEXT NOT NULL,
                    position INTEGER NOT NULL,
                    PRIMARY KEY (channel, sender, request_id)
                ) WITHOUT ROWID
                """
            )

    def append(
        self, channel: str, sender: str, text: str, *,
        request_id: str | None = None, notify_via_redis: bool = False,
    ) -> MessageWrite:
        with closing(sqlite3.connect(self.db_path)) as db, db:
            # Reserve the next position and insert the message in the same write transaction.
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
        with closing(sqlite3.connect(self.db_path)) as db:
            pending = db.execute(
                """
                SELECT id, channel FROM notification_outbox
                WHERE available_at <= ? ORDER BY available_at, id LIMIT 1
                """,
                (time(),),
            ).fetchone()
            if pending is None:
                return None

            entry_id, channel = pending
            claim_token = uuid4().hex
            now = time()
            with db:
                # The conditional UPDATE lets only one server claim this entry.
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
        with closing(sqlite3.connect(self.db_path)) as db, db:
            db.execute(
                "DELETE FROM notification_outbox WHERE id = ? AND claim_token = ?",
                (entry.id, entry.claim_token),
            )

    def retry_notification(self, entry: OutboxEntry, delay: float) -> None:
        with closing(sqlite3.connect(self.db_path)) as db, db:
            db.execute(
                """
                UPDATE notification_outbox SET claim_token = NULL, available_at = ?
                WHERE id = ? AND claim_token = ?
                """,
                (time() + delay, entry.id, entry.claim_token),
            )

    def read(self, channel: str, after: int, limit: int | None) -> list[Message]:
        with closing(sqlite3.connect(self.db_path)) as db:
            rows = db.execute(
                """
                SELECT sender, text FROM messages
                WHERE channel = ? AND position > ?
                ORDER BY position
                LIMIT ?
                """,
                (channel, after, -1 if limit is None else limit),
            )
            return [Message(sender, text) for sender, text in rows]

    def last_position(self, channel: str) -> int:
        with closing(sqlite3.connect(self.db_path)) as db:
            return db.execute(
                "SELECT COALESCE(MAX(position), 0) FROM messages WHERE channel = ?",
                (channel,),
            ).fetchone()[0]
