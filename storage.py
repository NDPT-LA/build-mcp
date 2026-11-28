import sqlite3
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

DEFAULT_DB_PATH = Path(__file__).resolve().parent / ".build-mcp" / "history.sqlite3"


@dataclass
class Message:
    sender: str
    text: str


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

    def append(self, channel: str, sender: str, text: str) -> int:
        with closing(sqlite3.connect(self.db_path)) as db, db:
            # Reserve the next position and insert the message in the same write transaction.
            db.execute("BEGIN IMMEDIATE")
            position = db.execute(
                "SELECT COALESCE(MAX(position), 0) + 1 FROM messages WHERE channel = ?",
                (channel,),
            ).fetchone()[0]
            db.execute(
                "INSERT INTO messages (channel, position, sender, text) VALUES (?, ?, ?, ?)",
                (channel, position, sender, text),
            )
            return position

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
