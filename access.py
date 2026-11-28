import argparse
import json
import sqlite3
from contextlib import closing
from dataclasses import dataclass, field
from enum import IntFlag
from hashlib import sha256
from pathlib import Path
from secrets import token_urlsafe
from time import time
from uuid import uuid4

from storage import DEFAULT_DB_PATH


class Permission(IntFlag):
    READ = 1
    POST = 2
    WATCH = 4


class AccessDenied(RuntimeError):
    pass


@dataclass(frozen=True)
class Credential:
    id: str
    token: str = field(repr=False)


def token_digest(token: str) -> str:
    return sha256(token.encode("utf-8")).hexdigest()


class AccessStore:
    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path.expanduser()
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.db_path)) as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS access_credentials (
                    id TEXT PRIMARY KEY,
                    token_digest TEXT NOT NULL UNIQUE,
                    name TEXT NOT NULL,
                    kind TEXT NOT NULL CHECK (kind IN ('user', 'agent')),
                    expires_at REAL
                );
                CREATE TABLE IF NOT EXISTS channel_grants (
                    credential_id TEXT NOT NULL REFERENCES access_credentials(id) ON DELETE CASCADE,
                    channel TEXT NOT NULL,
                    permissions INTEGER NOT NULL CHECK (permissions BETWEEN 1 AND 7),
                    PRIMARY KEY (credential_id, channel)
                ) WITHOUT ROWID;
                """)

    def issue(self, name: str, kind: str, *, ttl_seconds: int | None = None) -> Credential:
        if not name.strip():
            raise ValueError("Credential name must be non-empty.")
        credential = Credential(uuid4().hex, token_urlsafe(32))
        expires_at = None if ttl_seconds is None else time() + ttl_seconds
        with closing(sqlite3.connect(self.db_path)) as db, db:
            db.execute(
                "INSERT INTO access_credentials VALUES (?, ?, ?, ?, ?)",
                (credential.id, token_digest(credential.token), name, kind, expires_at),
            )
        return credential

    def grant(self, credential_id: str, channel: str, permissions: Permission) -> None:
        if not channel.strip():
            raise ValueError("Channel must be non-empty.")
        with closing(sqlite3.connect(self.db_path)) as db, db:
            db.execute("PRAGMA foreign_keys = ON")
            try:
                db.execute("""
                    INSERT INTO channel_grants (credential_id, channel, permissions) VALUES (?, ?, ?)
                    ON CONFLICT (credential_id, channel) DO UPDATE SET
                        permissions = channel_grants.permissions | excluded.permissions
                    """, (credential_id, channel, int(permissions)))
            except sqlite3.IntegrityError as error:
                raise ValueError("Invalid credential ID or permissions.") from error

    def revoke_channel(self, credential_id: str, channel: str) -> None:
        with closing(sqlite3.connect(self.db_path)) as db, db:
            db.execute(
                "DELETE FROM channel_grants WHERE credential_id = ? AND channel = ?",
                (credential_id, channel),
            )

    def revoke_token(self, credential_id: str) -> None:
        with closing(sqlite3.connect(self.db_path)) as db, db:
            db.execute("PRAGMA foreign_keys = ON")
            db.execute("DELETE FROM access_credentials WHERE id = ?", (credential_id,))

    def require(
        self, digest: str | None, channel: str | None = None, permissions: Permission = Permission(0)
    ) -> str:
        if digest is None:
            raise AccessDenied("A valid Build MCP token is required.")
        with closing(sqlite3.connect(self.db_path)) as db:
            row = db.execute("""
                SELECT c.name, COALESCE(g.permissions, 0)
                FROM access_credentials AS c
                LEFT JOIN channel_grants AS g ON g.credential_id = c.id AND g.channel = ?
                WHERE c.token_digest = ? AND (c.expires_at IS NULL OR c.expires_at > ?)
                """, (channel, digest, time())).fetchone()
        if row is None:
            raise AccessDenied("A valid Build MCP token is required.")
        name, granted = row
        if granted & permissions != permissions:
            raise AccessDenied("Permission denied for this channel.")
        return name


def main() -> None:
    parser = argparse.ArgumentParser(description="Manage local channel credentials.")
    parser.add_argument("--db", type=Path, default=DEFAULT_DB_PATH)
    commands = parser.add_subparsers(dest="command", required=True)

    issue = commands.add_parser("issue", help="Issue a token with no channel grants.")
    issue.add_argument("name")
    issue.add_argument("--kind", choices=("user", "agent"), required=True)

    permissions = {permission.name.lower(): permission for permission in Permission}
    grant = commands.add_parser("grant")
    grant.add_argument("credential_id")
    grant.add_argument("channel")
    grant.add_argument("permissions", nargs="+", choices=permissions)

    revoke = commands.add_parser("revoke-channel")
    revoke.add_argument("credential_id")
    revoke.add_argument("channel")

    revoke_token = commands.add_parser("revoke-token")
    revoke_token.add_argument("credential_id")

    args = parser.parse_args()
    store = AccessStore(args.db)
    try:
        if args.command == "issue":
            credential = store.issue(args.name, args.kind)
            print(json.dumps({"credential_id": credential.id, "token": credential.token}))
        elif args.command == "grant":
            granted = Permission(0)
            for name in args.permissions:
                granted |= permissions[name]
            store.grant(args.credential_id, args.channel, granted)
        elif args.command == "revoke-channel":
            store.revoke_channel(args.credential_id, args.channel)
        else:
            store.revoke_token(args.credential_id)
    except ValueError as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
