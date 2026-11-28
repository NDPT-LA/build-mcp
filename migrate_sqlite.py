import argparse
import json
import os
import sqlite3
from contextlib import closing
from pathlib import Path
from time import time

from database import DEFAULT_DB_PATH, POSTGRES_ENV, Database

# Fixed table names and column order serve both older SQLite files and PostgreSQL.
TABLE_COLUMNS = (
    ("messages", ("channel", "position", "sender", "text")),
    ("message_requests", ("channel", "sender", "request_id", "position")),
    ("workflow_runs", ("id", "channel", "task", "plan", "started", "lease_owner", "lease_until", "last_error")),
    ("access_credentials", ("id", "token_digest", "name", "kind", "expires_at")),
    ("channel_grants", ("credential_id", "channel", "permissions")),
    ("notification_outbox", ("id", "channel", "position", "available_at", "claim_token")),
)
RESET_ON_IMPORT = {
    "workflow_runs": {"lease_owner": None, "lease_until": 0},
    "notification_outbox": {"available_at": 0, "claim_token": None},
}


def migrate(sqlite_path: Path, target: Database) -> dict[str, int]:
    if not target.postgres:
        raise ValueError("Migration requires a PostgreSQL destination.")

    source_uri = sqlite_path.expanduser().resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(source_uri, uri=True)) as source, target.connection() as destination:
        source.execute("BEGIN")
        present = {row[0] for row in source.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        if "messages" not in present:
            raise ValueError("The SQLite source has no Build MCP messages table.")
        if "workflow_runs" in present and source.execute(
            "SELECT 1 FROM workflow_runs WHERE lease_until > ? LIMIT 1", (time(),)
        ).fetchone():
            raise ValueError("Stop the SQLite workflows and wait for their leases before migrating.")

        table_names = ", ".join(table for table, _ in TABLE_COLUMNS)
        destination.execute(f"LOCK TABLE {table_names} IN SHARE ROW EXCLUSIVE MODE")
        for table, _ in TABLE_COLUMNS:
            if destination.execute(f"SELECT 1 FROM {table} LIMIT 1").fetchone():
                raise ValueError("PostgreSQL already contains Build MCP data. Use an empty database.")

        counts = dict.fromkeys((table for table, _ in TABLE_COLUMNS), 0)
        with destination.raw.cursor() as writer:
            for table, columns in TABLE_COLUMNS:
                if table not in present:
                    continue
                names = ", ".join(columns)
                parameters = ", ".join(["%s"] * len(columns))
                resets = RESET_ON_IMPORT.get(table, {})
                rows = source.execute(f"SELECT {names} FROM {table}")
                while batch := rows.fetchmany(500):
                    values = [
                        tuple(resets.get(column, value) for column, value in zip(columns, row))
                        for row in batch
                    ]
                    writer.executemany(f"INSERT INTO {table} ({names}) VALUES ({parameters})", values)
                    counts[table] += len(batch)

        destination.execute("""
            SELECT setval(pg_get_serial_sequence('notification_outbox', 'id'),
                          COALESCE(MAX(id), 0) + 1, false)
            FROM notification_outbox
            """)
        return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Copy a Build MCP SQLite snapshot to PostgreSQL.")
    parser.add_argument("--sqlite", type=Path, default=DEFAULT_DB_PATH)
    parser.add_argument("--postgres-dsn", default=os.getenv(POSTGRES_ENV))
    args = parser.parse_args()
    if not args.postgres_dsn:
        parser.error(f"Set {POSTGRES_ENV} or pass --postgres-dsn.")
    try:
        with closing(Database(postgres_dsn=args.postgres_dsn)) as target:
            counts = migrate(args.sqlite, target)
    except (ValueError, sqlite3.Error) as error:
        parser.exit(1, f"{error}\n")
    print(json.dumps(counts, indent=2))


if __name__ == "__main__":
    main()
