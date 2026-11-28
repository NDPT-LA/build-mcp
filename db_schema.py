# DDL for both backends. Database-specific options stay in Database.
TABLES = (
    """
    CREATE TABLE IF NOT EXISTS messages (
        channel TEXT NOT NULL,
        position BIGINT NOT NULL CHECK (position > 0),
        sender TEXT NOT NULL,
        text TEXT NOT NULL,
        PRIMARY KEY (channel, position)
    ){rowid_option}
    """,
    """
    CREATE TABLE IF NOT EXISTS notification_outbox (
        id {outbox_identity},
        channel TEXT NOT NULL,
        position BIGINT NOT NULL CHECK (position > 0),
        available_at DOUBLE PRECISION NOT NULL DEFAULT 0,
        claim_token TEXT,
        UNIQUE (channel, position)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS message_requests (
        channel TEXT NOT NULL,
        sender TEXT NOT NULL,
        request_id TEXT NOT NULL,
        position BIGINT NOT NULL,
        PRIMARY KEY (channel, sender, request_id)
    ){rowid_option}
    """,
    """
    CREATE TABLE IF NOT EXISTS access_credentials (
        id TEXT PRIMARY KEY,
        token_digest TEXT NOT NULL UNIQUE,
        name TEXT NOT NULL,
        kind TEXT NOT NULL CHECK (kind IN ('user', 'agent')),
        expires_at DOUBLE PRECISION
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS channel_grants (
        credential_id TEXT NOT NULL REFERENCES access_credentials(id) ON DELETE CASCADE,
        channel TEXT NOT NULL,
        permissions INTEGER NOT NULL CHECK (permissions BETWEEN 1 AND 7),
        PRIMARY KEY (credential_id, channel)
    ){rowid_option}
    """,
    """
    CREATE TABLE IF NOT EXISTS workflow_runs (
        id TEXT PRIMARY KEY,
        channel TEXT NOT NULL UNIQUE,
        task TEXT NOT NULL,
        plan TEXT NOT NULL,
        started INTEGER NOT NULL DEFAULT 0,
        lease_owner TEXT,
        lease_until DOUBLE PRECISION NOT NULL DEFAULT 0,
        last_error TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS outbox_ready ON notification_outbox (available_at, id)",
)
