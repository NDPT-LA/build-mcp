import asyncio
import os
import socket
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import uuid4

import psycopg
from mcp.client.subscriptions import ResourceUpdated
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from redis.asyncio import Redis

from access import AccessStore, Permission, token_digest
from agent import call_tool, connect_mcp
from channel_resource import channel_uri
from database import Database
from migrate_sqlite import migrate
from redis_bus import LEASE_SECONDS
from runs import RunStore, load_plan
from storage import MessageStore, MessageWrite
from workflow import DEFAULT_PLAN, start_server

TEST_DSN = os.getenv("BUILD_MCP_TEST_POSTGRES_DSN")
TEST_REDIS_URL = os.getenv("BUILD_MCP_TEST_REDIS_URL")


@unittest.skipUnless(TEST_DSN, "Set BUILD_MCP_TEST_POSTGRES_DSN for PostgreSQL integration tests.")
class PostgreSQLTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        admin = self.enterContext(psycopg.connect(TEST_DSN, autocommit=True))
        schema = sql.Identifier(f"build_mcp_test_{uuid4().hex}")
        admin.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        self.addCleanup(admin.execute, sql.SQL("DROP SCHEMA {} CASCADE").format(schema))
        options = conninfo_to_dict(TEST_DSN).get("options", "")
        self.dsn = make_conninfo(TEST_DSN, options=f"{options} -c search_path={schema.as_string()}")
        self.database = self.enterContext(closing(Database(postgres_dsn=self.dsn)))
        self.messages = MessageStore(self.database)
        self.sqlite_path = Path(self.enterContext(TemporaryDirectory())) / "history.sqlite3"

    def test_migration_preserves_history_permissions_checkpoints_and_pending_outbox(self):
        source_runs = RunStore(self.sqlite_path)
        source_messages = MessageStore(self.sqlite_path)
        source_access = AccessStore(self.sqlite_path)
        run = source_runs.create("Đề bài", load_plan(DEFAULT_PLAN))
        with patch("runs.time", return_value=100):
            source_runs.claim(run.id)
        credential = source_access.issue("writer", "agent")
        source_access.grant(credential.id, run.channel, Permission.READ | Permission.WATCH)
        source_messages.append(
            run.channel, "user", run.task, request_id=run.request_id("user"), notify_via_redis=True
        )
        source_messages.append(
            run.channel, "writer", "Phản hồi", request_id=run.request_id("writer"),
            notify_via_redis=True,
        )
        previous_claim = source_messages.claim_notification(60)

        self.assertEqual(migrate(self.sqlite_path, self.database), {
            "messages": 2, "message_requests": 2, "workflow_runs": 1,
            "access_credentials": 1, "channel_grants": 1, "notification_outbox": 2,
        })
        self.assertEqual(self.messages.read(run.channel, 0, None),
                         source_messages.read(run.channel, 0, None))
        runs = RunStore(self.database)
        self.assertEqual(runs.get(run.id), run)
        self.assertEqual(runs.status(run)["next_agent"], "reviewer")
        self.assertTrue(runs.claim(run.id))
        self.assertEqual(AccessStore(self.database).require(
            token_digest(credential.token), run.channel, Permission.READ | Permission.WATCH
        ), "writer")
        self.assertEqual(self.messages.append(
            run.channel, "writer", "Phản hồi", request_id=run.request_id("writer"),
            notify_via_redis=True,
        ), MessageWrite(2, created=False))

        first = self.messages.claim_notification(60)
        self.assertEqual(first.id, previous_claim.id)
        self.assertNotEqual(first.claim_token, previous_claim.claim_token)
        self.assertEqual(self.messages.claim_notification(60).id, first.id + 1)
        self.messages.append(run.channel, "reviewer", "Tiếp theo", notify_via_redis=True)
        self.assertEqual(self.messages.claim_notification(60).id, first.id + 2)
        with self.assertRaisesRegex(ValueError, "already contains"):
            migrate(self.sqlite_path, self.database)

    async def test_concurrent_writes_and_outbox_claims_across_pools(self):
        peer = self.enterContext(closing(Database(postgres_dsn=self.dsn)))
        self.assertEqual(self.database.namespace, peer.namespace)
        stores = (self.messages, MessageStore(peer))
        writes = await asyncio.gather(*(
            asyncio.to_thread(
                stores[index % 2].append, "shared", "writer", str(index // 2),
                request_id=f"request-{index // 2}", notify_via_redis=True,
            )
            for index in range(16)
        ))
        self.assertEqual(sorted(write.position for write in writes if write.created), list(range(1, 9)))
        self.assertEqual(len(self.messages.read("shared", 0, None)), 8)
        for first, second in zip(writes[::2], writes[1::2]):
            self.assertEqual(first.position, second.position)

        with self.database.connection() as locked:
            first_id = locked.execute(
                "SELECT id FROM notification_outbox ORDER BY id LIMIT 1 FOR UPDATE"
            ).fetchone()[0]
            async with asyncio.timeout(3):
                claimed = await asyncio.to_thread(stores[1].claim_notification, 60)
            self.assertEqual(claimed.id, first_id + 1)
        self.assertEqual(self.messages.claim_notification(60).id, first_id)

    @unittest.skipUnless(TEST_REDIS_URL, "Set BUILD_MCP_TEST_REDIS_URL for Redis integration tests.")
    async def test_two_mcp_servers_share_history_and_relay_migrated_outbox(self):
        MessageStore(self.sqlite_path).append("legacy", "writer", "Pending", notify_via_redis=True)
        migrate(self.sqlite_path, self.database)
        access = AccessStore(self.database)
        writer = access.issue("writer", "agent")
        reader = access.issue("reader", "user")
        access.grant(writer.id, "shared", Permission.POST)
        access.grant(writer.id, "offline", Permission.POST)
        access.grant(reader.id, "shared", Permission.READ | Permission.WATCH)
        with socket.socket() as first_probe, socket.socket() as second_probe:
            first_probe.bind(("127.0.0.1", 0))
            second_probe.bind(("127.0.0.1", 0))
            first_port = first_probe.getsockname()[1]
            second_port = second_probe.getsockname()[1]

        with socket.socket() as unavailable:
            unavailable.bind(("127.0.0.1", 0))
            offline_url = f"redis://127.0.0.1:{unavailable.getsockname()[1]}/0"
            async with (
                start_server(first_port, self.database, offline_url),
                connect_mcp(f"http://127.0.0.1:{first_port}/mcp", writer.token) as sender,
            ):
                self.assertEqual(await call_tool(sender, "post_message", {
                    "channel": "offline", "sender": "writer", "text": "Saved without Redis",
                }), 1)
            with self.database.connection() as db:
                self.assertEqual(db.execute(
                    "SELECT position FROM notification_outbox WHERE channel = 'offline'"
                ).fetchone(), (1,))

        stream = f"build-mcp:updates:{self.database.namespace}"
        async with Redis.from_url(TEST_REDIS_URL, decode_responses=True) as redis:
            try:
                async with (
                    start_server(first_port, self.database, TEST_REDIS_URL) as first,
                    start_server(second_port, self.database, TEST_REDIS_URL) as second,
                    connect_mcp(f"http://127.0.0.1:{first_port}/mcp", writer.token) as sender,
                    connect_mcp(f"http://127.0.0.1:{second_port}/mcp", reader.token) as receiver,
                ):
                    self.assertNotEqual(first.pid, second.pid)
                    # The first server may have stopped while holding a delivery lease.
                    async with asyncio.timeout(LEASE_SECONDS + 8):
                        expected = {channel_uri("legacy"), channel_uri("offline")}
                        delivered = set()
                        cursor = "0-0"
                        while not expected.issubset(delivered):
                            for _, entries in await redis.xread({stream: cursor}, block=1000):
                                for cursor, fields in entries:
                                    delivered.add(fields["uri"])
                    async with asyncio.timeout(8):
                        uri = channel_uri("shared")
                        async with receiver.listen(resource_subscriptions=[uri]) as subscription:
                            self.assertEqual(subscription.honored.resource_subscriptions, [uri])
                            self.assertEqual(await call_tool(sender, "post_message", {
                                "channel": "shared", "sender": "writer", "text": "Cross-server",
                            }), 1)
                            self.assertEqual(await anext(subscription), ResourceUpdated(uri=uri))
                            self.assertEqual(await call_tool(receiver, "read_messages", {
                                "channel": "shared",
                            }), [{"sender": "writer", "text": "Cross-server"}])
                        while True:
                            with self.database.connection() as db:
                                pending = db.execute("SELECT 1 FROM notification_outbox LIMIT 1").fetchone()
                            if pending is None:
                                break
                            await asyncio.sleep(0.05)
            finally:
                await redis.delete(stream)
