import asyncio
import json
import os
import socket
import sqlite3
import sys
import unittest
from contextlib import asynccontextmanager, closing
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from mcp.client import Client
from mcp.client.stdio import StdioServerParameters
from mcp.client.subscriptions import ResourceUpdated, SubscriptionLost
from mcp.shared.exceptions import MCPError

from access import AccessStore, Permission
from agent import CONTEXT_MESSAGES, PAGE_SIZE, connect_mcp, read_history, read_message_page
from channel_resource import channel_uri
from workflow import stop, wait_until_listening

SERVER = Path(__file__).resolve().parents[1] / "server.py"
TEST_REDIS_URL = os.getenv("BUILD_MCP_TEST_REDIS_URL")


class MCPIntegrationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.db_path = Path(self.enterContext(TemporaryDirectory())) / "history.sqlite3"

    def credential(self, name, *, db_path=None, channels=("alpha", "beta", "Nhóm A / B"),
                   permissions=Permission.READ | Permission.POST | Permission.WATCH):
        store = AccessStore(db_path or self.db_path)
        credential = store.issue(name, "user" if name in ("user", "alice") else "agent")
        for channel in channels:
            store.grant(credential.id, channel, permissions)
        return credential

    def http_client(self, url, name="writer", *, db_path=None):
        return connect_mcp(url, self.credential(name, db_path=db_path).token)

    def connect(self, name="writer"):
        return Client(
            StdioServerParameters(
                command=sys.executable, args=[str(SERVER), "--db", str(self.db_path)],
                env={"BUILD_MCP_TOKEN": self.credential(name).token},
            ),
            read_timeout_seconds=10,
        )

    @asynccontextmanager
    async def http_server(self, *, redis_url=None, db_path=None):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]

        process = await asyncio.create_subprocess_exec(
            sys.executable, str(SERVER), "--db", str(db_path or self.db_path),
            "--http", "--port", str(port),
            env={**os.environ, "BUILD_MCP_REDIS_URL": redis_url or ""},
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        try:
            await wait_until_listening(process, port)
            yield f"http://127.0.0.1:{port}/mcp"
        finally:
            await stop(process)

    async def call(self, client, name, **arguments):
        result = await client.call_tool(name, arguments)
        self.assertFalse(result.is_error, result.content)
        return result.structured_content["result"]

    async def test_lists_tools_and_counts_words(self):
        async with self.connect() as client:
            tools = {tool.name: tool for tool in (await client.list_tools()).tools}
            self.assertEqual(set(tools), {"word_count", "post_message", "read_messages"})
            self.assertEqual(tools["word_count"].input_schema["required"], ["text"])
            self.assertEqual(await self.call(client, "word_count", text="Xin chào MCP"), 3)

    async def test_posts_and_reads_only_the_requested_channel(self):
        async with self.connect() as client:
            position = await self.call(
                client, "post_message", channel="alpha", sender="writer", text="Xin chào"
            )
            self.assertEqual(position, 1)
            self.assertEqual(await self.call(client, "read_messages", channel="beta"), [])
            self.assertEqual(
                await self.call(client, "read_messages", channel="alpha"),
                [{"sender": "writer", "text": "Xin chào"}],
            )

    async def test_rejects_blank_message(self):
        async with self.connect() as client:
            result = await client.call_tool(
                "post_message", {"channel": "alpha", "sender": "writer", "text": " "}
            )
            self.assertTrue(result.is_error)
            self.assertIn("non-empty", result.content[0].text)
            self.assertEqual(await self.call(client, "read_messages", channel="alpha"), [])

    async def test_persists_messages_across_server_restarts(self):
        async with self.connect() as client:
            self.assertEqual(
                await self.call(client, "post_message", channel="alpha", sender="writer", text="Một"),
                1,
            )

        async with self.connect() as client:
            self.assertEqual(
                await self.call(client, "read_messages", channel="alpha"),
                [{"sender": "writer", "text": "Một"}],
            )
            self.assertEqual(
                await self.call(client, "post_message", channel="alpha", sender="writer", text="Hai"),
                2,
            )
            self.assertEqual(
                await self.call(client, "post_message", channel="beta", sender="writer", text="Một"),
                1,
            )

    async def test_concurrent_writes_keep_positions_unique_and_ordered(self):
        async with self.connect() as first, self.connect() as second:
            clients = [first, second]
            texts = [f"Message {index}" for index in range(8)]
            positions = await asyncio.gather(*(
                self.call(clients[index % 2], "post_message", channel="alpha", sender="writer", text=text)
                for index, text in enumerate(texts)
            ))
            self.assertEqual(sorted(positions), list(range(1, 9)))
            expected = [text for _, text in sorted(zip(positions, texts))]
            history = await self.call(first, "read_messages", channel="alpha")
            self.assertEqual([message["text"] for message in history], expected)

    async def test_reads_pages_and_retains_full_history_call(self):
        async with self.connect() as client:
            tools = {tool.name: tool for tool in (await client.list_tools()).tools}
            schema = tools["read_messages"].input_schema
            self.assertEqual(schema["required"], ["channel"])
            self.assertIn("after", schema["properties"])
            self.assertIn("limit", schema["properties"])

            expected = [{"sender": "writer", "text": str(index)} for index in range(1, 6)]
            for message in expected:
                await self.call(client, "post_message", channel="alpha", **message)
            await self.call(client, "post_message", channel="beta", sender="writer", text="Other")

            first = await self.call(client, "read_messages", channel="alpha", after=0, limit=2)
            second = await self.call(client, "read_messages", channel="alpha", after=2, limit=2)
            third = await self.call(client, "read_messages", channel="alpha", after=4, limit=2)
            self.assertEqual([len(first), len(second), len(third)], [2, 2, 1])
            self.assertEqual(first + second + third, expected)
            self.assertEqual(await self.call(client, "read_messages", channel="alpha"), expected)
            self.assertEqual(
                await self.call(client, "read_messages", channel="alpha", after=5, limit=2), []
            )

    async def test_rejects_invalid_page_bounds(self):
        async with self.connect() as client:
            for arguments in ({"after": -1}, {"after": 2**63}, {"limit": 0}, {"limit": 101}):
                with self.subTest(arguments=arguments):
                    result = await client.call_tool("read_messages", {"channel": "alpha", **arguments})
                    self.assertTrue(result.is_error)
                    self.assertIn(next(iter(arguments)), result.content[0].text)

    async def test_agent_reads_multiple_pages_and_bounds_prompt_history(self):
        async with self.connect() as client, self.connect("other") as other:
            total = PAGE_SIZE * 2 + 3
            for index in range(1, total + 1):
                sender = "writer" if index == 1 else "other"
                await self.call(
                    client if sender == "writer" else other,
                    "post_message", channel="alpha", sender=sender, text=str(index),
                )

            with patch("agent.read_message_page", wraps=read_message_page) as read_page:
                recent, count = await read_history(client, "alpha", "writer")

            self.assertEqual([call.args[2:] for call in read_page.await_args_list], [
                (0, PAGE_SIZE), (PAGE_SIZE, PAGE_SIZE), (PAGE_SIZE * 2, PAGE_SIZE),
            ])
            self.assertEqual(count, total)
            self.assertEqual(len(recent), CONTEXT_MESSAGES)
            self.assertEqual(recent[0], {"sender": "writer", "text": "1"})
            self.assertEqual(recent[-1]["text"], str(total))

    async def test_resource_notification_follows_committed_write(self):
        channel = "Nhóm A / B"
        uri = channel_uri(channel)
        async with self.http_server() as url, self.http_client(url) as reader, self.http_client(url) as writer:
            async with reader.listen(resource_subscriptions=[uri]) as subscription:
                self.assertEqual(subscription.honored.resource_subscriptions, [uri])
                initial = await reader.read_resource(uri)
                self.assertEqual(
                    json.loads(initial.contents[0].text), {"channel": channel, "last_position": 0}
                )

                async def check_update():
                    notice = await anext(subscription)
                    self.assertEqual(notice, ResourceUpdated(uri=uri))
                    updated = await reader.read_resource(uri)
                    self.assertEqual(
                        json.loads(updated.contents[0].text),
                        {"channel": channel, "last_position": 1},
                    )

                async with asyncio.timeout(5):
                    await asyncio.gather(
                        check_update(),
                        self.call(writer, "post_message", channel=channel, sender="writer", text="Reply"),
                    )

    async def test_waiting_agent_reads_only_after_its_channel_updates(self):
        async with self.http_server() as url, self.http_client(url) as reader, self.http_client(url) as writer:
            async with self.http_client(url, "user") as user:
                await self.call(user, "post_message", channel="alpha", sender="user", text="Brief")
            first_page_read = asyncio.Event()

            async def record_page(*args):
                page = await read_message_page(*args)
                first_page_read.set()
                return page

            async def publish_after_idle_period():
                await first_page_read.wait()
                await self.call(writer, "post_message", channel="beta", sender="writer", text="Other")
                await asyncio.sleep(1.2)
                self.assertEqual(read_page.await_count, 1)
                await self.call(writer, "post_message", channel="alpha", sender="writer", text="Reply")

            with patch("agent.read_message_page", side_effect=record_page) as read_page:
                async with asyncio.timeout(6):
                    (recent, count), _ = await asyncio.gather(
                        read_history(reader, "alpha", "writer"), publish_after_idle_period()
                    )

            self.assertEqual([call.args[2] for call in read_page.await_args_list], [0, 1])
            self.assertEqual(count, 2)
            self.assertEqual([message["text"] for message in recent], ["Brief", "Reply"])

    async def test_agent_refetches_after_losing_its_subscription(self):
        class DroppedStream:
            def __init__(self, honored):
                self.honored = honored

            def __aiter__(self):
                return self

            async def __anext__(self):
                raise SubscriptionLost("Simulated connection drop")

        async with self.http_server() as url, self.http_client(url) as reader, self.http_client(url) as writer:
            async with self.http_client(url, "user") as user:
                await self.call(user, "post_message", channel="alpha", sender="user", text="Brief")
            real_listen = reader.listen
            attempts = 0

            @asynccontextmanager
            async def interrupt_first_stream(**kwargs):
                nonlocal attempts
                attempts += 1
                if attempts == 2:
                    await self.call(
                        writer, "post_message", channel="alpha", sender="writer", text="Missed event"
                    )
                async with real_listen(**kwargs) as stream:
                    yield DroppedStream(stream.honored) if attempts == 1 else stream

            with (
                patch.object(reader, "listen", side_effect=interrupt_first_stream),
                patch("agent.read_message_page", wraps=read_message_page) as read_page,
            ):
                async with asyncio.timeout(6):
                    recent, count = await read_history(reader, "alpha", "writer")

            self.assertEqual(attempts, 2)
            self.assertEqual([call.args[2] for call in read_page.await_args_list], [0, 1])
            self.assertEqual(count, 2)
            self.assertEqual([message["text"] for message in recent], ["Brief", "Missed event"])

    async def test_agent_receives_message_posted_during_initial_read(self):
        async with self.http_server() as url, self.http_client(url) as reader, self.http_client(url) as writer:
            async with self.http_client(url, "user") as user:
                await self.call(user, "post_message", channel="alpha", sender="user", text="Brief")

            async def post_during_snapshot(client, channel, after, limit):
                page = await read_message_page(client, channel, after, limit)
                if after == 0:
                    await self.call(
                        writer, "post_message", channel=channel, sender="writer", text="During read"
                    )
                return page

            with patch("agent.read_message_page", side_effect=post_during_snapshot) as read_page:
                async with asyncio.timeout(5):
                    recent, count = await read_history(reader, "alpha", "writer")

            self.assertEqual([call.args[2] for call in read_page.await_args_list], [0, 1])
            self.assertEqual(count, 2)
            self.assertEqual([message["text"] for message in recent], ["Brief", "During read"])

    @unittest.skipUnless(TEST_REDIS_URL, "Set BUILD_MCP_TEST_REDIS_URL to run Redis integration tests")
    async def test_redis_notifies_both_directions_across_server_processes(self):
        uri = channel_uri("alpha")
        async with (
            self.http_server(redis_url=TEST_REDIS_URL) as first_url,
            self.http_server(redis_url=TEST_REDIS_URL) as second_url,
            self.http_client(first_url) as first,
            self.http_client(second_url, "reviewer") as second,
            first.listen(resource_subscriptions=[uri]) as first_events,
            second.listen(resource_subscriptions=[uri]) as second_events,
        ):
            self.assertNotEqual(first_url, second_url)
            async with asyncio.timeout(5):
                self.assertEqual(
                    await self.call(
                        first, "post_message", channel="alpha", sender="writer", text="From A"
                    ),
                    1,
                )
                self.assertEqual(await anext(first_events), ResourceUpdated(uri=uri))
                self.assertEqual(await anext(second_events), ResourceUpdated(uri=uri))
                self.assertEqual(
                    await self.call(second, "read_messages", channel="alpha"),
                    [{"sender": "writer", "text": "From A"}],
                )
                self.assertEqual(
                    await self.call(
                        second, "post_message", channel="alpha", sender="reviewer", text="From B"
                    ),
                    2,
                )
                self.assertEqual(await anext(first_events), ResourceUpdated(uri=uri))
                self.assertEqual(await anext(second_events), ResourceUpdated(uri=uri))
                self.assertEqual(
                    await self.call(first, "read_messages", channel="alpha", after=1),
                    [{"sender": "reviewer", "text": "From B"}],
                )

    @unittest.skipUnless(TEST_REDIS_URL, "Set BUILD_MCP_TEST_REDIS_URL to run Redis integration tests")
    async def test_redis_separates_different_sqlite_databases(self):
        uri = channel_uri("alpha")
        async with (
            self.http_server(redis_url=TEST_REDIS_URL) as first_url,
            self.http_server(redis_url=TEST_REDIS_URL, db_path=self.db_path.with_name("other.sqlite3")) as second_url,
            self.http_client(first_url) as first,
            self.http_client(second_url, db_path=self.db_path.with_name("other.sqlite3")) as second,
            second.listen(resource_subscriptions=[uri]) as events,
        ):
            await self.call(first, "post_message", channel="alpha", sender="writer", text="Private")
            with self.assertRaises(TimeoutError):
                async with asyncio.timeout(0.5):
                    await anext(events)
            self.assertEqual(await self.call(second, "read_messages", channel="alpha"), [])

    async def test_queue_survives_start_and_restart_with_redis_offline(self):
        with socket.socket() as unavailable:
            unavailable.bind(("127.0.0.1", 0))
            redis_url = f"redis://127.0.0.1:{unavailable.getsockname()[1]}/0"

            async with self.http_server(redis_url=redis_url) as url, self.http_client(url) as client:
                async with asyncio.timeout(3):
                    position = await self.call(
                        client, "post_message", channel="alpha", sender="writer", text="Offline"
                    )
                self.assertEqual(position, 1)

            async with self.http_server(redis_url=redis_url) as url, self.http_client(url) as client:
                self.assertEqual(
                    await self.call(client, "read_messages", channel="alpha"),
                    [{"sender": "writer", "text": "Offline"}],
                )
                with closing(sqlite3.connect(self.db_path)) as db:
                    pending = db.execute(
                        "SELECT channel, position FROM notification_outbox"
                    ).fetchall()
                self.assertEqual(pending, [("alpha", 1)])

    async def test_concurrent_request_id_retries_return_one_message_position(self):
        arguments = {
            "channel": "alpha", "sender": "writer", "text": "Draft", "request_id": "task-42",
        }
        async with self.connect() as first, self.connect() as second:
            results = await asyncio.gather(
                self.call(first, "post_message", **arguments),
                self.call(second, "post_message", **arguments),
            )
            self.assertEqual(results, [1, 1])
            self.assertEqual(await self.call(second, "read_messages", channel="alpha"), [
                {"sender": "writer", "text": "Draft"}
            ])

        async with self.connect() as restarted:
            self.assertEqual(await self.call(restarted, "post_message", **arguments), 1)
            self.assertEqual(await self.call(restarted, "post_message", channel="alpha",
                                             sender="writer", text="Next"), 2)

    async def test_request_id_rejects_changed_payload_and_is_scoped(self):
        arguments = {
            "channel": "alpha", "sender": "writer", "text": "Draft", "request_id": "task-42",
        }
        async with self.connect() as client:
            self.assertEqual(await self.call(client, "post_message", **arguments), 1)
            conflict = await client.call_tool("post_message", {**arguments, "text": "Changed"})
            self.assertTrue(conflict.is_error)
            self.assertIn("different message text", conflict.content[0].text)
            blank = await client.call_tool("post_message", {**arguments, "request_id": " "})
            self.assertTrue(blank.is_error)
            self.assertIn("request_id must be non-empty", blank.content[0].text)
            async with self.connect("reviewer") as reviewer:
                self.assertEqual(await self.call(reviewer, "post_message",
                                                 **{**arguments, "sender": "reviewer"}), 2)
            self.assertEqual(await self.call(client, "post_message",
                                             **{**arguments, "channel": "beta"}), 1)

    async def test_http_channel_access_checks_identity_and_each_permission(self):
        uri = channel_uri("alpha")
        user = self.credential("alice", channels=("alpha",), permissions=Permission.READ | Permission.WATCH)
        writer = self.credential("writer", channels=("alpha",), permissions=Permission.POST)
        watch_only = self.credential("other", channels=("alpha",), permissions=Permission.WATCH)
        read_only = self.credential("viewer", channels=("alpha",), permissions=Permission.READ)

        async with self.http_server() as url:
            for token in (None, "invalid-token"):
                async with connect_mcp(url, token) as anonymous:
                    read = await anonymous.call_tool("read_messages", {"channel": "alpha"})
                    self.assertTrue(read.is_error)
                    self.assertIn("valid Build MCP token", read.content[0].text)
                    unauthenticated_post = await anonymous.call_tool("post_message", {
                        "channel": "alpha", "sender": "writer", "text": "No token",
                    })
                    self.assertTrue(unauthenticated_post.is_error)
                    with self.assertRaisesRegex(MCPError, "valid Build MCP token"):
                        async with anonymous.listen(resource_subscriptions=[uri]):
                            self.fail("Unauthenticated stream opened")

            async with (
                connect_mcp(url, user.token) as reader,
                connect_mcp(url, writer.token) as poster,
                connect_mcp(url, watch_only.token) as other,
                connect_mcp(url, read_only.token) as viewer,
            ):
                for client, uris in (
                    (reader, [uri, channel_uri("beta")]),
                    (poster, [uri]),
                    (other, [uri]),
                    (viewer, [uri]),
                ):
                    with self.assertRaisesRegex(MCPError, "Permission denied"):
                        async with client.listen(resource_subscriptions=uris):
                            self.fail("Unauthorized subscription was acknowledged")

                async with reader.listen(resource_subscriptions=[uri]) as updates:
                    for client, channel, sender, error in (
                        (poster, "alpha", "alice", "match the token identity"),
                        (poster, "beta", "writer", "Permission denied"),
                        (reader, "alpha", "alice", "Permission denied"),
                    ):
                        rejected = await client.call_tool("post_message", {
                            "channel": channel, "sender": sender, "text": "Denied",
                        })
                        self.assertTrue(rejected.is_error)
                        self.assertIn(error, rejected.content[0].text)
                    self.assertEqual(await self.call(
                        poster, "post_message", channel="alpha", sender="writer", text="Allowed"
                    ), 1)
                    async with asyncio.timeout(5):
                        self.assertEqual(await anext(updates), ResourceUpdated(uri=uri))

                for client, channel in ((poster, "alpha"), (reader, "beta"), (other, "alpha")):
                    self.assertTrue((await client.call_tool("read_messages", {"channel": channel})).is_error)
                    with self.assertRaisesRegex(MCPError, "Permission denied"):
                        await client.read_resource(channel_uri(channel))
                self.assertEqual(await self.call(reader, "read_messages", channel="alpha"), [
                    {"sender": "writer", "text": "Allowed"}
                ])

    async def test_stdio_channel_access_requires_the_process_token(self):
        params = StdioServerParameters(
            command=sys.executable, args=[str(SERVER), "--db", str(self.db_path)],
            env={"BUILD_MCP_TOKEN": ""},
        )
        async with Client(params) as unauthenticated:
            result = await unauthenticated.call_tool("read_messages", {"channel": "alpha"})
            self.assertTrue(result.is_error)
            self.assertEqual(await self.call(unauthenticated, "word_count", text="Xin chào"), 2)

    @unittest.skipUnless(TEST_REDIS_URL, "Set BUILD_MCP_TEST_REDIS_URL to run Redis integration tests")
    async def test_redis_checks_revocation_on_already_open_streams(self):
        revoked = self.credential("alice", channels=("alpha",), permissions=Permission.READ | Permission.WATCH)
        control = self.credential("reviewer", channels=("alpha",), permissions=Permission.READ | Permission.WATCH)
        uri = channel_uri("alpha")
        async with (
            self.http_server(redis_url=TEST_REDIS_URL) as a,
            self.http_server(redis_url=TEST_REDIS_URL) as b,
            self.http_client(a) as writer,
            connect_mcp(b, revoked.token) as listener,
            connect_mcp(b, control.token) as control_listener,
            listener.listen(resource_subscriptions=[uri]) as updates,
            control_listener.listen(resource_subscriptions=[uri]) as control_updates,
        ):
            async with asyncio.timeout(5):
                await self.call(writer, "post_message", channel="alpha", sender="writer", text="Before")
                self.assertEqual(await anext(updates), ResourceUpdated(uri=uri))
                self.assertEqual(await anext(control_updates), ResourceUpdated(uri=uri))
                AccessStore(self.db_path).revoke_channel(revoked.id, "alpha")
                await self.call(writer, "post_message", channel="alpha", sender="writer", text="After")
                self.assertEqual(await anext(control_updates), ResourceUpdated(uri=uri))

            with self.assertRaises(TimeoutError):
                async with asyncio.timeout(0.5):
                    await anext(updates)
            after_revoke = await listener.call_tool("read_messages", {"channel": "alpha"})
            self.assertTrue(after_revoke.is_error)
