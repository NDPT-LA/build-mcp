import asyncio
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from mcp.client import Client
from mcp.client.stdio import StdioServerParameters

from agent import CONTEXT_MESSAGES, PAGE_SIZE, read_history, read_message_page

SERVER = Path(__file__).resolve().parents[1] / "server.py"


class MCPIntegrationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.db_path = Path(self.enterContext(TemporaryDirectory())) / "history.sqlite3"

    def connect(self):
        return Client(
            StdioServerParameters(
                command=sys.executable, args=[str(SERVER), "--db", str(self.db_path)]
            ),
            read_timeout_seconds=10,
        )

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
            await self.call(client, "post_message", channel="beta", sender="reviewer", text="Other")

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
        async with self.connect() as client:
            total = PAGE_SIZE * 2 + 3
            for index in range(1, total + 1):
                sender = "writer" if index == 1 else "other"
                await self.call(
                    client, "post_message", channel="alpha", sender=sender, text=str(index)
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

    async def test_waiting_agent_only_requests_new_messages(self):
        async with self.connect() as reader, self.connect() as writer:
            await self.call(writer, "post_message", channel="alpha", sender="user", text="Brief")
            first_page_read = asyncio.Event()

            async def record_page(*args):
                page = await read_message_page(*args)
                first_page_read.set()
                return page

            async def reply_after_first_page():
                await first_page_read.wait()
                await self.call(writer, "post_message", channel="alpha", sender="writer", text="Reply")

            with patch("agent.read_message_page", side_effect=record_page) as read_page:
                async with asyncio.timeout(5):
                    (recent, count), _ = await asyncio.gather(
                        read_history(reader, "alpha", "writer"), reply_after_first_page()
                    )

            self.assertGreaterEqual(len(read_page.await_args_list), 2)
            self.assertEqual(read_page.await_args_list[0].args[2], 0)
            self.assertTrue(all(call.args[2] == 1 for call in read_page.await_args_list[1:]))
            self.assertEqual(count, 2)
            self.assertEqual([message["text"] for message in recent], ["Brief", "Reply"])
