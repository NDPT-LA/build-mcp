"""Verify bidirectional delivery through the two Compose services."""

import asyncio
import os
from contextlib import ExitStack, closing
from uuid import uuid4

from mcp.client.subscriptions import ResourceUpdated

from access import AccessStore, Permission
from agent import call_tool, connect_mcp
from channel_resource import channel_uri
from database import POSTGRES_ENV, Database


async def smoke() -> None:
    channel = f"compose-smoke-{uuid4().hex}"
    uri = channel_uri(channel)
    permissions = Permission.READ | Permission.POST | Permission.WATCH
    expected = []

    with ExitStack() as cleanup:
        db = cleanup.enter_context(closing(Database(postgres_dsn=os.environ[POSTGRES_ENV])))
        access = AccessStore(db)
        first = access.issue("agent-a", "agent", ttl_seconds=60)
        cleanup.callback(access.revoke_token, first.id)
        second = access.issue("agent-b", "agent", ttl_seconds=60)
        cleanup.callback(access.revoke_token, second.id)
        access.grant(first.id, channel, permissions)
        access.grant(second.id, channel, permissions)

        async with (
            asyncio.timeout(20),
            connect_mcp("http://mcp-a:8765/mcp", first.token) as client_a,
            connect_mcp("http://mcp-b:8765/mcp", second.token) as client_b,
            client_a.listen(resource_subscriptions=[uri]) as listener_a,
            client_b.listen(resource_subscriptions=[uri]) as listener_b,
        ):
            for listener in (listener_a, listener_b):
                if listener.honored.resource_subscriptions != [uri]:
                    raise RuntimeError("MCP server did not register the subscription.")

            for sender, receiver, name, target in (
                (client_a, client_b, "agent-a", "mcp-b"),
                (client_b, client_a, "agent-b", "mcp-a"),
            ):
                message = {"sender": name, "text": f"Hello from {name}."}
                position = await call_tool(sender, "post_message", {
                    "channel": channel, **message, "request_id": name,
                })
                expected.append(message)
                if position != len(expected):
                    raise RuntimeError(f"Unexpected message position {position}.")

                for listener in (listener_a, listener_b):
                    if await anext(listener) != ResourceUpdated(uri=uri):
                        raise RuntimeError("MCP server returned an unexpected notification.")

                page = await call_tool(receiver, "read_messages", {
                    "channel": channel, "after": position - 1, "limit": 1,
                })
                if page != [message]:
                    raise RuntimeError(f"{target} could not read the committed message.")
                print(f"{name} → {target}: notification received, message read at position {position}")

            for client in (client_a, client_b):
                if await call_tool(client, "read_messages", {"channel": channel}) != expected:
                    raise RuntimeError("MCP servers returned different histories.")

    print(f"Shared history verified on both servers. Channel: {channel}")


if __name__ == "__main__":
    asyncio.run(smoke())
