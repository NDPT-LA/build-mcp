import argparse
import asyncio
import json
import os
from pathlib import Path

from anyio import CancelScope, to_thread
from mcp.server.mcpserver import Context, MCPServer
from mcp.server.mcpserver.exceptions import ToolError

from channel_resource import CHANNEL_RESOURCE, channel_uri
from redis_bus import NotificationUnavailable, RedisSubscriptionBus
from storage import DEFAULT_DB_PATH, Message, MessageStore


def create_server(store: MessageStore, redis_url: str | None = None) -> MCPServer:
    if redis_url:
        bus = RedisSubscriptionBus(redis_url, store.db_path)
        mcp = MCPServer("build-mcp", subscriptions=bus, lifespan=bus.lifespan)
    else:
        mcp = MCPServer("build-mcp")

    @mcp.tool()
    def word_count(text: str) -> int:
        """Count groups of characters separated by whitespace."""
        return len(text.split())

    @mcp.resource(CHANNEL_RESOURCE, mime_type="application/json")
    async def channel_status(key: str) -> str:
        """The last posted position in a channel, or zero for an empty channel."""
        channel = bytes.fromhex(key).decode("utf-8")
        position = await asyncio.to_thread(store.last_position, channel)
        return json.dumps({"channel": channel, "last_position": position})

    @mcp.tool()
    async def post_message(channel: str, sender: str, text: str, ctx: Context) -> int:
        """Append a message to a shared channel and return its position, starting at 1."""
        if not all(value.strip() for value in (channel, sender, text)):
            raise ToolError("Channel, sender, and message text must be non-empty.")

        # Once the write starts, let it commit and publish even if the caller disconnects.
        with CancelScope(shield=True):
            position = await to_thread.run_sync(store.append, channel, sender, text)
            try:
                await ctx.notify_resource_updated(channel_uri(channel))
            except NotificationUnavailable as error:
                raise ToolError(
                    f"Message saved at position {position}, but Redis did not confirm the notification."
                ) from error
        return position

    @mcp.tool()
    async def read_messages(
        channel: str, after: int = 0, limit: int | None = None
    ) -> list[Message]:
        """Read messages in posting order after the given position (exclusive).

        Use after=0 to start at the first message. Set limit to 1–100 for a page.
        Omitting limit returns all messages after the given position.
        """
        if not 0 <= after < 2**63:
            raise ToolError("after must be a non-negative SQLite integer.")
        if limit is not None and not 1 <= limit <= 100:
            raise ToolError("limit must be between 1 and 100.")

        return await asyncio.to_thread(store.read, channel, after, limit)

    return mcp


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Start the Build MCP server.")
    parser.add_argument("--http", action="store_true", help="Share a server on localhost.")
    parser.add_argument("--port", type=int, default=8765, help="Port for Streamable HTTP.")
    parser.add_argument("--db", type=Path, default=DEFAULT_DB_PATH, help="SQLite history file.")
    parser.add_argument(
        "--redis-url", default=os.getenv("BUILD_MCP_REDIS_URL"),
        help="Redis URL for sharing notifications between MCP processes.",
    )
    args = parser.parse_args()
    mcp = create_server(MessageStore(args.db), args.redis_url)

    if args.http:
        mcp.run(transport="streamable-http", host="127.0.0.1", port=args.port)
    else:
        mcp.run(transport="stdio")
