import argparse
import asyncio
import json
import os
from contextlib import closing

from anyio import CancelScope, to_thread
from mcp.server.mcpserver import Context, MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.subscriptions import InMemorySubscriptionBus
from mcp.server.transport_security import TransportSecuritySettings

from access import AccessDenied, AccessStore, Permission
from channel_access import AuthorizedSubscriptionBus, ChannelAccess
from channel_resource import CHANNEL_RESOURCE, channel_uri
from database import add_database_arguments, database_from_args
from redis_bus import RedisSubscriptionBus
from storage import Message, MessageStore, MessageWrite, RequestConflict
from supervisor import watch_workflow_parent


def create_server(
    store: MessageStore, redis_url: str | None = None, *, stdio_token: str | None = None
) -> MCPServer:
    access = ChannelAccess(AccessStore(store.database), stdio_token)
    redis_bus = RedisSubscriptionBus(redis_url, store) if redis_url else None
    bus = AuthorizedSubscriptionBus(redis_bus or InMemorySubscriptionBus(), access)
    mcp = MCPServer(
        "build-mcp", subscriptions=bus, middleware=[access.gate_request],
        lifespan=redis_bus.lifespan if redis_bus is not None else None,
    )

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
    async def post_message(
        channel: str, sender: str, text: str, ctx: Context, request_id: str | None = None
    ) -> int:
        """Return the message position. Reuse request_id with the same sender, channel, and text to retry."""
        if not all(value.strip() for value in (channel, sender, text)):
            raise ToolError("Channel, sender, and message text must be non-empty.")

        if request_id is not None and not request_id.strip():
            raise ToolError("request_id must be non-empty.")

        try:
            name = await access.require(ctx.headers, channel, Permission.POST)
        except AccessDenied as error:
            raise ToolError(str(error)) from error
        if sender != name:
            raise ToolError("sender must match the token identity.")

        def append() -> MessageWrite:
            return store.append(
                channel, sender, text, request_id=request_id, notify_via_redis=redis_bus is not None
            )

        # Finish the local write and signal the relay even if the caller disconnects.
        with CancelScope(shield=True):
            try:
                result = await to_thread.run_sync(append)
            except RequestConflict as error:
                raise ToolError(str(error)) from error
            if result.created:
                if redis_bus is None:
                    await ctx.notify_resource_updated(channel_uri(channel))
                else:
                    redis_bus.wake_outbox()
        return result.position

    @mcp.tool()
    async def read_messages(
        channel: str, ctx: Context, after: int = 0, limit: int | None = None
    ) -> list[Message]:
        """Read messages in posting order after the given position (exclusive).

        Use after=0 to start at the first message. Set limit to 1–100 for a page.
        Omitting limit returns all messages after the given position.
        """
        if not 0 <= after < 2**63:
            raise ToolError("after must be a non-negative 64-bit integer.")
        if limit is not None and not 1 <= limit <= 100:
            raise ToolError("limit must be between 1 and 100.")

        try:
            await access.require(ctx.headers, channel, Permission.READ)
        except AccessDenied as error:
            raise ToolError(str(error)) from error
        return await asyncio.to_thread(store.read, channel, after, limit)

    return mcp


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Start the Build MCP server.")
    parser.add_argument("--http", action="store_true", help="Serve Streamable HTTP.")
    parser.add_argument("--host", default="127.0.0.1", help="Address to bind for Streamable HTTP.")
    parser.add_argument("--port", type=int, default=8765, help="Port for Streamable HTTP.")
    parser.add_argument(
        "--allowed-host", action="append", default=[],
        help="Additional accepted HTTP Host value. Repeat for multiple names.",
    )
    add_database_arguments(parser)
    parser.add_argument(
        "--redis-url", default=os.getenv("BUILD_MCP_REDIS_URL"),
        help="Redis URL for sharing notifications between MCP processes.",
    )
    args = parser.parse_args()
    with closing(database_from_args(args)) as database:
        mcp = create_server(
            MessageStore(database), args.redis_url,
            stdio_token=None if args.http else os.getenv("BUILD_MCP_TOKEN"),
        )

        if args.http:
            watch_workflow_parent()
            security = TransportSecuritySettings(
                allowed_hosts=["127.0.0.1:*", "localhost:*", "[::1]:*", *args.allowed_host],
                allowed_origins=["http://127.0.0.1:*", "http://localhost:*", "http://[::1]:*"],
            )
            mcp.run(
                transport="streamable-http", host=args.host, port=args.port,
                transport_security=security,
            )
        else:
            mcp.run(transport="stdio")
