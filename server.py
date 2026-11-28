import argparse
import asyncio
from pathlib import Path

from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ToolError

from storage import DEFAULT_DB_PATH, Message, MessageStore


def create_server(store: MessageStore) -> MCPServer:
    mcp = MCPServer("build-mcp")

    @mcp.tool()
    def word_count(text: str) -> int:
        """Count groups of characters separated by whitespace."""
        return len(text.split())

    @mcp.tool()
    async def post_message(channel: str, sender: str, text: str) -> int:
        """Append a message to a shared channel and return its position, starting at 1."""
        if not all(value.strip() for value in (channel, sender, text)):
            raise ToolError("Channel, sender, and message text must be non-empty.")

        return await asyncio.to_thread(store.append, channel, sender, text)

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
    args = parser.parse_args()
    mcp = create_server(MessageStore(args.db))

    if args.http:
        mcp.run(transport="streamable-http", host="127.0.0.1", port=args.port)
    else:
        mcp.run(transport="stdio")
