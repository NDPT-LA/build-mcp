import argparse
from dataclasses import dataclass

from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ToolError

mcp = MCPServer("build-mcp")


@dataclass
class Message:
    sender: str
    text: str


channels: dict[str, list[Message]] = {}


@mcp.tool()
def word_count(text: str) -> int:
    """Count groups of characters separated by whitespace."""
    return len(text.split())


@mcp.tool()
async def post_message(channel: str, sender: str, text: str) -> int:
    """Append a message to a shared channel and return its position, starting at 1."""
    if not all(value.strip() for value in (channel, sender, text)):
        raise ToolError("Channel, sender, and message text must be non-empty.")

    messages = channels.setdefault(channel, [])
    messages.append(Message(sender=sender, text=text))
    return len(messages)


@mcp.tool()
async def read_messages(channel: str) -> list[Message]:
    """Read a snapshot of a shared channel, in posting order."""
    return channels.get(channel, []).copy()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Start the Build MCP server.")
    parser.add_argument("--http", action="store_true", help="Share a server on localhost.")
    parser.add_argument("--port", type=int, default=8765, help="Port for Streamable HTTP.")
    args = parser.parse_args()

    if args.http:
        mcp.run(transport="streamable-http", host="127.0.0.1", port=args.port)
    else:
        mcp.run(transport="stdio")
