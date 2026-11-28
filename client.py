import asyncio
import sys
from pathlib import Path

from mcp.client import Client
from mcp.client.stdio import StdioServerParameters

SERVER = Path(__file__).with_name("server.py")


async def main(text: str) -> None:
    server = StdioServerParameters(command=sys.executable, args=[str(SERVER)])

    async with Client(server, read_timeout_seconds=10) as client:
        print(f"MCP {client.protocol_version}")

        tools = await client.list_tools()
        print("tools/list →", tools.model_dump_json(by_alias=True, exclude_none=True))

        result = await client.call_tool("word_count", {"text": text})
        print("tools/call →", result.model_dump_json(by_alias=True, exclude_none=True))


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1] if len(sys.argv) > 1 else "Xin chào MCP"))
