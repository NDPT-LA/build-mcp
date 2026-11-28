"""Exercise Build MCP from the independent, pinned Inspector CLI."""

import asyncio
import json
import os
import socket
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from access import AccessStore, Permission
from channel_resource import channel_uri
from workflow import start_server

INSPECTOR = "@modelcontextprotocol/inspector@2.17.0"


async def call(url, token, catalog, *arguments, check=True):
    command = ["npx", "--yes", INSPECTOR, "--cli", "--server-url", url, "--transport", "http", "--protocol-era", "modern",
               "--header", f"Authorization: Bearer {token}", "--format", "json"]
    process = await asyncio.create_subprocess_exec(
        *command, *arguments, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        env={**os.environ, "MCP_CATALOG_PATH": str(catalog)},
    )
    async with asyncio.timeout(75):
        stdout, stderr = await process.communicate()
    if check and process.returncode:
        raise RuntimeError(stdout.decode() + stderr.decode())
    if not check:
        return process.returncode, (stdout + stderr).decode()
    data = json.loads(stdout)
    return data.get("result", data)


async def verify(url, token, catalog, channel, *, fanout=False):
    listed = await call(url, token, catalog, "--method", "tools/list")
    tools = {tool["name"]: tool for tool in listed["tools"]}
    assert {"word_count", "post_message", "read_messages"} <= tools.keys(), listed
    assert set(tools["post_message"]["inputSchema"]["required"]) == {"channel", "sender", "text"}
    result = await call(url, token, catalog, "--method", "tools/call", "--tool-name", "post_message",
                        "--tool-arg", f"channel={channel}", "sender=writer", "text=Inspector contract")
    assert result["structuredContent"]["result"] == 1, result
    resource = await call(url, token, catalog, "--method", "resources/read", "--uri", channel_uri(channel))
    assert json.loads(resource["contents"][0]["text"])["last_position"] == 1
    _, failed = await call(url, token, catalog, "--method", "tools/call", "--tool-name", "read_messages",
                           "--tool-arg", "channel=forbidden", check=False)
    assert "Permission denied" in failed, failed
    if fanout:
        result = await call(
            url, token, catalog, "--method", "tools/call", "--load", "--load-requests", "1", "--load-duration", "3",
            "--load-subscribe", channel_uri(channel), "--tool-name", "post_message",
            "--tool-arg", f"channel={channel}", "sender=writer", "text=Inspector notification",
        )
        print(json.dumps(result, ensure_ascii=False))
        return result


async def main():
    with TemporaryDirectory() as directory:
        catalog = Path(directory) / "catalog.json"
        if url := os.getenv("BUILD_MCP_INSPECTOR_URL"):
            await verify(url, os.environ["BUILD_MCP_INSPECTOR_TOKEN"], catalog,
                         os.environ["BUILD_MCP_INSPECTOR_CHANNEL"], fanout=True)
        else:
            db = Path(directory) / "history.sqlite3"
            store = AccessStore(db)
            user = store.issue("writer", "user")
            channel = f"inspector-{uuid4().hex}"
            store.grant(user.id, channel, Permission.READ | Permission.POST | Permission.WATCH)
            with socket.socket() as probe:
                probe.bind(("127.0.0.1", 0))
                port = probe.getsockname()[1]
            async with start_server(port, db, None):
                await verify(f"http://127.0.0.1:{port}/mcp", user.token, catalog, channel, fanout=True)
    print("Inspector contract verified.")


if __name__ == "__main__":
    asyncio.run(main())
