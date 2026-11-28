import argparse
import asyncio
import json
import os
import socket
import sys
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path
from uuid import uuid4

from mcp.client import Client

from agent import call_tool, iter_messages, run_cli
from storage import DEFAULT_DB_PATH

ROOT = Path(__file__).resolve().parent
ROLES = (
    (
        "writer", "gemma3:4b", "user",
        "Đọc yêu cầu của user rồi đề xuất ba bước triển khai cụ thể. Mỗi bước một dòng.",
    ),
    (
        "reviewer", "llama3.2:3b", "writer",
        "Đọc yêu cầu của user và đề xuất của writer. Trích một chi tiết từ đề xuất, "
        "nêu một rủi ro, rồi đề xuất một cách kiểm thử cụ thể.",
    ),
    (
        "tester", "qwen3.5:2b", "reviewer",
        "Đọc đề xuất và phản biện. Viết đúng hai ca kiểm thử đánh số 1 và 2, "
        "mỗi ca ghi một đầu vào và một kết quả mong đợi. Trả lời trong bốn dòng.",
    ),
)


async def stop(process: asyncio.subprocess.Process) -> None:
    if process.returncode is not None:
        return

    try:
        process.terminate()
        await asyncio.wait_for(process.wait(), timeout=5)
    except TimeoutError:
        process.kill()
        await process.wait()
    except ProcessLookupError:
        await process.wait()


async def wait_until_listening(server: asyncio.subprocess.Process, port: int) -> None:
    for _ in range(50):
        if server.returncode is not None:
            raise RuntimeError(f"MCP server exited with status {server.returncode}.")
        try:
            _, connection = await asyncio.open_connection("127.0.0.1", port)
        except OSError:
            await asyncio.sleep(0.1)
            continue
        connection.close()
        await connection.wait_closed()
        return

    raise RuntimeError(f"MCP server did not start on port {port}.")


async def run_agent(
    port: int, channel: str, name: str, model: str, after: str, instruction: str
) -> None:
    process = await asyncio.create_subprocess_exec(
        sys.executable, str(ROOT / "agent.py"), "--mcp-port", str(port),
        "run", channel, name, "--model", model, "--instruction", instruction, "--after", after,
    )
    try:
        status = await process.wait()
    finally:
        await stop(process)
    if status != 0:
        raise RuntimeError(f"Agent {name} exited with status {status}.")


@asynccontextmanager
async def start_server(
    port: int, db_path: Path, redis_url: str | None
) -> AsyncIterator[asyncio.subprocess.Process]:
    with socket.socket() as probe:
        # Match the HTTP server's socket behavior when a previous run left TIME_WAIT entries.
        probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            probe.bind(("127.0.0.1", port))
        except OSError as error:
            raise RuntimeError(f"Cannot use local port {port}: {error.strerror}") from error

    server = await asyncio.create_subprocess_exec(
        sys.executable, str(ROOT / "server.py"), "--http", "--port", str(port),
        "--db", str(db_path),
        env={**os.environ, "BUILD_MCP_REDIS_URL": redis_url or ""},
        stdout=asyncio.subprocess.DEVNULL,
    )
    try:
        await wait_until_listening(server, port)
        yield server
    finally:
        await stop(server)


async def run_workflow(
    task: str, port: int, db_path: Path, *,
    peer_port: int | None = None, redis_url: str | None = None,
) -> None:
    if peer_port is not None and (not redis_url or peer_port == port):
        raise RuntimeError("A second MCP server requires Redis and a different port.")

    ports = [port] if peer_port is None else [port, peer_port]
    channel = f"ke-hoach-{uuid4().hex[:12]}"
    async with AsyncExitStack() as servers:
        for server_port in ports:
            server = await servers.enter_async_context(start_server(server_port, db_path, redis_url))
            if peer_port is not None:
                print(f"MCP server PID {server.pid}: http://127.0.0.1:{server_port}/mcp", flush=True)

        print(f"Kênh workflow: {channel}", flush=True)
        async with Client(f"http://127.0.0.1:{port}/mcp", read_timeout_seconds=10) as client:
            async with asyncio.TaskGroup() as workers:
                for index, role in enumerate(ROLES):
                    agent_port = ports[index % len(ports)]
                    if peer_port is not None:
                        print(f"[{role[0]}] MCP port {agent_port}", flush=True)
                    workers.create_task(run_agent(agent_port, channel, *role))

                await call_tool(client, "post_message", {
                    "channel": channel, "sender": "user", "text": task,
                })

            history = [message async for message in iter_messages(client, channel)]
            print("\nLịch sử qua MCP")
            print(json.dumps(history, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run the local MCP workflow end to end.")
    parser.add_argument("task", help="Task brief shared with all agents.")
    parser.add_argument("--port", type=int, default=8766, help="Port for the workflow's MCP server.")
    parser.add_argument("--db", type=Path, default=DEFAULT_DB_PATH, help="SQLite history file.")
    parser.add_argument("--peer-port", type=int, help="Start a second MCP server on this port.")
    parser.add_argument("--redis-url", default=os.getenv("BUILD_MCP_REDIS_URL"))
    args = parser.parse_args()
    if not args.task.strip():
        parser.error("task must be non-empty")
    if not 1 <= args.port <= 65535:
        parser.error("port must be between 1 and 65535")

    if args.peer_port is not None and not 1 <= args.peer_port <= 65535:
        parser.error("peer-port must be between 1 and 65535")

    run_cli(
        run_workflow(
            args.task, args.port, args.db, peer_port=args.peer_port, redis_url=args.redis_url
        ),
        parser,
    )
