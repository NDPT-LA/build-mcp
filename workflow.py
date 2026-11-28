import argparse
import asyncio
import json
import os
import socket
import sys
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager, closing
from pathlib import Path

from access import AccessStore, Permission
from agent import call_tool, connect_mcp, iter_messages, run_cli
from runs import RUN_LEASE_SECONDS, Role, RunStore, WorkflowRun
from database import POSTGRES_ENV, Database, add_database_arguments, database_from_args

ROOT = Path(__file__).resolve().parent
ROLES = (
    Role(
        "writer", "gemma3:4b", "user",
        "Đọc yêu cầu của user rồi đề xuất ba bước triển khai cụ thể. Mỗi bước một dòng.",
    ),
    Role(
        "reviewer", "llama3.2:3b", "writer",
        "Đọc yêu cầu của user và đề xuất của writer. Trích một chi tiết từ đề xuất, "
        "nêu một rủi ro, rồi đề xuất một cách kiểm thử cụ thể.",
    ),
    Role(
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


async def run_agent(port: int, run: WorkflowRun, role: Role, token: str) -> None:
    process = await asyncio.create_subprocess_exec(
        sys.executable, str(ROOT / "agent.py"), "--mcp-port", str(port),
        "run", run.channel, role.name, "--model", role.model,
        "--instruction", role.instruction, "--after", role.after,
        "--request-id", run.request_id(role.name),
        env={**os.environ, "BUILD_MCP_WATCH_PARENT": "1", "BUILD_MCP_TOKEN": token},
        stdin=asyncio.subprocess.PIPE,
    )
    print(f"[{role.name}] Worker PID {process.pid}", flush=True)
    try:
        status = await process.wait()
    finally:
        await stop(process)
    if status != 0:
        raise RuntimeError(f"Agent {role.name} exited with status {status}.")


@asynccontextmanager
async def start_server(
    port: int, db_path: Database | Path, redis_url: str | None
) -> AsyncIterator[asyncio.subprocess.Process]:
    with socket.socket() as probe:
        # Match the HTTP server's socket behavior when a previous run left TIME_WAIT entries.
        probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            probe.bind(("127.0.0.1", port))
        except OSError as error:
            raise RuntimeError(f"Cannot use local port {port}: {error.strerror}") from error

    postgres_dsn = db_path.postgres_dsn if isinstance(db_path, Database) else None
    sqlite_path = db_path.path if isinstance(db_path, Database) else db_path
    database_args = ["--db", str(sqlite_path)] if sqlite_path is not None else []
    server = await asyncio.create_subprocess_exec(
        sys.executable, str(ROOT / "server.py"), "--http", "--port", str(port),
        *database_args,
        env={
            **os.environ,
            POSTGRES_ENV: postgres_dsn or "",
            "BUILD_MCP_REDIS_URL": redis_url or "",
            "BUILD_MCP_WATCH_PARENT": "1",
        },
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.DEVNULL,
    )
    try:
        await wait_until_listening(server, port)
        yield server
    finally:
        await stop(server)


async def keep_claim(store: RunStore, run_id: str, token: str) -> None:
    while True:
        await asyncio.sleep(RUN_LEASE_SECONDS / 3)
        if not await asyncio.to_thread(store.renew, run_id, token):
            raise RuntimeError(f"Workflow {run_id} đã mất quyền điều phối.")


async def execute_run(
    run: WorkflowRun, completed: set[str], ports: list[int], db_path: Database | Path, redis_url: str | None
) -> None:
    access = AccessStore(db_path)
    async with AsyncExitStack() as resources:
        def issue_run_token(name: str, kind: str, permissions: Permission) -> str:
            credential = access.issue(name, kind, ttl_seconds=900)
            resources.callback(access.revoke_token, credential.id)
            access.grant(credential.id, run.channel, permissions)
            return credential.token

        for server_port in ports:
            server = await resources.enter_async_context(start_server(server_port, db_path, redis_url))
            if len(ports) > 1:
                print(f"MCP server PID {server.pid}: http://127.0.0.1:{server_port}/mcp", flush=True)

        user_token = issue_run_token("user", "user", Permission.READ | Permission.POST)
        async with connect_mcp(f"http://127.0.0.1:{ports[0]}/mcp", user_token) as client:
            async with asyncio.TaskGroup() as workers:
                for index, role in enumerate(run.roles):
                    if role.name in completed:
                        continue
                    agent_port = ports[index % len(ports)]
                    if len(ports) > 1:
                        print(f"[{role.name}] MCP port {agent_port}", flush=True)
                    token = issue_run_token(
                        role.name, "agent", Permission.READ | Permission.POST | Permission.WATCH
                    )
                    workers.create_task(run_agent(agent_port, run, role, token))

                if "user" not in completed:
                    await call_tool(client, "post_message", {
                        "channel": run.channel,
                        "sender": "user",
                        "text": run.task,
                        "request_id": run.request_id("user"),
                    })

            history = [message async for message in iter_messages(client, run.channel)]
            print("\nLịch sử qua MCP")
            print(json.dumps(history, ensure_ascii=False, indent=2))


async def run_workflow(
    task: str | None, port: int, db_path: Database | Path, *,
    peer_port: int | None = None, redis_url: str | None = None, resume: str | None = None,
) -> None:
    if peer_port is not None and (not redis_url or peer_port == port):
        raise RuntimeError("A second MCP server requires Redis and a different port.")

    store = RunStore(db_path)
    if resume is None:
        if task is None or not task.strip():
            raise RuntimeError("Workflow task must be non-empty.")
        run = store.create(task, ROLES)
    else:
        run = store.get(resume)
    print(f"Run ID: {run.id}", flush=True)
    print(f"Kênh workflow: {run.channel}", flush=True)

    if store.status(run)["status"] == "completed":
        print("Workflow đã hoàn thành.")
        return

    token = store.claim(run.id)
    failure = None
    try:
        completed = {step["agent"] for step in store.status(run)["steps"] if step["position"] is not None}
        ports = [port] if peer_port is None else [port, peer_port]
        async with asyncio.TaskGroup() as supervisor:
            heartbeat = supervisor.create_task(keep_claim(store, run.id, token))
            try:
                await execute_run(run, completed, ports, store.database, redis_url)
                if store.status(run)["status"] != "completed":
                    raise RuntimeError(f"Workflow {run.id} vẫn còn lượt chưa ghi kết quả.")
            finally:
                heartbeat.cancel()
    except Exception as error:
        cause = error
        while isinstance(cause, BaseExceptionGroup) and len(cause.exceptions) == 1:
            cause = cause.exceptions[0]
        failure = str(cause)
        raise
    finally:
        store.release(run.id, token, failure)


async def main(args: argparse.Namespace) -> None:
    with closing(database_from_args(args)) as database:
        if args.status is not None:
            store = RunStore(database)
            print(json.dumps(store.status(store.get(args.status)), ensure_ascii=False, indent=2))
            return

        await run_workflow(
            args.task, args.port, database, peer_port=args.peer_port, redis_url=args.redis_url,
            resume=args.resume,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run the local MCP workflow end to end.")
    parser.add_argument("task", nargs="?", help="Create and run a workflow with this task.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--resume", metavar="RUN_ID", help="Continue an existing workflow.")
    mode.add_argument("--status", metavar="RUN_ID", help="Show the state of an existing workflow.")
    parser.add_argument("--port", type=int, default=8766, help="Port for the workflow's MCP server.")
    add_database_arguments(parser)
    parser.add_argument("--peer-port", type=int, help="Start a second MCP server on this port.")
    parser.add_argument("--redis-url", default=os.getenv("BUILD_MCP_REDIS_URL"))
    args = parser.parse_args()
    if args.resume is not None or args.status is not None:
        if args.task is not None:
            parser.error("task cannot be used with --resume or --status")
    elif args.task is None or not args.task.strip():
        parser.error("provide a task, --resume RUN_ID, or --status RUN_ID")
    if not 1 <= args.port <= 65535:
        parser.error("port must be between 1 and 65535")

    if args.peer_port is not None and not 1 <= args.peer_port <= 65535:
        parser.error("peer-port must be between 1 and 65535")

    run_cli(main(args), parser)
