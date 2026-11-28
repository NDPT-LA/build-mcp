import argparse
import asyncio
import json
import os
import re
import socket
import sys
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager, closing
from pathlib import Path

from access import AccessStore, Permission
from agent import MCP_UNAVAILABLE_EXIT, MCPConnectionLost, call_tool, connect_mcp, iter_messages, run_cli
from runs import RUN_LEASE_SECONDS, Role, RunClaimBusy, RunStore, WorkflowRun, load_plan
from database import POSTGRES_ENV, Database, add_database_arguments, database_from_args

ROOT = Path(__file__).resolve().parent
DEFAULT_PLAN = ROOT / "plans" / "default.toml"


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


async def run_agent(url: str, run: WorkflowRun, role: Role, token: str) -> None:
    dependencies = [f"--after={sender}" for sender in role.after]
    process = await asyncio.create_subprocess_exec(
        sys.executable, str(ROOT / "agent.py"), "--mcp-url", url,
        "run", f"--model={role.model}", f"--instruction={role.instruction}", *dependencies,
        "--request-id", run.request_id(role.name), "--", run.channel, role.name,
        env={**os.environ, "BUILD_MCP_WATCH_PARENT": "1", "BUILD_MCP_TOKEN": token},
        stdin=asyncio.subprocess.PIPE,
    )
    print(f"[{role.name}] Worker PID {process.pid}", flush=True)
    try:
        status = await process.wait()
    finally:
        await stop(process)
    if status == MCP_UNAVAILABLE_EXIT:
        raise MCPConnectionLost(f"Agent {role.name} lost its MCP connection to {url}.")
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


async def claim_run(store: RunStore, run: WorkflowRun, *, wait: bool) -> str | None:
    reported = False
    while store.status(run)["status"] != "completed":
        try:
            return store.claim(run.id)
        except RunClaimBusy:
            if not wait:
                raise
            if not reported:
                print(f"Waiting for previous coordinator lease for run {run.id}.", flush=True)
                reported = True
            await asyncio.sleep(1)
    return None


async def execute_run(
    run: WorkflowRun, completed: set[str], mcp_urls: list[str], database: Database
) -> None:
    access = AccessStore(database)
    async with AsyncExitStack() as resources:
        def issue_run_token(name: str, kind: str, permissions: Permission) -> str:
            credential = access.issue(name, kind, ttl_seconds=900)
            resources.callback(access.revoke_token, credential.id)
            access.grant(credential.id, run.channel, permissions)
            return credential.token

        user_token = issue_run_token("user", "user", Permission.READ | Permission.POST)
        async with connect_mcp(mcp_urls[0], user_token) as client:
            async with asyncio.TaskGroup() as workers:
                for index, role in enumerate(run.roles):
                    if role.name in completed:
                        continue
                    agent_url = mcp_urls[index % len(mcp_urls)]
                    if len(mcp_urls) > 1:
                        print(f"[{role.name}] MCP endpoint {agent_url}", flush=True)
                    token = issue_run_token(
                        role.name, "agent", Permission.READ | Permission.POST | Permission.WATCH
                    )
                    workers.create_task(run_agent(agent_url, run, role, token))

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


async def wait_for_mcp(mcp_urls: list[str], deadline: float | None) -> None:
    async def check_endpoint(url: str) -> None:
        while True:
            try:
                async with asyncio.timeout(3), connect_mcp(url, None) as client:
                    await client.list_tools()
                return
            except (MCPConnectionLost, TimeoutError):
                await asyncio.sleep(1)

    try:
        async with asyncio.timeout_at(deadline), asyncio.TaskGroup() as checks:
            for url in mcp_urls:
                checks.create_task(check_endpoint(url))
    except TimeoutError as error:
        raise RuntimeError("MCP recovery timed out. Use --resume when the servers are ready.") from error


async def execute_with_recovery(
    store: RunStore, run: WorkflowRun, mcp_urls: list[str], recovery_timeout: int
) -> None:
    deadline = None
    while True:
        checkpoint = store.status(run)
        if checkpoint["status"] == "completed":
            return
        completed = {step["agent"] for step in checkpoint["steps"] if step["position"] is not None}
        retry = False
        try:
            await execute_run(run, completed, mcp_urls, store.database)
        except* MCPConnectionLost:
            if not recovery_timeout:
                raise
            retry = True

        if not retry:
            if store.status(run)["status"] != "completed":
                raise RuntimeError(f"Workflow {run.id} vẫn còn lượt chưa ghi kết quả.")
            return
        if store.status(run)["status"] == "completed":
            return

        if deadline is None and recovery_timeout > 0:
            deadline = asyncio.get_running_loop().time() + recovery_timeout
        print(f"Waiting for MCP recovery for run {run.id}.", flush=True)
        await wait_for_mcp(mcp_urls, deadline)
        print(f"MCP ready. Continuing run {run.id} from PostgreSQL or SQLite checkpoints.", flush=True)


async def run_workflow(
    task: str | None, port: int, db_path: Database | Path, *,
    peer_port: int | None = None, redis_url: str | None = None, resume: str | None = None,
    mcp_urls: list[str] | None = None, recovery_timeout: int = 0, plan: Path | None = None,
    run_id: str | None = None,
) -> None:
    if mcp_urls and peer_port is not None:
        raise RuntimeError("Existing MCP endpoints cannot be combined with --peer-port.")
    if peer_port is not None and (not redis_url or peer_port == port):
        raise RuntimeError("A second MCP server requires Redis and a different port.")

    store = RunStore(db_path)
    if resume is not None:
        run = store.get(resume)
    elif run_id is not None:
        run = store.find(run_id)
        if run is None:
            if task is None or not task.strip():
                raise RuntimeError("Workflow task must be non-empty for a new run.")
            run = store.open_or_create(run_id, task, load_plan(plan or DEFAULT_PLAN))
        if task is not None and run.task != task:
            raise RuntimeError(f"Workflow {run_id} already exists with a different task.")
    else:
        if task is None or not task.strip():
            raise RuntimeError("Workflow task must be non-empty.")
        run = store.create(task, load_plan(plan or DEFAULT_PLAN))
    print(f"Run ID: {run.id}", flush=True)
    print(f"Kênh workflow: {run.channel}", flush=True)

    token = await claim_run(store, run, wait=run_id is not None)
    if token is None:
        print("Workflow đã hoàn thành.")
        return

    failure = None
    try:
        async with asyncio.TaskGroup() as supervisor, AsyncExitStack() as local_servers:
            heartbeat = supervisor.create_task(keep_claim(store, run.id, token))
            try:
                if not mcp_urls:
                    ports = [port] if peer_port is None else [port, peer_port]
                    mcp_urls = [f"http://127.0.0.1:{server_port}/mcp" for server_port in ports]
                    for server_port, url in zip(ports, mcp_urls):
                        server = await local_servers.enter_async_context(
                            start_server(server_port, store.database, redis_url)
                        )
                        if len(ports) > 1:
                            print(f"MCP server PID {server.pid}: {url}", flush=True)
                await execute_with_recovery(store, run, mcp_urls, recovery_timeout)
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
            args.task, args.port or 8766, database, peer_port=args.peer_port, redis_url=args.redis_url,
            resume=args.resume, mcp_urls=args.mcp_url, recovery_timeout=args.recovery_timeout,
            plan=args.plan, run_id=args.run_id,
        )

    if args.stay_running:
        print(f"Workflow {args.run_id} completed. Coordinator is idle.", flush=True)
        await asyncio.Event().wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run the local MCP workflow end to end.")
    parser.add_argument("task", nargs="?", help="Create and run a workflow with this task.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--resume", metavar="RUN_ID", help="Continue an existing workflow.")
    mode.add_argument("--status", metavar="RUN_ID", help="Show the state of an existing workflow.")
    mode.add_argument("--run-id", metavar="RUN_ID", help="Create or continue a run with a stable UUID hex ID.")
    parser.add_argument("--stay-running", action="store_true", help="Keep the coordinator idle after completion.")
    parser.add_argument("--plan", type=Path, help="TOML roles file for a new run (default: plans/default.toml).")
    endpoints = parser.add_mutually_exclusive_group()
    endpoints.add_argument("--port", type=int, help="Port for a local MCP server (default: 8766).")
    endpoints.add_argument("--mcp-url", action="append", help="Existing MCP endpoint. Repeat for multiple servers.")
    add_database_arguments(parser)
    parser.add_argument("--peer-port", type=int, help="Start a second MCP server on this port.")
    parser.add_argument("--redis-url", default=os.getenv("BUILD_MCP_REDIS_URL"))
    parser.add_argument(
        "--recovery-timeout", type=int, default=0, metavar="SECONDS",
        help="Time budget for automatic MCP recovery. Use -1 to wait indefinitely or 0 to disable.",
    )
    args = parser.parse_args()
    if args.resume is not None or args.status is not None:
        if args.task is not None:
            parser.error("task cannot be used with --resume or --status")
        if args.plan is not None:
            parser.error("--plan is only used to create a new run")
    elif args.run_id is None and (args.task is None or not args.task.strip()):
        parser.error("provide a task, --resume RUN_ID, or --status RUN_ID")
    if args.run_id is not None and not re.fullmatch(r"[0-9a-f]{32}", args.run_id):
        parser.error("--run-id requires 32 lowercase hexadecimal characters")
    if args.stay_running and args.run_id is None:
        parser.error("--stay-running requires --run-id")
    if args.port is not None and not 1 <= args.port <= 65535:
        parser.error("port must be between 1 and 65535")

    if args.peer_port is not None and not 1 <= args.peer_port <= 65535:
        parser.error("peer-port must be between 1 and 65535")
    if args.mcp_url and args.peer_port is not None:
        parser.error("--mcp-url cannot be combined with --peer-port")
    if args.recovery_timeout < -1:
        parser.error("--recovery-timeout must be -1 or nonnegative")

    run_cli(main(args), parser)
