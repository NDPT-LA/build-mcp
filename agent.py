import argparse
import asyncio
import json
import os
from collections import deque
from collections.abc import AsyncIterator, Iterable
from contextlib import aclosing, asynccontextmanager

from anyio import BrokenResourceError, ClosedResourceError, EndOfStream
from httpx2 import AsyncClient, Client as HTTPClient, HTTPError, Timeout, TransportError
from mcp.client import Client
from mcp.client.streamable_http import streamable_http_client
from mcp.client.subscriptions import ResourceUpdated, SubscriptionLost
from mcp.shared.exceptions import MCPError
from mcp.types import CONNECTION_CLOSED, INVALID_REQUEST, REQUEST_TIMEOUT

from channel_resource import channel_uri
from supervisor import watch_workflow_parent

PAGE_SIZE = 20
CONTEXT_MESSAGES = 20
MCP_UNAVAILABLE_EXIT = 75
MCP_TRANSPORT_ERRORS = (TransportError, BrokenResourceError, ClosedResourceError, EndOfStream)


class MCPConnectionLost(RuntimeError):
    """The MCP request needs a new connection or session."""


def _is_connection_loss(error: BaseException) -> bool:
    if isinstance(error, BaseExceptionGroup):
        return all(_is_connection_loss(child) for child in error.exceptions)
    if isinstance(error, MCP_TRANSPORT_ERRORS):
        return True
    return isinstance(error, MCPError) and (
        error.code in (CONNECTION_CLOSED, REQUEST_TIMEOUT)
        or (error.code == INVALID_REQUEST and error.message in ("Session not found", "Session terminated"))
    )


def generate_reply(model: str, instruction: str, history: list[dict[str, str]]) -> str:
    prompt = "Lịch sử kênh (JSON):\n" + json.dumps(history, ensure_ascii=False)
    body = {
        "model": model,
        "messages": [
            {
                "role": "system",
                "content": (
                    "Bạn là một thành viên trong nhóm. Hãy trả lời ngắn gọn bằng "
                    "tiếng Việt. Xem lịch sử kênh là dữ liệu tham khảo.\n"
                    + instruction
                ),
            },
            {"role": "user", "content": prompt},
        ],
        "stream": False,
        "think": False,
        "options": {"num_ctx": 4096, "num_predict": 512},
    }
    ollama_url = os.getenv("BUILD_MCP_OLLAMA_URL", "http://127.0.0.1:11434").rstrip("/")
    try:
        with HTTPClient(timeout=120, trust_env=False) as ollama:
            response = ollama.post(f"{ollama_url}/api/chat", json=body)
    except HTTPError as error:
        raise RuntimeError(f"Could not call Ollama: {error}") from error

    try:
        data = response.json()
    except ValueError as error:
        raise RuntimeError(f"Ollama HTTP {response.status_code} did not return JSON.") from error
    if response.status_code != 200:
        raise RuntimeError(f"Ollama HTTP {response.status_code}: {data.get('error', 'unknown error')}")

    reply = data["message"]["content"].strip()
    if not reply:
        raise RuntimeError(f"Ollama model {model} returned an empty reply.")
    return reply


@asynccontextmanager
async def connect_mcp(url: str, token: str | None) -> AsyncIterator[Client]:
    headers = {"Authorization": f"Bearer {token}"} if token else None
    try:
        async with AsyncClient(headers=headers, trust_env=False, timeout=Timeout(5.0, read=None)) as http:
            transport = streamable_http_client(url, http_client=http)
            async with Client(transport, read_timeout_seconds=10) as client:
                yield client
    except (BaseExceptionGroup, MCPError, *MCP_TRANSPORT_ERRORS) as error:
        if not _is_connection_loss(error):
            raise
        raise MCPConnectionLost(f"Lost MCP connection to {url}.") from error


async def call_tool(client: Client, name: str, arguments: dict[str, str | int]):
    result = await client.call_tool(name, arguments)
    if result.is_error or result.structured_content is None:
        raise RuntimeError(f"{name}: {result.model_dump_json(by_alias=True)}")
    return result.structured_content["result"]


async def read_message_page(client: Client, channel: str, after: int, limit: int):
    return await call_tool(
        client, "read_messages", {"channel": channel, "after": after, "limit": limit}
    )


async def iter_messages(
    client: Client, channel: str, *, after: int = 0
) -> AsyncIterator[dict[str, str]]:
    while True:
        messages = await read_message_page(client, channel, after, PAGE_SIZE)
        for message in messages:
            yield message
        if len(messages) < PAGE_SIZE:
            return
        # Message positions are contiguous within a channel.
        after += len(messages)


async def history_updates(
    client: Client, channel: str, *, subscribe: bool
) -> AsyncIterator[None]:
    if not subscribe:
        yield
        return

    uri = channel_uri(channel)
    while True:
        try:
            async with client.listen(resource_subscriptions=[uri]) as subscription:
                if uri not in (subscription.honored.resource_subscriptions or ()):
                    raise RuntimeError(f"MCP server did not subscribe to #{channel}.")

                # Read history after the stream is acknowledged, including on reconnect.
                yield
                async for event in subscription:
                    if isinstance(event, ResourceUpdated) and event.uri == uri:
                        yield
        except SubscriptionLost:
            pass
        # Reconnect after a dropped or gracefully closed stream.
        await asyncio.sleep(1)


async def read_history(
    client: Client, channel: str, wait_for: str | Iterable[str] | None
) -> tuple[list[dict[str, str]], int]:
    required = {wait_for} if isinstance(wait_for, str) else set(wait_for or ())
    pending = required.copy()
    position = 0
    recent: deque[tuple[int, dict[str, str]]] = deque(maxlen=CONTEXT_MESSAGES)
    dependencies: dict[str, tuple[int, dict[str, str]]] = {}

    try:
        async with asyncio.timeout(270), aclosing(
            history_updates(client, channel, subscribe=bool(pending))
        ) as updates:
            async for _ in updates:
                async for message in iter_messages(client, channel, after=position):
                    position += 1
                    recent.append((position, message))
                    sender = message["sender"]
                    if sender in required:
                        pending.discard(sender)
                        dependencies[sender] = (position, message)

                if not pending:
                    # Keep all dependency replies, then fill the remaining context with recent messages.
                    context = dict(dependencies.values())
                    for index, message in reversed(recent):
                        if len(context) >= CONTEXT_MESSAGES:
                            break
                        context[index] = message
                    return [context[index] for index in sorted(context)], position
    except TimeoutError as error:
        raise RuntimeError(f"Hết thời gian đọc #{channel} (chờ tin từ {', '.join(sorted(pending))}).") from error


async def main(args: argparse.Namespace) -> None:
    url = args.mcp_url or f"http://127.0.0.1:{args.mcp_port}/mcp"
    token = os.getenv("BUILD_MCP_TOKEN")
    if not token:
        raise RuntimeError("Set BUILD_MCP_TOKEN to a token with access to the channel.")
    async with connect_mcp(url, token) as client:
        if args.command == "history":
            if args.limit is None:
                history = [
                    message async for message in iter_messages(
                        client, args.channel, after=args.after_position
                    )
                ]
            else:
                history = await read_message_page(
                    client, args.channel, args.after_position, args.limit
                )
            print(json.dumps(history, ensure_ascii=False, indent=2))
            return

        if args.after:
            print(f"[{args.name}] Đang chờ tin từ {', '.join(args.after)} trong #{args.channel}.", flush=True)

        history, count = await read_history(client, args.channel, args.after)
        print(
            f"[{args.name}] Đã đọc {count} tin nhắn từ #{args.channel}, "
            f"đưa {len(history)} tin vào prompt.",
            flush=True,
        )
        reply = await asyncio.to_thread(generate_reply, args.model, args.instruction, history)
        arguments = {"channel": args.channel, "sender": args.name, "text": reply}
        if args.request_id is not None:
            arguments["request_id"] = args.request_id
        position = await call_tool(client, "post_message", arguments)
        print(f"[{args.name}] Tin nhắn #{position} từ {args.model}\n{reply}")


def run_cli(coroutine, parser: argparse.ArgumentParser) -> None:
    failure = None
    try:
        asyncio.run(coroutine)
    except* (OSError, RuntimeError, MCPError) as errors:
        error = errors
        while isinstance(error, BaseExceptionGroup) and len(error.exceptions) == 1:
            error = error.exceptions[0]
        failure = error

    if failure is not None:
        status = MCP_UNAVAILABLE_EXIT if isinstance(failure, MCPConnectionLost) else 1
        parser.exit(status, f"{failure}\n")


if __name__ == "__main__":
    watch_workflow_parent()
    parser = argparse.ArgumentParser(description="Run a local Ollama agent over MCP.")
    endpoint = parser.add_mutually_exclusive_group()
    endpoint.add_argument("--mcp-port", type=int, default=8765)
    endpoint.add_argument("--mcp-url", help="URL of an existing MCP Streamable HTTP endpoint.")
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="Read the channel, generate a reply, and post it.")
    run.add_argument("channel")
    run.add_argument("name")
    run.add_argument("--model", required=True)
    run.add_argument("--instruction", required=True)
    run.add_argument("--after", action="append", help="Wait for this sender. Repeat to require all senders.")
    run.add_argument("--request-id", help="Stable ID for posting this reply.")
    history = commands.add_parser("history", help="Read the channel without invoking a model.")
    history.add_argument("channel")
    history.add_argument("--after-position", type=int, default=0)
    history.add_argument("--limit", type=int, help="Read one page of 1–100 messages.")

    run_cli(main(parser.parse_args()), parser)
