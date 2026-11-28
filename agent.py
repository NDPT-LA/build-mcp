import argparse
import asyncio
import json
from contextlib import closing
from http.client import HTTPConnection

from mcp.client import Client
from mcp.shared.exceptions import MCPError

def generate_reply(model: str, instruction: str, history: list[dict[str, str]]) -> str:
    prompt = "Lịch sử kênh (JSON):\n" + json.dumps(history, ensure_ascii=False)
    body = json.dumps(
        {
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
    )

    with closing(HTTPConnection("127.0.0.1", 11434, timeout=120)) as ollama:
        ollama.request("POST", "/api/chat", body, {"Content-Type": "application/json"})
        response = ollama.getresponse()
        data = json.load(response)

    if response.status != 200:
        raise RuntimeError(f"Ollama HTTP {response.status}: {data.get('error', 'unknown error')}")

    reply = data["message"]["content"].strip()
    if not reply:
        raise RuntimeError(f"Ollama model {model} returned an empty reply.")
    return reply


async def call_tool(client: Client, name: str, arguments: dict[str, str]):
    result = await client.call_tool(name, arguments)
    if result.is_error or result.structured_content is None:
        raise RuntimeError(f"{name}: {result.model_dump_json(by_alias=True)}")
    return result.structured_content["result"]


async def read_history(client: Client, channel: str, after: str | None):
    try:
        async with asyncio.timeout(270):
            while True:
                history = await call_tool(client, "read_messages", {"channel": channel})
                if after is None or any(message["sender"] == after for message in history):
                    return history
                await asyncio.sleep(1)
    except TimeoutError as error:
        raise RuntimeError(f"Hết thời gian đọc #{channel} (chờ tin từ {after}).") from error


async def main(args: argparse.Namespace) -> None:
    if args.after is not None:
        print(f"[{args.name}] Đang chờ tin từ {args.after} trong #{args.channel}.", flush=True)

    url = f"http://127.0.0.1:{args.mcp_port}/mcp"
    async with Client(url, read_timeout_seconds=10) as client:
        history = await read_history(client, args.channel, args.after)

        if args.command == "history":
            print(json.dumps(history, ensure_ascii=False, indent=2))
            return

        print(f"[{args.name}] Đã đọc {len(history)} tin nhắn từ #{args.channel}.", flush=True)
        reply = await asyncio.to_thread(generate_reply, args.model, args.instruction, history)
        position = await call_tool(
            client, "post_message", {"channel": args.channel, "sender": args.name, "text": reply}
        )
        print(f"[{args.name}] Tin nhắn #{position} từ {args.model}\n{reply}")


def run_cli(coroutine, parser: argparse.ArgumentParser) -> None:
    failure = None
    try:
        asyncio.run(coroutine)
    except* (OSError, RuntimeError, MCPError) as errors:
        error = errors
        while isinstance(error, BaseExceptionGroup) and len(error.exceptions) == 1:
            error = error.exceptions[0]
        failure = str(error)

    if failure is not None:
        parser.exit(1, f"{failure}\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run a local Ollama agent over MCP.")
    parser.add_argument("--mcp-port", type=int, default=8765)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="Read the channel, generate a reply, and post it.")
    run.add_argument("channel")
    run.add_argument("name")
    run.add_argument("--model", required=True)
    run.add_argument("--instruction", required=True)
    run.add_argument("--after", help="Wait for a message from this sender before replying.")
    history = commands.add_parser("history", help="Read the channel without invoking a model.")
    history.add_argument("channel")
    history.set_defaults(after=None)

    run_cli(main(parser.parse_args()), parser)
