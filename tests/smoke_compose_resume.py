"""Interrupt the reviewer during real Ollama inference and verify Compose recovery."""

import argparse
import json
import re
import subprocess
from contextlib import contextmanager
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import monotonic, sleep

ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ("run", "--rm", "--no-deps", "-T")
REVIEWER_MODEL = "llama3.2:3b"
TASK = "Thiết kế CLI ghi chú offline và kiểm thử trường hợp trùng tiêu đề."


def compose(*args, input_text=None, env=None):
    result = subprocess.run(
        ["docker", "compose", *args], cwd=ROOT, input=input_text, capture_output=True,
        text=True, timeout=360, env=env,
    )
    if result.returncode:
        raise RuntimeError(f"docker compose {' '.join(args)} failed:\n{result.stdout}{result.stderr}")
    return result


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def stop_mcp_b():
    print("Ollama streamed the first reviewer text. Stopping mcp-b.", flush=True)
    compose("kill", "-s", "SIGKILL", "mcp-b")


@contextmanager
def interrupt_on_reviewer(before_cut, cut=stop_mcp_b):
    interrupted = Event()
    reviewer_replied = Event()

    class OllamaProxy(BaseHTTPRequestHandler):
        def do_POST(self):
            if self.path != "/api/chat":
                self.send_error(404)
                return

            try:
                payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                is_reviewer = payload["model"] == REVIEWER_MODEL
                if is_reviewer:
                    payload["stream"] = True

                conn = HTTPConnection("127.0.0.1", 11434, timeout=120)
                try:
                    conn.request("POST", self.path, json.dumps(payload), {"Content-Type": "application/json"})
                    response = conn.getresponse()
                    status = response.status
                    body = self.collect_review(response) if is_reviewer and status == 200 else response.read()
                finally:
                    conn.close()
            except Exception as error:
                self.send_error(502, explain=str(error))
                return

            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                return
            if is_reviewer and status == 200:
                reviewer_replied.set()

        def collect_review(self, response):
            content = []
            for line in response:
                chunk = json.loads(line)
                if fragment := chunk.get("message", {}).get("content"):
                    if not chunk.get("done") and not interrupted.is_set():
                        before_cut()
                        interrupted.set()
                        cut()
                    content.append(fragment)
                if chunk.get("done"):
                    chunk["message"]["content"] = "".join(content)
                    return json.dumps(chunk).encode()
            raise RuntimeError("Ollama ended the reviewer stream before reporting completion.")

        def log_message(self, *_args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), OllamaProxy) as proxy:
        thread = Thread(target=proxy.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://host.docker.internal:{proxy.server_port}", interrupted, reviewer_replied
        finally:
            proxy.shutdown()
            thread.join()


def status(run_id):
    return json.loads(compose(*WORKFLOW, "workflow", "--status", run_id).stdout)


def history(channel):
    query = """
        SELECT COALESCE(json_agg(m ORDER BY m.position), '[]')
        FROM (
            SELECT position, sender, text FROM messages WHERE channel = :'channel'
        ) AS m;
    """
    return json.loads(compose(
        "exec", "-T", "postgres", "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-v", f"channel={channel}",
        "-U", "build_mcp", "-d", "build_mcp", input_text=query,
    ).stdout)


def positions(rows):
    return [(row["position"], row["sender"]) for row in rows]


def wait_for_recovery(process, log_path):
    deadline = monotonic() + 180
    while monotonic() < deadline:
        log = log_path.read_text(encoding="utf-8")
        if match := re.search(r"^Waiting for MCP recovery for run ([0-9a-f]{32})\.$", log, re.MULTILINE):
            return match[1]
        if process.poll() is not None:
            break
        sleep(0.2)
    raise RuntimeError(f"Workflow did not wait for MCP recovery:\n{log_path.read_text(encoding='utf-8')}")


def wait_for_editor(run_id):
    deadline = monotonic() + 60
    while monotonic() < deadline:
        if any(row["sender"] == "editor" for row in history(f"ke-hoach-{run_id}")):
            print("Editor committed while the reviewer reply was still in flight.", flush=True)
            return
        sleep(0.3)
    raise RuntimeError("Editor did not commit while technical-reviewer was still running.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--parallel", action="store_true", help="Interrupt the parallel review plan.")
    args = parser.parse_args()
    reviewer = "technical-reviewer" if args.parallel else "reviewer"
    expected_before = [(1, "user"), (2, "writer")]
    if args.parallel:
        expected_before.append((3, "editor"))
    options = ("--plan", "plans/parallel-review.toml") if args.parallel else ()
    compose("up", "-d", "--wait", "--wait-timeout", "60", "mcp-a", "mcp-b")
    with TemporaryDirectory() as directory:
        log_path = Path(directory) / "workflow.log"

        def before_cut():
            if args.parallel:
                log = log_path.read_text(encoding="utf-8")
                run_id = re.search(r"^Run ID: ([0-9a-f]{32})$", log, re.MULTILINE)
                require(run_id, "Could not identify the run waiting for editor.")
                wait_for_editor(run_id[1])

        with (
            interrupt_on_reviewer(before_cut) as (url, interrupted, reviewer_replied),
            log_path.open("w", encoding="utf-8") as output,
        ):
            process = subprocess.Popen(
                ["docker", "compose", *WORKFLOW, "-e", f"BUILD_MCP_OLLAMA_URL={url}", "workflow", *options, TASK],
                cwd=ROOT, stdout=output, stderr=subprocess.STDOUT,
            )
            try:
                try:
                    run_id = wait_for_recovery(process, log_path)
                    require(interrupted.is_set(), "Expected an interrupted MCP connection.")
                    if not args.parallel:
                        require(reviewer_replied.is_set(), "Expected an Ollama reviewer reply before retrying.")
                    stopped = status(run_id)
                    before = history(stopped["channel"])
                    require(stopped["status"] == "running" and stopped["ready_agents"] == [reviewer],
                            f"Unexpected checkpoint while mcp-b was down: {stopped}")
                    require(positions(before) == expected_before, "Unexpected history before recovery.")
                    print(f"{run_id}: waiting for mcp-b, next={reviewer}, {positions(before)}", flush=True)
                finally:
                    compose("up", "-d", "--wait", "--wait-timeout", "60", "mcp-b")
                require(process.wait(timeout=180) == 0,
                        f"Automatic recovery failed:\n{log_path.read_text(encoding='utf-8')}")
            finally:
                if process.poll() is None:
                    process.terminate()
                    process.wait(timeout=10)
        log = log_path.read_text(encoding="utf-8")

    run_ids = re.findall(r"^Run ID: ([0-9a-f]{32})$", log, re.MULTILINE)
    require(run_ids == [run_id], f"Expected exactly one run ID: {run_ids}")
    marker = f"MCP ready. Continuing run {run_id} from PostgreSQL or SQLite checkpoints."
    require(marker in log, f"Missing automatic continuation for {run_id}.")
    resumed_log = log.split(marker, 1)[1]
    workers = re.findall(r"^\[([^\]]+)\] Worker PID \d+$", resumed_log, re.MULTILINE)
    require(sorted(workers) == sorted([reviewer, "tester"]), f"Unexpected workers after recovery: {workers}")
    finished = status(run_id)
    after = history(finished["channel"])
    require(finished["status"] == "completed" and finished["channel"] == stopped["channel"],
            f"Unexpected checkpoint after recovery: {finished}")
    expected = expected_before + [(len(before) + 1, reviewer), (len(before) + 2, "tester")]
    require(positions(after) == expected and after[:len(before)] == before, "Missing, duplicated or changed messages.")

    print(f"{run_id}: completed, workers={sorted(workers)}, messages={positions(after)}")
    print("The original workflow process finished without a --resume command or duplicate messages.")


if __name__ == "__main__":
    main()
