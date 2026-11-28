"""Crash a Compose workflow coordinator and verify Docker resumes the same run."""

import os
import re
import subprocess
from threading import Event
from time import monotonic, sleep
from uuid import uuid4

from smoke_compose_resume import (
    ROOT, TASK, compose, history, interrupt_on_reviewer, positions, require, status, wait_for_editor,
)

SERVICE = "durable-workflow"
KILL_COORDINATOR = """
import os
import signal
from pathlib import Path

children = Path("/proc/1/task/1/children").read_text().split()
controllers = [
    int(pid) for pid in children
    if Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\\0")[:2] == [b"python", b"workflow.py"]
]
if len(controllers) != 1:
    raise SystemExit("Expected exactly one workflow controller")
os.kill(controllers[0], signal.SIGKILL)
"""


def container_state(container_id):
    return subprocess.check_output(
        ["docker", "inspect", "-f", "{{.RestartCount}} {{.State.Status}} {{.State.ExitCode}}", container_id],
        cwd=ROOT, text=True, timeout=10,
    ).split()


def main():
    require(not compose("ps", "-q", SERVICE).stdout.strip(), "A durable workflow is already active.")
    compose("up", "-d", "--wait", "--wait-timeout", "60", "mcp-a", "mcp-b")
    run_id = uuid4().hex
    channel = f"ke-hoach-{run_id}"
    before = []
    started = Event()
    expected_before = [(1, "user"), (2, "writer"), (3, "editor")]

    def before_cut():
        require(started.wait(30), "The durable workflow container did not start.")
        wait_for_editor(run_id)
        before.extend(history(channel))
        require(positions(before) == expected_before, "Unexpected history before coordinator crash.")

    def crash():
        print(f"{run_id}: killing the workflow process with {positions(before)} already committed.", flush=True)
        # Kill from inside so the engine observes an unexpected exit, rather than an operator stop.
        compose("exec", "-d", "-T", SERVICE, "python", "-c", KILL_COORDINATOR)

    with interrupt_on_reviewer(before_cut, crash) as (url, interrupted, _):
        env = {
            **os.environ, "BUILD_MCP_OLLAMA_URL": url, "MCP_WORKFLOW_ID": run_id,
            "MCP_WORKFLOW_PLAN": "plans/parallel-review.toml", "MCP_WORKFLOW_TASK": TASK,
        }
        compose("up", "-d", "--no-deps", SERVICE, env=env)
        container_id = compose("ps", "-a", "-q", SERVICE).stdout.strip()
        require(container_id, "Could not identify the durable workflow container.")
        try:
            # Give Docker time to start monitoring the process before injecting the crash.
            sleep(11)
            started.set()
            deadline = monotonic() + 150
            while monotonic() < deadline:
                restarts, state, exit_code = container_state(container_id)
                if state == "exited" and exit_code == "0":
                    break
                sleep(0.5)
            else:
                raise RuntimeError(compose("logs", "--no-color", SERVICE).stdout)
            require(interrupted.is_set() and restarts == "1", f"Expected one Docker restart, observed {restarts}.")
        finally:
            if container_state(container_id)[1] != "exited":
                compose("stop", SERVICE)

    log = compose("logs", "--no-color", "--no-log-prefix", SERVICE).stdout
    run_ids = re.findall(r"^Run ID: ([0-9a-f]{32})$", log, re.MULTILINE)
    require(run_ids == [run_id, run_id], f"Unexpected run IDs in the two coordinators: {run_ids}")
    resumed_log = log.rsplit(f"Run ID: {run_id}", 1)[1]
    if f"Waiting for previous coordinator lease for run {run_id}." in resumed_log:
        print("The replacement coordinator waited for the previous lease to expire.")
    workers = re.findall(r"^\[([^\]]+)\] Worker PID \d+$", resumed_log, re.MULTILINE)
    require(sorted(workers) == ["technical-reviewer", "tester"], f"Unexpected workers after restart: {workers}")
    final = status(run_id)
    after = history(channel)
    require(final["status"] == "completed" and final["channel"] == channel, f"Unexpected final state: {final}")
    expected = expected_before + [(4, "technical-reviewer"), (5, "tester")]
    require(positions(after) == expected and after[:len(before)] == before,
            "Missing, duplicated or changed messages.")
    print(f"{run_id}: Docker restarted the same container once, workers={sorted(workers)}.")
    print(f"Completed with exactly {positions(after)}.")


if __name__ == "__main__":
    main()
