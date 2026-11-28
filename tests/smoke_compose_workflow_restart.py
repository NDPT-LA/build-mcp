"""Verify the same Compose workflow survives a coordinator or Docker Desktop restart."""

import argparse
import json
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
STACK = ("postgres", "redis", "mcp-a", "mcp-b", SERVICE)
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


def container_states(container_ids):
    fields = "{{.Id}} {{.RestartCount}} {{json .State}}"
    try:
        result = subprocess.run(
            ["docker", "inspect", "-f", fields, *container_ids],
            cwd=ROOT, capture_output=True, text=True, timeout=10,
        )
    except subprocess.TimeoutExpired:
        return {}
    if result.returncode:
        return {}
    states = {}
    for line in result.stdout.splitlines():
        container_id, restarts, state_json = line.split(maxsplit=2)
        states[container_id] = {**json.loads(state_json), "RestartCount": int(restarts)}
    return states


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--docker-desktop", action="store_true", help="Restart Docker Desktop and its containers.")
    args = parser.parse_args()
    require(not compose("ps", "-q", SERVICE).stdout.strip(), "A durable workflow is already active.")
    compose("up", "-d", "--wait", "--wait-timeout", "60", "mcp-a", "mcp-b")
    run_id = uuid4().hex
    channel = f"ke-hoach-{run_id}"
    before = []
    started = Event()
    restart_finished = Event()
    expected_before = [(1, "user"), (2, "writer"), (3, "editor")]

    def before_cut():
        require(started.wait(30), "The durable workflow container did not start.")
        wait_for_editor(run_id)
        before.extend(history(channel))
        require(positions(before) == expected_before, "Unexpected history before coordinator crash.")

    def crash():
        if args.docker_desktop:
            print(f"{run_id}: restarting Docker Desktop with {positions(before)} already committed.", flush=True)
            subprocess.run(["docker", "desktop", "restart", "--timeout", "120"], cwd=ROOT, check=True, timeout=135)
            restart_finished.set()
            return
        print(f"{run_id}: killing the workflow process with {positions(before)} already committed.", flush=True)
        # Kill from inside so the engine observes an unexpected exit, rather than an operator stop.
        compose("exec", "-d", "-T", SERVICE, "python", "-c", KILL_COORDINATOR)
        restart_finished.set()

    with interrupt_on_reviewer(before_cut, crash) as (url, interrupted, _):
        env = {
            **os.environ, "BUILD_MCP_OLLAMA_URL": url, "MCP_WORKFLOW_ID": run_id,
            "MCP_WORKFLOW_PLAN": "plans/parallel-review.toml", "MCP_WORKFLOW_TASK": TASK,
        }
        compose("up", "-d", "--no-deps", SERVICE, env=env)
        completed = False
        try:
            container_ids = {name: compose("ps", "-a", "-q", name).stdout.strip() for name in STACK}
            require(all(container_ids.values()), "Could not identify every Compose service.")
            originals = container_states(container_ids.values())
            require(len(originals) == len(STACK), "Could not inspect every Compose service.")
            workflow_id = container_ids[SERVICE]
            # Give Docker time to start monitoring the process before injecting the crash.
            sleep(11)
            started.set()
            deadline = monotonic() + 240
            while monotonic() < deadline:
                states = container_states(container_ids.values())
                if len(states) == len(STACK) and all(
                    state["Running"] and state.get("Health", {}).get("Status", "healthy") == "healthy"
                    for state in states.values()
                ) and restart_finished.is_set():
                    restarted = {name for name, container_id in container_ids.items()
                                 if originals[container_id]["StartedAt"] != states[container_id]["StartedAt"]}
                    expected_restarts = set(STACK) if args.docker_desktop else {SERVICE}
                    if restarted == expected_restarts:
                        log = compose("logs", "--no-color", "--no-log-prefix", SERVICE).stdout
                        if f"Workflow {run_id} completed. Coordinator is idle." in log:
                            break
                sleep(1)
            else:
                raise RuntimeError(compose("logs", "--no-color", SERVICE).stdout)
            require(interrupted.is_set(), "The intended restart was not triggered.")
            if not args.docker_desktop:
                restarts = states[workflow_id]["RestartCount"]
                require(restarts == 1, f"Unexpected coordinator restart count: {restarts}.")
            completed = True
        finally:
            if not completed:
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
    print(f"{run_id}: restarted services={sorted(restarted)}, workers={sorted(workers)}.")
    print(f"Completed with exactly {positions(after)}.")


if __name__ == "__main__":
    main()
