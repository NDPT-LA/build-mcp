import asyncio
import io
import json
import socket
import subprocess
import sys
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import uuid4

from agent import MCPConnectionLost, call_tool, connect_mcp, read_history
from runs import RUN_LEASE_SECONDS, RunStore, load_plan
from storage import MessageStore
from workflow import DEFAULT_PLAN, ROOT, run_workflow, stop


class WorkflowTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.db_path = Path(self.enterContext(TemporaryDirectory())) / "history.sqlite3"
        self.roles = load_plan(DEFAULT_PLAN)

    def test_lease_expiry_and_stale_release(self):
        store = RunStore(self.db_path)
        run = store.create("Task", self.roles)
        self.assertEqual(store.status(run)["status"], "pending")
        with patch("runs.time", return_value=100):
            first = store.claim(run.id)
            self.assertEqual(store.status(run)["status"], "running")
            with self.assertRaisesRegex(RuntimeError, "tiến trình khác"):
                store.claim(run.id)

        with patch("runs.time", return_value=100 + RUN_LEASE_SECONDS + 1):
            self.assertEqual(store.status(run)["status"], "interrupted")
            second = store.claim(run.id)
            self.assertFalse(store.renew(run.id, first))
            store.release(run.id, first, "Stale error")
            self.assertEqual(store.status(run)["status"], "running")
            store.release(run.id, second, "Worker stopped")
            self.assertEqual(store.status(run)["last_error"], "Worker stopped")
            self.assertEqual(store.status(run)["status"], "failed")

    async def test_resume_skips_existing_reply_and_status_works_offline(self):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]

        children = []
        interrupt = True

        async def fake_agent(agent_url, run, role, token):
            children.append(role.name)
            async with connect_mcp(agent_url, token) as client:
                await read_history(client, run.channel, role.after)
                if role.name == "reviewer" and interrupt:
                    raise RuntimeError("Agent reviewer stopped.")
                await call_tool(client, "post_message", {
                    "channel": run.channel, "sender": role.name, "text": role.name + " reply",
                    "request_id": run.request_id(role.name),
                })

        output = io.StringIO()
        with (
            patch("workflow.run_agent", side_effect=fake_agent),
            patch("workflow.wait_for_mcp") as wait_for_mcp,
            redirect_stdout(output),
        ):
            with self.assertRaises(ExceptionGroup):
                await run_workflow("Task", port, self.db_path, recovery_timeout=10)
            wait_for_mcp.assert_not_awaited()
            run_id = output.getvalue().splitlines()[0].removeprefix("Run ID: ")
            store = RunStore(self.db_path)
            run = store.get(run_id)
            failed = store.status(run)
            self.assertEqual(failed["status"], "failed")
            self.assertEqual(failed["next_agent"], "reviewer")
            self.assertEqual(failed["steps"][1]["position"], 2)

            children.clear()
            interrupt = False
            await run_workflow(None, port, self.db_path, resume=run_id)
            self.assertCountEqual(children, ["reviewer", "tester"])

            children.clear()
            await run_workflow(None, port, self.db_path, resume=run_id)
            self.assertEqual(children, [])

        self.assertEqual(
            [message.sender for message in MessageStore(self.db_path).read(run.channel, 0, None)],
            ["user", "writer", "reviewer", "tester"],
        )
        status = subprocess.check_output(
            [sys.executable, str(ROOT / "workflow.py"), "--db", str(self.db_path), "--status", run_id],
            text=True, timeout=10,
        )
        self.assertEqual(json.loads(status)["status"], "completed")
        self.assertIsNone(json.loads(status)["next_agent"])

    async def test_recovery_timeout_preserves_checkpoint_and_releases_claim(self):
        store = RunStore(self.db_path)
        run = store.create("Task", self.roles)
        messages = MessageStore(self.db_path)
        messages.append(run.channel, "user", run.task, request_id=run.request_id("user"))

        with socket.socket() as unavailable, redirect_stdout(io.StringIO()):
            unavailable.bind(("127.0.0.1", 0))
            port = unavailable.getsockname()[1]
            with self.assertRaises(ExceptionGroup):
                await run_workflow(
                    None, port, self.db_path, resume=run.id,
                    mcp_urls=[f"http://127.0.0.1:{port}/mcp"], recovery_timeout=1,
                )

        checkpoint = store.status(run)
        self.assertEqual(checkpoint["status"], "failed")
        self.assertIn("MCP recovery timed out", checkpoint["last_error"])
        self.assertEqual(checkpoint["next_agent"], "writer")
        self.assertEqual(messages.last_position(run.channel), 1)
        self.assertTrue(store.claim(run.id))

    def test_run_checkpoints_follow_request_ids(self):
        store = RunStore(self.db_path)
        run = store.create("Task", self.roles)
        messages = MessageStore(self.db_path)
        messages.append(run.channel, "writer", "A message without the run checkpoint.")
        messages.append(run.channel, "user", run.task, request_id=run.request_id("user"))
        self.assertEqual(store.status(run)["next_agent"], "writer")
        self.assertIsNone(store.status(run)["steps"][1]["position"])

    def test_loads_legacy_single_dependency_from_checkpoint(self):
        store = RunStore(self.db_path)
        run = store.create("Task", self.roles)
        with store.database.connection() as db:
            stored = json.loads(db.execute("SELECT plan FROM workflow_runs WHERE id = ?", (run.id,)).fetchone()[0])
            for role in stored:
                role["after"] = role["after"][0]
            db.execute("UPDATE workflow_runs SET plan = ? WHERE id = ?", (json.dumps(stored), run.id))
        self.assertEqual(store.get(run.id), run)

    async def test_stable_run_id_reuses_the_original_plan_and_completed_steps(self):
        store = RunStore(self.db_path)
        run_id = uuid4().hex
        run = store.open_or_create(run_id, "Task", self.roles)
        self.assertEqual(store.open_or_create(run_id, "Task", self.roles[:1]), run)
        messages = MessageStore(self.db_path)
        for sender in ("user", *(role.name for role in self.roles)):
            messages.append(run.channel, sender, "Saved reply", request_id=run.request_id(sender))

        with patch("workflow.run_agent") as worker, redirect_stdout(io.StringIO()):
            await run_workflow(
                run.task, 8766, self.db_path, run_id=run_id,
                plan=self.db_path.with_name("unavailable.toml"),
            )
            worker.assert_not_awaited()
        self.assertEqual(store.status(run)["status"], "completed")
        self.assertEqual(messages.last_position(run.channel), 4)
        with self.assertRaisesRegex(RuntimeError, "different task"):
            await run_workflow("Different task", 8766, self.db_path, run_id=run_id)

    async def test_durable_coordinator_stays_idle_with_a_completed_run(self):
        store = RunStore(self.db_path)
        run = store.create("Task", self.roles)
        messages = MessageStore(self.db_path)
        for sender in ("user", *(role.name for role in self.roles)):
            messages.append(run.channel, sender, "Saved reply", request_id=run.request_id(sender))

        process = await asyncio.create_subprocess_exec(
            sys.executable, str(ROOT / "workflow.py"), "--db", str(self.db_path),
            "--run-id", run.id, "--stay-running", stdout=asyncio.subprocess.PIPE,
        )
        self.addAsyncCleanup(stop, process)
        marker = f"Workflow {run.id} completed. Coordinator is idle.\n".encode()
        async with asyncio.timeout(5):
            output = await process.stdout.readuntil(marker)
        self.assertNotIn(b"Worker PID", output)
        self.assertIsNone(process.returncode)
        self.assertEqual(messages.last_position(run.channel), 4)

    def test_plan_rejects_unknown_dependencies_and_cycles(self):
        plan = self.db_path.with_suffix(".toml")
        for target, message in (("missing", "Unknown dependencies"), ("writer", "dependency cycle")):
            with self.subTest(target=target):
                plan.write_text(
                    f'[[roles]]\nname = "writer"\nmodel = "local"\ninstruction = "Draft"\nafter = ["{target}"]\n',
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(RuntimeError, message):
                    load_plan(plan)

    async def test_parallel_plan_waits_for_both_branches_and_skips_committed_editor(self):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]

        workers = []
        both_ready = asyncio.Event()
        editor_committed = asyncio.Event()
        tester_inputs = []
        store = RunStore(self.db_path)

        async def fake_agent(url, run, role, token):
            workers.append(role.name)
            async with connect_mcp(url, token) as client:
                replies, _ = await read_history(client, run.channel, role.after)
                if role.name == "technical-reviewer" and workers.count(role.name) == 1:
                    self.assertEqual(store.status(run)["ready_agents"], ["technical-reviewer", "editor"])
                    both_ready.set()
                    await editor_committed.wait()
                    self.assertEqual(store.status(run)["ready_agents"], ["technical-reviewer"])
                    self.assertEqual(tester_inputs, [])
                    raise MCPConnectionLost("test connection loss after editor committed")
                if role.name == "tester":
                    tester_inputs.append({reply["sender"] for reply in replies})
                if role.name == "editor":
                    await both_ready.wait()
                await call_tool(client, "post_message", {
                    "channel": run.channel, "sender": role.name, "text": f"{role.name} reply",
                    "request_id": run.request_id(role.name),
                })
                if role.name == "editor":
                    editor_committed.set()

        output = io.StringIO()
        with patch("workflow.run_agent", side_effect=fake_agent), redirect_stdout(output):
            async with asyncio.timeout(12):
                await run_workflow(
                    "Task", port, self.db_path, recovery_timeout=8,
                    plan=ROOT / "plans" / "parallel-review.toml",
                )

        run_id = output.getvalue().splitlines()[0].removeprefix("Run ID: ")
        run = store.get(run_id)
        self.assertEqual(store.status(run)["status"], "completed")
        self.assertCountEqual(workers, ["writer", "technical-reviewer", "editor", "tester",
                                        "technical-reviewer", "tester"])
        self.assertEqual(tester_inputs, [{"user", "writer", "technical-reviewer", "editor"}])
        self.assertEqual(
            [message.sender for message in MessageStore(self.db_path).read(run.channel, 0, None)],
            ["user", "writer", "editor", "technical-reviewer", "tester"],
        )
