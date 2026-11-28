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

from agent import call_tool, connect_mcp, read_history
from runs import RUN_LEASE_SECONDS, RunStore
from storage import MessageStore
from workflow import ROLES, ROOT, run_workflow


class WorkflowTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.db_path = Path(self.enterContext(TemporaryDirectory())) / "history.sqlite3"

    def test_lease_expiry_and_stale_release(self):
        store = RunStore(self.db_path)
        run = store.create("Task", ROLES)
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
        run = store.create("Task", ROLES)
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
        run = store.create("Task", ROLES)
        messages = MessageStore(self.db_path)
        messages.append(run.channel, "writer", "A message without the run checkpoint.")
        messages.append(run.channel, "user", run.task, request_id=run.request_id("user"))
        self.assertEqual(store.status(run)["next_agent"], "writer")
        self.assertIsNone(store.status(run)["steps"][1]["position"])
