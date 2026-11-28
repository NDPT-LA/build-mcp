import json
from dataclasses import asdict, dataclass
from pathlib import Path
from time import time
from uuid import uuid4

from database import Database, as_database

RUN_LEASE_SECONDS = 10


@dataclass(frozen=True)
class Role:
    name: str
    model: str
    after: str
    instruction: str


@dataclass(frozen=True)
class WorkflowRun:
    id: str
    channel: str
    task: str
    roles: tuple[Role, ...]

    def request_id(self, sender: str) -> str:
        return f"workflow:{self.id}:{sender}"


class RunStore:
    def __init__(self, source: Database | Path) -> None:
        self.database = as_database(source)

    def create(self, task: str, roles: tuple[Role, ...]) -> WorkflowRun:
        run_id = uuid4().hex
        run = WorkflowRun(run_id, f"ke-hoach-{run_id}", task, roles)
        plan = json.dumps([asdict(role) for role in roles], ensure_ascii=False)
        with self.database.connection() as db:
            db.execute(
                "INSERT INTO workflow_runs (id, channel, task, plan) VALUES (?, ?, ?, ?)",
                (run.id, run.channel, run.task, plan),
            )
        return run

    def get(self, run_id: str) -> WorkflowRun:
        with self.database.connection() as db:
            row = db.execute(
                "SELECT channel, task, plan FROM workflow_runs WHERE id = ?", (run_id,)
            ).fetchone()
        if row is None:
            raise RuntimeError(f"Không tìm thấy workflow {run_id}. Hãy kiểm tra run_id và cấu hình cơ sở dữ liệu.")
        channel, task, plan = row
        return WorkflowRun(run_id, channel, task, tuple(Role(**role) for role in json.loads(plan)))

    def status(self, run: WorkflowRun) -> dict:
        with self.database.connection() as db:
            if db.postgres:
                db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            else:
                db.execute("BEGIN")
            now = db.server_time() if db.postgres else time()
            started, lease_until, last_error = db.execute(
                "SELECT started, lease_until, last_error FROM workflow_runs WHERE id = ?", (run.id,)
            ).fetchone()
            positions = {
                sender: position
                for sender, request_id, position in db.execute(
                    "SELECT sender, request_id, position FROM message_requests WHERE channel = ?",
                    (run.channel,),
                )
                if request_id == run.request_id(sender)
            }

        senders = ["user", *(role.name for role in run.roles)]
        next_agent = next((sender for sender in senders if sender not in positions), None)
        if next_agent is None:
            state = "completed"
        elif lease_until > now:
            state = "running"
        elif last_error is not None:
            state = "failed"
        elif started:
            state = "interrupted"
        else:
            state = "pending"

        return {
            "run_id": run.id,
            "channel": run.channel,
            "status": state,
            "next_agent": next_agent,
            "last_error": last_error if state == "failed" else None,
            "steps": [
                {
                    "agent": sender,
                    "status": "completed" if sender in positions else "pending",
                    "position": positions.get(sender),
                }
                for sender in senders
            ],
        }

    def claim(self, run_id: str) -> str:
        token = uuid4().hex
        with self.database.connection() as db:
            now = db.server_time() if db.postgres else time()
            updated = db.execute(
                """
                UPDATE workflow_runs
                SET started = 1, lease_owner = ?, lease_until = ?, last_error = NULL
                WHERE id = ? AND lease_until <= ?
                """,
                (token, now + RUN_LEASE_SECONDS, run_id, now),
            ).rowcount
        if not updated:
            raise RuntimeError(f"Workflow {run_id} đang được một tiến trình khác điều phối.")
        return token

    def renew(self, run_id: str, token: str) -> bool:
        with self.database.connection() as db:
            now = db.server_time() if db.postgres else time()
            updated = db.execute(
                """
                UPDATE workflow_runs SET lease_until = ?
                WHERE id = ? AND lease_owner = ? AND lease_until > ?
                """,
                (now + RUN_LEASE_SECONDS, run_id, token, now),
            ).rowcount
        return updated == 1

    def release(self, run_id: str, token: str, last_error: str | None) -> None:
        with self.database.connection() as db:
            db.execute(
                """
                UPDATE workflow_runs SET lease_owner = NULL, lease_until = 0, last_error = ?
                WHERE id = ? AND lease_owner = ?
                """,
                (last_error, run_id, token),
            )
