import json
import tomllib
from dataclasses import asdict, dataclass
from graphlib import CycleError, TopologicalSorter
from pathlib import Path
from time import time
from uuid import uuid4

from database import Database, as_database

RUN_LEASE_SECONDS = 10


class RunClaimBusy(RuntimeError):
    """Another coordinator still holds the run lease."""


@dataclass(frozen=True)
class Role:
    name: str
    model: str
    after: tuple[str, ...]
    instruction: str


def load_plan(path: Path) -> tuple[Role, ...]:
    try:
        with path.open("rb") as source:
            plan = tomllib.load(source)
    except (OSError, tomllib.TOMLDecodeError) as error:
        raise RuntimeError(f"Cannot read workflow plan {path}: {error}") from error

    entries = plan.get("roles")
    if set(plan) != {"roles"} or not isinstance(entries, list) or not entries:
        raise RuntimeError("A workflow plan must contain one or more [[roles]] tables.")

    roles = []
    names = {"user"}
    for index, entry in enumerate(entries, start=1):
        if not isinstance(entry, dict) or set(entry) != {"name", "model", "instruction", "after"}:
            raise RuntimeError(f"Role {index} requires name, model, instruction and after.")
        name, model, instruction = (entry[key] for key in ("name", "model", "instruction"))
        if not all(isinstance(value, str) and value.strip() and "\0" not in value
                   for value in (name, model, instruction)):
            raise RuntimeError(f"Role {index} requires nonempty name, model and instruction strings.")
        if name != name.strip() or name in names:
            raise RuntimeError(f"Invalid or duplicate role name: {name!r}.")
        after = entry["after"]
        if not isinstance(after, list) or not after or not all(isinstance(item, str) for item in after):
            raise RuntimeError(f"Role {name!r} requires a nonempty list of dependencies in after.")
        if len(after) != len(set(after)):
            raise RuntimeError(f"Role {name!r} has duplicate dependencies.")
        names.add(name)
        roles.append(Role(name, model, tuple(after), instruction))

    for role in roles:
        if missing := set(role.after) - names:
            raise RuntimeError(f"Unknown dependencies for role {role.name!r}: {', '.join(sorted(missing))}.")
    try:
        TopologicalSorter({role.name: role.after for role in roles}).prepare()
    except CycleError as error:
        raise RuntimeError(f"Workflow plan contains a dependency cycle: {' → '.join(error.args[1])}.") from error
    return tuple(roles)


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
        return self.open_or_create(uuid4().hex, task, roles)

    def open_or_create(self, run_id: str, task: str, roles: tuple[Role, ...]) -> WorkflowRun:
        run = WorkflowRun(run_id, f"ke-hoach-{run_id}", task, roles)
        plan = json.dumps([asdict(role) for role in roles], ensure_ascii=False)
        with self.database.connection() as db:
            inserted = db.execute(
                """
                INSERT INTO workflow_runs (id, channel, task, plan) VALUES (?, ?, ?, ?)
                ON CONFLICT (id) DO NOTHING
                """,
                (run.id, run.channel, run.task, plan),
            ).rowcount
        return run if inserted else self.get(run_id)

    def get(self, run_id: str) -> WorkflowRun:
        run = self.find(run_id)
        if run is None:
            raise RuntimeError(f"Không tìm thấy workflow {run_id}. Hãy kiểm tra run_id và cấu hình cơ sở dữ liệu.")
        return run

    def find(self, run_id: str) -> WorkflowRun | None:
        with self.database.connection() as db:
            row = db.execute(
                "SELECT channel, task, plan FROM workflow_runs WHERE id = ?", (run_id,)
            ).fetchone()
        if row is None:
            return None
        channel, task, plan = row
        roles = []
        for entry in json.loads(plan):
            after = entry["after"]
            # Existing runs saved a single dependency as a string.
            entry["after"] = (after,) if isinstance(after, str) else tuple(after)
            roles.append(Role(**entry))
        return WorkflowRun(run_id, channel, task, tuple(roles))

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
        ready_agents = ["user"] if "user" not in positions else []
        ready_agents.extend(
            role.name for role in run.roles
            if role.name not in positions and all(sender in positions for sender in role.after)
        )
        if all(sender in positions for sender in senders):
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
            "next_agent": next(iter(ready_agents), None),
            "ready_agents": ready_agents,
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
            raise RunClaimBusy(f"Workflow {run_id} đang được một tiến trình khác điều phối.")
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
