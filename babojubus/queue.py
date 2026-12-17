import hashlib
import json
import secrets
import sqlite3
import time
from collections.abc import Callable
from pathlib import PurePosixPath
from typing import Annotated, Any, Final, Literal, NamedTuple, TypedDict, get_args

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator

from .errors import BridgeRejection, PublicBridgeError

from . import _notifications
from ._encoding import encoded as encoded
from ._notifications import NotificationStatus
from ._storage import SCHEMA as SCHEMA, _Store
from .config import identifier


Clock = Callable[[], float]
Parallelism = 6
MAX_TASK_PATHS = 100
Instruction = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=16000)]
Effort = Literal["medium", "high"]
TerminalOutcome = Literal["completed", "unverified", "blocked"]
TaskState = Literal["queued", "claimed"] | TerminalOutcome
TERMINAL_STATES: Final[frozenset[str]] = frozenset(get_args(TerminalOutcome))


def validate_path(path: str):
    relative = PurePosixPath(path)
    if (
        relative.is_absolute() or not relative.parts or str(relative) != path
        or ".." in relative.parts or "\\" in path or any(ord(char) < 32 for char in path)
    ):
        raise ValueError("allowed_paths must contain normalized project-relative file paths.")


class Task(BaseModel):
    model_config = ConfigDict(extra="forbid")
    role: Literal["reviewer", "design-checker"] = Field(
        description="reviewer: findings, impact and file:line; design-checker: blockers, alternatives and notes.",
    )
    project: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=160)] = Field(
        description="Project label only; not a repository locator or access grant.",
    )
    instruction: Instruction = Field(
        description="Authorized objective and reporting contract; cannot expand external access or approve a repository, commit or path.",
    )
    model: Literal["gpt-6.3-astra"] = Field(default="gpt-6.3-astra", description="Requested model, not execution evidence.")
    effort: Effort = Field(default="high", description="Requested reasoning effort, not execution evidence.")
    allowed_paths: list[str] = Field(
        min_length=1, max_length=MAX_TASK_PATHS,
        description="1–100 unique normalized project-relative POSIX paths limiting artifact keys; not a permission boundary or sandbox and does not restrict independent access.",
    )
    artifacts: dict[str, str] = Field(
        min_length=1, max_length=MAX_TASK_PATHS,
        description="1–100 supplied untrusted primary review inputs keyed by allowed_paths; subset allowed, at most 512 KiB combined UTF-8.",
    )

    @model_validator(mode="after")
    def validate_artifacts(self):
        if len(set(self.allowed_paths)) != len(self.allowed_paths):
            raise ValueError("allowed_paths contains duplicates.")
        for path in self.allowed_paths:
            validate_path(path)
        if set(self.artifacts) - set(self.allowed_paths):
            raise ValueError("Every artifact must be within the exact list of allowed_paths.")
        if sum(len(content.encode()) for content in self.artifacts.values()) > 512 * 1024:
            raise ValueError("Keep the task's text artifacts within 512 KiB.")
        return self


class Result(BaseModel):
    model_config = ConfigDict(extra="forbid")
    outcome: TerminalOutcome = Field(
        description="completed requires a substantive answer with verified matching execution evidence. "
        "Use unverified for an answer without complete matching evidence. "
        "Use blocked only when unable to produce the requested answer.",
    )
    body: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=100000)] = Field(
        description="Substantive findings or the blocker and any partial findings. "
        "Report start, answer, sources used, conflicts or limits, and evidence verification separately, explaining missing or mismatched evidence.",
    )
    model: Literal["gpt-6.3-astra"] | None = Field(
        default=None,
        description="Independently verified actual model. Omit if unknown or unsupported and explain mismatches in body.",
    )
    effort: Effort | None = Field(
        default=None,
        description="Independently verified actual reasoning effort. Omit if unknown and explain mismatches in body.",
    )
    run_reference: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=500)] | None = Field(
        default=None, description="Verifiable completed-run reference, not a task ID or claim token; omit if unavailable.",
    )


class Claim(TypedDict):
    task_id: str
    batch_id: str
    revision: int
    claim_token: str
    lease_until: int
    project: str
    role: Literal["reviewer", "design-checker"]
    model: Literal["gpt-6.3-astra"]
    effort: Effort


class _TaskUpdate(TypedDict):
    revision: int
    instruction: str


class TaskView(TypedDict):
    role: Literal["reviewer", "design-checker"]
    project: str
    instruction: str
    model: Literal["gpt-6.3-astra"]
    effort: Effort
    allowed_paths: list[str]
    artifacts: dict[str, str]
    task_id: str
    batch_id: str
    revision: int
    lease_until: int
    updates: list[_TaskUpdate]


class ProgressReceipt(TypedDict):
    revision: int
    lease_until: int


class SubmitReceipt(TypedDict):
    task_id: str
    state: TerminalOutcome


class TaskStatus(TypedDict):
    task_id: str
    worker: str
    state: TaskState
    revision: int
    claimed_at: int | None
    lease_until: int | None
    progress: str | None
    result: dict[str, Any] | None


class BatchStatus(TypedDict):
    batch_id: str
    tasks: list[TaskStatus]
    notifications: list[NotificationStatus]


class _Changed(NamedTuple):
    batch: str
    worker: str
    revoked_worker: str | None


class _Claims:
    def __init__(self, db: sqlite3.Connection, now: int, lease_seconds: int):
        self._db = db
        self._now = now
        self._lease_seconds = lease_seconds

    def acquire(self, worker: str, limit: int, batch: str | None) -> list[Claim]:
        self._expire(worker)
        active = self._db.execute(
            "SELECT count(*) FROM tasks WHERE worker = ? AND state = 'claimed'", (worker,)
        ).fetchone()[0]
        available = min(limit, max(0, Parallelism - active))
        if available == 0:
            return []
        rows = self._db.execute(
            """SELECT id, batch, revision, payload FROM tasks WHERE worker = ? AND state = 'queued'
               AND (? IS NULL OR batch = ?) ORDER BY rowid LIMIT ?""",
            (worker, batch, batch, available),
        ).fetchall()
        claims: list[Claim] = []
        expiration = self._now + self._lease_seconds
        for row in rows:
            token = secrets.token_urlsafe(24)
            self._db.execute(
                """UPDATE tasks SET state = 'claimed', claim_token = ?, claimed_at = ?, lease_until = ?
                   WHERE id = ?""",
                (token, self._now, expiration, row["id"]),
            )
            task = json.loads(row["payload"])
            claims.append({
                "task_id": row["id"], "batch_id": row["batch"], "revision": row["revision"],
                "claim_token": token, "lease_until": expiration,
                "project": task["project"], "role": task["role"], "model": task["model"], "effort": task["effort"],
            })
        return claims

    def status(self, batch: str) -> list[TaskStatus]:
        self._expire()
        return [
            TaskStatus(
                task_id=row["task_id"], worker=row["worker"], state=row["state"], revision=row["revision"],
                claimed_at=row["claimed_at"], lease_until=row["lease_until"], progress=row["progress"],
                result=json.loads(row["result"]) if row["result"] else None,
            )
            for row in self._db.execute(
                """SELECT id AS task_id, worker, state, revision, claimed_at, lease_until, progress, result
                   FROM tasks WHERE batch = ? ORDER BY rowid""",
                (batch,),
            )
        ]

    def _expire(self, worker: str | None = None) -> None:
        self._db.execute(
            """UPDATE tasks SET state = 'queued', claim_token = NULL, lease_until = NULL, progress = NULL
               WHERE state = 'claimed' AND lease_until <= ? AND (? IS NULL OR worker = ?)""",
            (self._now, worker, worker),
        )

    def read(self, worker: str, task_id: str, token: str) -> TaskView:
        task = self._owned(worker, task_id, token)
        instructions = [
            _TaskUpdate(revision=row["revision"], instruction=row["instruction"])
            for row in self._db.execute(
                """SELECT revision, value AS instruction FROM changes
                   WHERE task = ? AND operation = 'instruction' ORDER BY revision""",
                (task_id,),
            )
        ]
        return {
            **json.loads(task["payload"]), "task_id": task_id, "batch_id": task["batch"],
            "revision": task["revision"], "lease_until": task["lease_until"], "updates": instructions,
        }

    def renew(self, worker: str, task_id: str, token: str, progress: str) -> ProgressReceipt:
        task = self._owned(worker, task_id, token)
        expiration = self._now + self._lease_seconds
        self._db.execute("UPDATE tasks SET progress = ?, lease_until = ? WHERE id = ?", (progress, expiration, task_id))
        return {"revision": task["revision"], "lease_until": expiration}

    def finish(self, worker: str, task_id: str, token: str, revision: int, result: Result) -> SubmitReceipt:
        task = self._owned(worker, task_id, token, allow_terminal=True)
        if revision != task["revision"]:
            raise BridgeRejection("Task revision changed. Read the task again and incorporate the latest instructions.")
        body = encoded(result.model_dump())
        if task["result"] is not None:
            if body == task["result"]:
                return {"task_id": task_id, "state": task["state"]}
            raise BridgeRejection("A different result was already submitted.")
        requested = json.loads(task["payload"])
        matching = (
            result.model == requested["model"] and result.effort == requested["effort"] and bool(result.run_reference)
        )
        if result.outcome == "completed" and not matching:
            raise BridgeRejection(
                "Completed reviews need the requested model, effort and a run reference. "
                "Report unverified if an answer was produced, or blocked if not."
            )
        if result.outcome == "unverified" and matching:
            raise BridgeRejection(
                "Unverified reviews cannot include complete matching execution evidence. "
                "Report completed if verified, or omit unverifiable fields."
            )
        self._db.execute(
            "UPDATE tasks SET state = ?, result = ?, lease_until = NULL WHERE id = ?",
            (result.outcome, body, task_id),
        )
        return {"task_id": task_id, "state": result.outcome}

    def change(
        self, task_id: str, request_id: str, operation: Literal["instruction", "reassign"], value: str,
    ) -> _Changed | None:
        if operation not in ("instruction", "reassign"):
            raise BridgeRejection("Unknown task change operation.")
        previous = self._db.execute("SELECT * FROM changes WHERE request_id = ?", (request_id,)).fetchone()
        if previous:
            if (previous["task"], previous["operation"], previous["value"]) != (task_id, operation, value):
                raise BridgeRejection("This change request ID was already used.")
            return None
        task = self._db.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()
        if not task or task["state"] not in ("queued", "claimed"):
            raise BridgeRejection("Expected an active task.")
        revision = task["revision"] + 1
        self._db.execute(
            "INSERT INTO changes VALUES (?, ?, ?, ?, ?, ?)",
            (request_id, task_id, operation, value, revision, self._now),
        )
        if operation == "reassign":
            if task["worker"] == value:
                raise BridgeRejection("The task is already assigned to that worker.")
            self._db.execute(
                """UPDATE tasks SET worker = ?, revision = ?, state = 'queued', claim_token = NULL,
                       claimed_at = NULL, lease_until = NULL, progress = NULL WHERE id = ?""",
                (value, revision, task_id),
            )
            revoked_worker = task["worker"] if self._live(task) else None
            return _Changed(task["batch"], value, revoked_worker)
        self._db.execute("UPDATE tasks SET revision = ? WHERE id = ?", (revision, task_id))
        return _Changed(task["batch"], task["worker"], None)

    def _owned(
        self, worker: str, task_id: str, token: str, *, allow_terminal: bool = False,
    ) -> sqlite3.Row:
        task = self._db.execute(
            "SELECT * FROM tasks WHERE id = ? AND worker = ? AND claim_token = ?",
            (task_id, worker, token),
        ).fetchone()
        if task and (
            self._live(task)
            or (allow_terminal and task["state"] in TERMINAL_STATES)
        ):
            return task
        raise BridgeRejection("Task claim is invalid, reassigned, expired, or already finished.")

    def _live(self, task: sqlite3.Row) -> bool:
        return task["state"] == "claimed" and task["lease_until"] > self._now


class Queue:
    def __init__(self, database: str | _Store, lease_seconds: int, *, clock: Clock = time.time):
        self._store = database if isinstance(database, _Store) else _Store(database)
        self.database: str = self._store.database
        self.lease_seconds = lease_seconds
        self._clock = clock

    def enqueue(self, batch: str, worker: str, tasks: list[Task], channel: str, *, owner: str | None = None) -> str:
        """Create (or replay) a batch. owner is the Hub node that submits it; None for local submissions."""
        identifier(batch)
        if not 1 <= len(tasks) <= Parallelism:
            raise BridgeRejection("A batch must contain 1–6 tasks.")
        payloads = [task.model_dump() for task in tasks]
        fingerprint = hashlib.sha256(encoded([worker, payloads, channel]).encode()).hexdigest()
        with self._store.transaction() as db:
            now = int(self._clock())
            previous = db.execute("SELECT submission_hash FROM batches WHERE id = ?", (batch,)).fetchone()
            claimed = db.execute("SELECT node FROM node_batches WHERE batch = ?", (batch,)).fetchone()
            if (previous or claimed) and (claimed["node"] if claimed else None) != owner:
                raise PublicBridgeError("BATCH_CONFLICT", "This batch ID was already used for a different submission.")
            if previous and previous["submission_hash"] != fingerprint:
                raise PublicBridgeError("BATCH_CONFLICT", "This batch ID was already used for a different submission.")
            if not previous:
                db.execute("INSERT INTO batches VALUES (?, ?, ?)", (batch, fingerprint, now))
                if owner is not None:
                    db.execute("INSERT INTO node_batches (batch, node, created_at) VALUES (?, ?, ?)", (batch, owner, now))
                db.executemany(
                    "INSERT INTO tasks(id, batch, worker, payload) VALUES (?, ?, ?, ?)",
                    [(f"{batch}:{index}", batch, worker, encoded(task))
                     for index, task in enumerate(payloads, 1)],
                )
            return _notifications.reserve(
                db, now=now, event=f"batch:{batch}", batch=batch, worker=worker, kind="new", channel=channel,
            )

    def ring(self, batch: str, worker: str, request_id: str, channel: str) -> str:
        identifier(request_id)
        with self._store.transaction() as db:
            now = int(self._clock())
            event = f"ring:{request_id}"
            previous = _notifications.replay_ring(db, event=event, batch=batch, worker=worker, channel=channel)
            if previous is not None:
                return previous
            if not db.execute(
                "SELECT 1 FROM tasks WHERE batch = ? AND worker = ? AND state IN ('queued', 'claimed')",
                (batch, worker),
            ).fetchone():
                raise BridgeRejection("No active tasks in this batch for the specified worker.")
            return _notifications.reserve(
                db, now=now, event=event, batch=batch, worker=worker, kind="manual", channel=channel,
            )

    def change(
        self, task_id: str, request_id: str, operation: Literal["instruction", "reassign"], value: str,
    ) -> list[str]:
        identifier(request_id)
        event = f"change:{request_id}"
        with self._store.transaction() as db:
            now = int(self._clock())
            changed = _Claims(db, now, self.lease_seconds).change(task_id, request_id, operation, value)
            if changed is None:
                return _notifications.ids_for_event(db, event)
            ids = [_notifications.reserve(
                db, now=now, event=event, batch=changed.batch, worker=changed.worker,
                kind="new_assignment" if operation == "reassign" else "update", channel="auto", task=task_id,
            )]
            if changed.revoked_worker is not None:
                ids.append(_notifications.reserve(
                    db, now=now, event=event, batch=changed.batch, worker=changed.revoked_worker,
                    kind="revoked", channel="auto", task=task_id,
                ))
            return ids

    def claim(self, worker: str, limit: int, batch: str | None = None) -> list[Claim]:
        if not 1 <= limit <= Parallelism:
            raise BridgeRejection("Claim 1–6 tasks at a time.")
        with self._store.transaction() as db:
            now = int(self._clock())
            return _Claims(db, now, self.lease_seconds).acquire(worker, limit, batch)

    def get_task(self, worker: str, task_id: str, claim_token: str) -> TaskView:
        with self._store.transaction(read_only=True) as db:
            now = int(self._clock())
            return _Claims(db, now, self.lease_seconds).read(worker, task_id, claim_token)

    def progress(self, worker: str, task_id: str, claim_token: str, progress: str) -> ProgressReceipt:
        with self._store.transaction() as db:
            now = int(self._clock())
            return _Claims(db, now, self.lease_seconds).renew(worker, task_id, claim_token, progress)

    def submit(self, worker: str, task_id: str, claim_token: str, revision: int, result: Result) -> SubmitReceipt:
        with self._store.transaction() as db:
            now = int(self._clock())
            return _Claims(db, now, self.lease_seconds).finish(worker, task_id, claim_token, revision, result)

    def pending(self, batch: str) -> int:
        """Count non-terminal tasks without expiring leases (read-only, for long polling)."""
        terminal = tuple(TERMINAL_STATES)
        with self._store.transaction(read_only=True) as db:
            return db.execute(
                f"SELECT COUNT(*) FROM tasks WHERE batch = ? AND state NOT IN ({','.join('?' * len(terminal))})",
                (batch, *terminal),
            ).fetchone()[0]

    def status(self, batch: str) -> BatchStatus:
        with self._store.transaction() as db:
            if not db.execute("SELECT 1 FROM batches WHERE id = ?", (batch,)).fetchone():
                raise PublicBridgeError("UNKNOWN_BATCH", "Unknown batch.")
            now = int(self._clock())
            tasks = _Claims(db, now, self.lease_seconds).status(batch)
            return {"batch_id": batch, "tasks": tasks, "notifications": _notifications.project(db, batch)}
