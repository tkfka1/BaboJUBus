"""Hub node API: authenticated nodes submit and follow batches over HTTPS.

A node is a submitting environment (a developer machine running the CLI or the stdio
dispatcher). It never receives a public endpoint: it calls the Hub with its node token
and reads results by polling. Workers (ChatGPT Dot) keep using /mcp. Each batch belongs
to the node that created it; other nodes see it as unknown.
"""
import asyncio
import json
import time
from collections.abc import Awaitable, Callable
from hmac import compare_digest
from typing import Any

from pydantic import TypeAdapter, ValidationError
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from ._encoding import MAX_TASK_BYTES
from ._storage import _Store
from .config import Config, node_tokens
from .dispatcher import Dispatcher
from .errors import BridgeRejection, PublicBridgeError
from .queue import TERMINAL_STATES, Instruction, Task

API = "/node/v1"
MAX_BODY = 6 * MAX_TASK_BYTES + 64 * 1024
MAX_WAIT_SECONDS = 50
NODE_SCHEMA = """
CREATE TABLE IF NOT EXISTS node_batches (
    batch TEXT PRIMARY KEY, node TEXT NOT NULL, created_at INTEGER NOT NULL
)
"""
_tasks = TypeAdapter(list[Task])
_instruction = TypeAdapter(Instruction)
_STATUS = {"UNKNOWN_BATCH": 404, "UNKNOWN_TASK": 404, "UNKNOWN_WORKER": 400}
_HEADERS = {"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff"}


def _error(status: int, code: str, message: str) -> JSONResponse:
    return JSONResponse({"error": {"code": code, "message": message}}, status_code=status, headers=_HEADERS)


class NodeAPI:
    def __init__(self, store: _Store, config: Config, dispatcher: Dispatcher, *, clock: Callable[[], float]):
        self.store = store
        self.config = config
        self.dispatcher = dispatcher
        self.clock = clock
        self.tokens = node_tokens(config)
        if not self.tokens:
            raise ValueError("Register at least one node to serve the node API.")
        with store.transaction() as db:
            db.execute(NODE_SCHEMA)

    def routes(self) -> list[Route]:
        return [
            Route(f"{API}/whoami", self._handler(self.whoami), methods=["GET"]),
            Route(f"{API}/batches", self._handler(self.submit), methods=["POST"]),
            Route(f"{API}/batches/{{batch_id:str}}", self._handler(self.status), methods=["GET"]),
            Route(f"{API}/batches/{{batch_id:str}}/ring", self._handler(self.ring), methods=["POST"]),
            Route(f"{API}/tasks/{{task_id:str}}/instructions", self._handler(self.instruction), methods=["POST"]),
            Route(f"{API}/tasks/{{task_id:str}}/reassign", self._handler(self.reassign), methods=["POST"]),
        ]

    # -- plumbing --------------------------------------------------------------------------
    def _node(self, request: Request) -> str | None:
        scheme, _, token = request.headers.get("authorization", "").partition(" ")
        if scheme.lower() != "bearer" or not token or len(token) > 512:
            return None
        supplied = token.encode("utf-8")
        node = None
        for candidate in self.tokens:
            if compare_digest(candidate.value, supplied):
                node = candidate.node_id
        return node

    def _handler(self, function: Callable[[Request, str], Awaitable[Any]]):
        async def endpoint(request: Request) -> Response:
            node = self._node(request)
            if node is None:
                return _error(401, "UNAUTHORIZED", "Node token required.")
            try:
                result = await function(request, node)
            except PublicBridgeError as error:
                return _error(_STATUS.get(error.code, 409), error.code, str(error))
            except BridgeRejection as error:
                return _error(400, "REJECTED", str(error))
            except ValidationError as error:
                return _error(400, "INVALID_INPUT", error.errors(include_input=False, include_url=False)[0]["msg"])
            return JSONResponse(result, headers=_HEADERS)
        return endpoint

    @staticmethod
    async def _body(request: Request) -> dict[str, Any]:
        length = request.headers.get("content-length")
        if length and (not length.isdigit() or int(length) > MAX_BODY):
            raise BridgeRejection("Request body too large.")
        body = b""
        async for chunk in request.stream():
            body += chunk
            if len(body) > MAX_BODY:
                raise BridgeRejection("Request body too large.")
        try:
            data = json.loads(body)
        except (ValueError, UnicodeDecodeError):
            raise BridgeRejection("Expected a JSON object.") from None
        if not isinstance(data, dict):
            raise BridgeRejection("Expected a JSON object.")
        return data

    @staticmethod
    def _text(data: dict[str, Any], key: str, *, default: str | None = None) -> str:
        value = data.get(key, default)
        if not isinstance(value, str):
            raise BridgeRejection(f"Expected string field {key}.")
        return value

    # -- ownership -------------------------------------------------------------------------
    def _claim_batch(self, batch: str, node: str) -> None:
        with self.store.transaction() as db:
            row = db.execute("SELECT node FROM node_batches WHERE batch = ?", (batch,)).fetchone()
            if row:
                if row["node"] != node:
                    raise PublicBridgeError("BATCH_CONFLICT", "This batch ID was already used for a different submission.")
                return
            if db.execute("SELECT 1 FROM batches WHERE id = ?", (batch,)).fetchone():
                raise PublicBridgeError("BATCH_CONFLICT", "This batch ID was already used for a different submission.")
            db.execute("INSERT INTO node_batches VALUES (?, ?, ?)", (batch, node, int(self.clock())))

    def _owned_batch(self, batch: str, node: str) -> None:
        with self.store.transaction(read_only=True) as db:
            row = db.execute("SELECT node FROM node_batches WHERE batch = ?", (batch,)).fetchone()
        if not row or row["node"] != node:
            raise PublicBridgeError("UNKNOWN_BATCH", "Unknown batch.")

    def _owned_task(self, task: str, node: str) -> None:
        with self.store.transaction(read_only=True) as db:
            row = db.execute(
                "SELECT n.node FROM tasks t JOIN node_batches n ON n.batch = t.batch WHERE t.id = ?", (task,),
            ).fetchone()
        if not row or row["node"] != node:
            raise PublicBridgeError("UNKNOWN_TASK", "Unknown task.")

    # -- endpoints -------------------------------------------------------------------------
    async def whoami(self, request: Request, node: str) -> dict[str, Any]:
        return {"node": node, "workers": sorted(self.config.workers)}

    async def submit(self, request: Request, node: str) -> dict[str, Any]:
        data = await self._body(request)
        batch_id, worker = self._text(data, "batch_id"), self._text(data, "worker")
        channel = self._text(data, "channel", default="auto")
        tasks = _tasks.validate_python(data.get("tasks"))
        self.config.worker(worker)
        await asyncio.to_thread(self._claim_batch, batch_id, node)
        return await self.dispatcher.batch_send(batch_id, worker, tasks, channel=channel)  # type: ignore[arg-type]

    async def status(self, request: Request, node: str) -> dict[str, Any]:
        batch_id = request.path_params["batch_id"]
        raw = request.query_params.get("wait", "0")
        if not raw.isdigit():
            raise BridgeRejection("wait must be zero or a positive number of seconds.")
        await asyncio.to_thread(self._owned_batch, batch_id, node)
        deadline = time.monotonic() + min(int(raw), MAX_WAIT_SECONDS)
        while True:
            # Poll without holding a worker thread so long waits cannot starve queue calls.
            status = await asyncio.to_thread(self.dispatcher.batch_status, batch_id)
            remaining = deadline - time.monotonic()
            if remaining <= 0 or all(task["state"] in TERMINAL_STATES for task in status["tasks"]):
                return status  # type: ignore[return-value]
            if await request.is_disconnected():
                return status  # type: ignore[return-value]
            await asyncio.sleep(min(2, remaining))

    async def ring(self, request: Request, node: str) -> dict[str, Any]:
        batch_id = request.path_params["batch_id"]
        data = await self._body(request)
        await asyncio.to_thread(self._owned_batch, batch_id, node)
        return await self.dispatcher.ring_doorbell(
            batch_id, self._text(data, "worker"), self._text(data, "request_id"),
            channel=self._text(data, "channel", default="auto"),  # type: ignore[arg-type]
        )

    async def instruction(self, request: Request, node: str) -> dict[str, Any]:
        task_id = request.path_params["task_id"]
        data = await self._body(request)
        await asyncio.to_thread(self._owned_task, task_id, node)
        instruction = _instruction.validate_python(data.get("instruction"))
        return await self.dispatcher.add_instruction(task_id, self._text(data, "request_id"), instruction)  # type: ignore[return-value]

    async def reassign(self, request: Request, node: str) -> dict[str, Any]:
        task_id = request.path_params["task_id"]
        data = await self._body(request)
        await asyncio.to_thread(self._owned_task, task_id, node)
        return await self.dispatcher.reassign_task(task_id, self._text(data, "request_id"), self._text(data, "worker"))  # type: ignore[return-value]

