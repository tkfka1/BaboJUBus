"""Node-side client: the same Dispatcher surface, backed by a Hub over HTTPS.

The node keeps preparation, manifests and approval local. Only approved submissions,
reminders, follow-ups and status reads leave the machine, and only as outbound
requests to the configured Hub. Retries reuse batch_id / request_id exactly like the
local dispatcher, so a lost response can be repeated safely.
"""
import asyncio
import math
import time
from typing import Any
from urllib.parse import quote

import httpx

from .config import Hub
from .doorbell import Channel
from .errors import BridgeRejection, PublicBridgeError
from .queue import TERMINAL_STATES, Instruction, Task

API = "/node/v1"
HUB_WAIT_SECONDS = 50


class RemoteDispatcher:
    def __init__(self, hub: Hub, *, transport: httpx.BaseTransport | None = None):
        self.hub = hub
        self._token = hub.token()
        self._transport = transport

    def _client(self, timeout: float) -> httpx.Client:
        return httpx.Client(
            base_url=self.hub.url, transport=self._transport, timeout=timeout, follow_redirects=False,
            headers={"Authorization": f"Bearer {self._token}", "User-Agent": "babojubus-node"},
        )

    def _request(self, method: str, path: str, *, json: Any = None, params: dict[str, Any] | None = None,
                 extra_timeout: float = 0) -> Any:
        try:
            with self._client(self.hub.timeout_seconds + extra_timeout) as client:
                response = client.request(method, API + path, json=json, params=params)
        except httpx.HTTPError as error:
            raise PublicBridgeError(
                "HUB_UNREACHABLE",
                f"Could not reach the Hub ({type(error).__name__}). The request may or may not have been accepted; "
                "retry with the same batch_id or request_id, or check status.",
            ) from None
        try:
            body = response.json()
        except ValueError:
            body = None
        if response.is_success and isinstance(body, dict):
            return body
        error = (body or {}).get("error") if isinstance(body, dict) else None
        code = error.get("code") if isinstance(error, dict) else None
        message = error.get("message") if isinstance(error, dict) else None
        if response.status_code == 429 and code == "TOO_MANY_WAITS":
            return {"_retry": True}
        if response.status_code == 401:
            raise PublicBridgeError("HUB_UNAUTHORIZED", f"The Hub rejected the node token in {self.hub.token_env}.")
        if code and code not in ("REJECTED", "INVALID_INPUT") and isinstance(message, str):
            raise PublicBridgeError(code, message)
        if response.status_code == 400 and isinstance(message, str):
            raise BridgeRejection(message)
        raise PublicBridgeError("HUB_ERROR", f"The Hub returned HTTP {response.status_code}.")

    # -- Dispatcher surface ----------------------------------------------------------------
    def whoami(self) -> dict[str, Any]:
        return self._request("GET", "/whoami")

    async def batch_send(self, batch_id: str, worker: str, tasks: list[Task], *, channel: Channel) -> dict[str, Any]:
        if any(not isinstance(task, Task) for task in tasks):
            raise BridgeRejection("Expected Task instances.")
        payload = {
            "batch_id": batch_id, "worker": worker, "channel": channel,
            "tasks": [task.model_dump(mode="json") for task in tasks],
        }
        return await asyncio.to_thread(self._request, "POST", "/batches", json=payload)

    async def ring_doorbell(self, batch_id: str, worker: str, request_id: str, *, channel: Channel) -> dict[str, Any]:
        return await asyncio.to_thread(
            self._request, "POST", f"/batches/{quote(batch_id, safe='')}/ring",
            json={"worker": worker, "request_id": request_id, "channel": channel},
        )

    async def add_instruction(self, task_id: str, request_id: str, instruction: Instruction) -> dict[str, Any]:
        return await asyncio.to_thread(
            self._request, "POST", f"/tasks/{quote(task_id, safe='')}/instructions",
            json={"request_id": request_id, "instruction": instruction},
        )

    async def reassign_task(self, task_id: str, request_id: str, worker: str) -> dict[str, Any]:
        return await asyncio.to_thread(
            self._request, "POST", f"/tasks/{quote(task_id, safe='')}/reassign", json={"request_id": request_id, "worker": worker},
        )

    def batch_status(self, batch_id: str, *, wait: int = 0) -> dict[str, Any]:
        if wait < 0:
            raise BridgeRejection("--wait must be zero or a positive number of seconds.")
        deadline = time.monotonic() + wait
        path = f"/batches/{quote(batch_id, safe='')}"
        while True:
            remaining = max(0, math.ceil(deadline - time.monotonic()))
            step = min(remaining, HUB_WAIT_SECONDS)
            started = time.monotonic()
            status = self._request("GET", path, params={"wait": step}, extra_timeout=step)
            if status.get("_retry"):
                if time.monotonic() >= deadline:
                    return self._request("GET", path, params={"wait": 0})
                time.sleep(min(2.0, max(0.0, deadline - time.monotonic())))
                continue
            if all(task["state"] in TERMINAL_STATES for task in status["tasks"]) or time.monotonic() >= deadline:
                return status
            # A proxy or older Hub may answer before the requested wait; never spin.
            early = step - (time.monotonic() - started)
            if early > 0:
                time.sleep(min(2.0, early, max(0.0, deadline - time.monotonic())))
