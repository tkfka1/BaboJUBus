import asyncio
import time
from typing import TypedDict, get_args

from pydantic import TypeAdapter

from .config import Config
from .doorbell import Channel, DeliveryReceipt, Doorbell
from .errors import BridgeRejection
from .queue import TERMINAL_STATES, BatchStatus, Instruction, Queue, Task


BatchSubmission = TypedDict("BatchSubmission", {"batch_id": str, "notification": DeliveryReceipt})
ChangeDelivery = TypedDict("ChangeDelivery", {"notifications": list[DeliveryReceipt]})

_instruction_adapter = TypeAdapter(Instruction)


class Dispatcher:
    def __init__(self, queue: Queue, config: Config, *, doorbell: Doorbell):
        self.queue = queue
        self.config = config
        self.doorbell = doorbell

    def _validate_destination(self, worker: str, channel: Channel) -> None:
        if channel not in get_args(Channel):
            raise BridgeRejection("Expected notification channel auto, events, smtp, or none.")
        self.config.worker(worker)

    async def batch_send(
        self, batch_id: str, worker: str, tasks: list[Task], *, channel: Channel, owner: str | None = None,
    ) -> BatchSubmission:
        self._validate_destination(worker, channel)
        if any(not isinstance(task, Task) for task in tasks):
            raise BridgeRejection("Expected Task instances.")
        notification_id = await asyncio.to_thread(self.queue.enqueue, batch_id, worker, tasks, channel, owner=owner)
        notification = await self.doorbell.deliver(notification_id)
        return {"batch_id": batch_id, "notification": notification}

    async def ring_doorbell(self, batch_id: str, worker: str, request_id: str, *, channel: Channel) -> DeliveryReceipt:
        self._validate_destination(worker, channel)
        notification_id = await asyncio.to_thread(self.queue.ring, batch_id, worker, request_id, channel)
        return await self.doorbell.deliver(notification_id)

    async def add_instruction(self, task_id: str, request_id: str, instruction: Instruction) -> ChangeDelivery:
        normalized = _instruction_adapter.validate_python(instruction)
        notification_ids = await asyncio.to_thread(self.queue.change, task_id, request_id, "instruction", normalized)
        return {"notifications": await self._deliver_changes(notification_ids)}

    async def reassign_task(self, task_id: str, request_id: str, worker: str) -> ChangeDelivery:
        self.config.worker(worker)
        notification_ids = await asyncio.to_thread(self.queue.change, task_id, request_id, "reassign", worker)
        return {"notifications": await self._deliver_changes(notification_ids)}

    async def _deliver_changes(self, notification_ids: list[str]) -> list[DeliveryReceipt]:
        return [await self.doorbell.deliver(notification_id) for notification_id in notification_ids]

    def batch_status(self, batch_id: str, *, wait: int = 0) -> BatchStatus:
        if wait < 0:
            raise BridgeRejection("--wait must be zero or a positive number of seconds.")
        deadline = time.monotonic() + wait
        while True:
            status = self.queue.status(batch_id)
            if wait == 0 or all(task["state"] in TERMINAL_STATES for task in status["tasks"]):
                return status
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return status
            time.sleep(min(2, remaining))
