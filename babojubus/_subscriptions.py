import asyncio
import base64
import hashlib
import hmac
import http.client
import json
import logging
import secrets
import sqlite3
from collections.abc import Awaitable, Callable, Iterable
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import partial
from typing import Any, Literal, cast

from ._delivery import Notice, Outcome
from ._encoding import encoded
from ._storage import _Store
from .errors import BridgeRejection
from ._webhook import Callback, Clock, PreparedEvent, SendEvent, _callback_url, post_callback


EVENT = "bridge.work_available"
TTL_SECONDS = 86400
ROTATION_SECONDS = 300
VERIFY_CACHE_SECONDS = 3600
MAX_ACTIVE_SUBSCRIPTIONS_PER_WORKER = 8
_QUOTA_ERROR = "Active webhook subscription limit reached for this worker."
_OUTCOME_RANK = {"failed": 0, "uncertain": 1, "accepted": 2}
logger = logging.getLogger(__name__)

Sleeper = Callable[[float], Awaitable[None]]


def event_time(seconds: int) -> str:
    return datetime.fromtimestamp(seconds, UTC).isoformat()


class CallbackError(Exception):
    def __init__(self, reason: Literal["timeout", "challenge_failed"]):
        self.reason = reason
        super().__init__(reason)


@dataclass(frozen=True)
class Subscription:
    id: str
    expires_at: int


def _subscription_id(worker: str, url: str) -> str:
    return "sub_" + hashlib.sha256(encoded([worker, EVENT, url]).encode()).hexdigest()


def _signing_key(value: object) -> bytes:
    if not isinstance(value, str) or not value.startswith("whsec_") or len(value) > 100:
        raise BridgeRejection("Expected a Standard Webhooks signing secret.")
    try:
        secret = base64.b64decode(value[6:], validate=True)
    except ValueError:
        raise BridgeRejection("Invalid webhook signing secret.") from None
    if not 24 <= len(secret) <= 64:
        raise BridgeRejection("Webhook signing secret must contain 24–64 bytes.")
    return secret


def _has_capacity(db: sqlite3.Connection, worker: str, subscription_id: str, now: int) -> bool:
    count, already_active = db.execute(
        """SELECT COUNT(*), COALESCE(MAX(CASE WHEN id = ? THEN 1 ELSE 0 END), 0)
           FROM event_subscriptions WHERE worker = ? AND expires_at > ?""",
        (subscription_id, worker, now),
    ).fetchone()
    return bool(already_active) or count < MAX_ACTIVE_SUBSCRIPTIONS_PER_WORKER


def _best_outcome(outcomes: Iterable[Outcome | None]) -> Outcome | None:
    return max(
        (outcome for outcome in outcomes if outcome is not None),
        key=lambda outcome: _OUTCOME_RANK[outcome.state], default=None,
    )


class EventSubscriptions:
    def __init__(
        self, store: _Store, *, clock: Clock, callback: Callback | None = None,
        sleeper: Sleeper = asyncio.sleep,
    ):
        self._store = store
        self._callback = partial(post_callback, clock=clock) if callback is None else callback
        self._clock = clock
        self._sleeper = sleeper

    async def subscribe(
        self, worker: str, *, url: object, secret: object, ttl_ms: object = None,
    ) -> Subscription:
        _callback_url(url)
        url = cast(str, url)
        subscription_id = _subscription_id(worker, url)
        key = _signing_key(secret)
        if ttl_ms is not None and (not isinstance(ttl_ms, int) or isinstance(ttl_ms, bool) or ttl_ms <= 0):
            raise BridgeRejection("ttlMs must be a positive integer or null.")
        ttl = TTL_SECONDS if ttl_ms is None else min(TTL_SECONDS, max(1, ttl_ms // 1000))
        expires_at = await self._subscribe(worker, subscription_id, url, key, ttl)
        return Subscription(subscription_id, expires_at)

    def unsubscribe(self, worker: str, *, url: object) -> None:
        _callback_url(url)
        subscription_id = _subscription_id(worker, cast(str, url))
        with self._store.transaction() as db:
            db.execute(
                "DELETE FROM event_verifications WHERE worker = ? AND subscription_id = ?",
                (worker, subscription_id),
            )
            db.execute("DELETE FROM event_subscriptions WHERE id = ? AND worker = ?", (subscription_id, worker))
        logger.info("Removed MCP event subscription for worker %s", worker)

    async def _verify(self, url: str, subscription_id: str, secret: bytes) -> None:
        challenge = secrets.token_urlsafe(24)
        try:
            status, body = await asyncio.to_thread(
                self._callback, url, subscription_id, "verify_" + secrets.token_hex(16),
                {"type": "verification", "challenge": challenge}, (secret,), read_challenge=True,
            )
            response = json.loads(body) if 200 <= status < 300 else None
            echoed = response.get("challenge") if isinstance(response, dict) else None
            if not isinstance(echoed, str) or not hmac.compare_digest(echoed.encode(), challenge.encode()):
                raise CallbackError("challenge_failed")
        except TimeoutError:
            raise CallbackError("timeout") from None
        except (ValueError, OSError, http.client.HTTPException):
            raise CallbackError("challenge_failed") from None

    async def _subscribe(self, worker: str, subscription_id: str, url: str, secret: bytes, ttl: int) -> int:
        ticket = secrets.token_urlsafe(24)
        begin = asyncio.create_task(asyncio.to_thread(
            self._begin_verification, worker, subscription_id, secret, ttl, ticket,
        ))
        try:
            cached_until = await asyncio.shield(begin)
            if cached_until is not None:
                return cached_until
            await self._verify(url, subscription_id, secret)
        except BaseException:
            # A cancelled await can leave the begin transaction running in its thread.
            with suppress(Exception, asyncio.CancelledError):
                if await asyncio.shield(begin) is None:
                    await asyncio.to_thread(self._discard_verification, ticket)
            raise

        expires_at = await asyncio.to_thread(
            self._finish_verification, worker, subscription_id, url, secret, ttl, ticket,
        )
        logger.info("Registered MCP event subscription for worker %s", worker)
        return expires_at

    def _begin_verification(
        self, worker: str, subscription_id: str, secret: bytes, ttl: int, ticket: str,
    ) -> int | None:
        with self._store.transaction() as db:
            now = int(self._clock())
            cached = db.execute(
                """UPDATE event_subscriptions SET expires_at = ?
                   WHERE id = ? AND worker = ? AND secret = ? AND expires_at > ? AND verified_at >= ?""",
                (now + ttl, subscription_id, worker, secret, now, now - VERIFY_CACHE_SECONDS),
            ).rowcount
            if cached:
                db.execute("DELETE FROM event_subscriptions WHERE expires_at <= ?", (now,))
                return now + ttl
            db.execute("DELETE FROM event_verifications WHERE created_at <= ?", (now - VERIFY_CACHE_SECONDS,))
            if not _has_capacity(db, worker, subscription_id, now):
                raise BridgeRejection(_QUOTA_ERROR)
            db.execute(
                "INSERT INTO event_verifications(ticket, worker, subscription_id, created_at) VALUES (?, ?, ?, ?)",
                (ticket, worker, subscription_id, now),
            )
        return None

    def _discard_verification(self, ticket: str) -> None:
        with self._store.transaction() as db:
            db.execute("DELETE FROM event_verifications WHERE ticket = ?", (ticket,))

    def _finish_verification(
        self, worker: str, subscription_id: str, url: str, secret: bytes, ttl: int, ticket: str,
    ) -> int:
        with self._store.transaction() as db:
            consumed = db.execute(
                "DELETE FROM event_verifications WHERE ticket = ? AND worker = ? AND subscription_id = ?",
                (ticket, worker, subscription_id),
            ).rowcount
            if consumed != 1:
                raise BridgeRejection("Subscription verification was superseded. Subscribe again.")
            now = int(self._clock())
            expires_at = now + ttl
            db.execute("DELETE FROM event_subscriptions WHERE expires_at <= ?", (now,))
            admitted = _has_capacity(db, worker, subscription_id, now)
            if admitted:
                db.execute(
                    """INSERT INTO event_subscriptions(id, worker, url, secret, verified_at, expires_at)
                       VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET
                         verified_at = excluded.verified_at, expires_at = excluded.expires_at,
                         previous_secret = CASE WHEN event_subscriptions.secret != excluded.secret
                           THEN event_subscriptions.secret ELSE event_subscriptions.previous_secret END,
                         rotate_until = CASE WHEN event_subscriptions.secret != excluded.secret
                           THEN ? ELSE event_subscriptions.rotate_until END,
                         secret = excluded.secret""",
                    (subscription_id, worker, url, secret, now, expires_at, now + ROTATION_SECONDS),
                )
        if not admitted:
            raise BridgeRejection(_QUOTA_ERROR)
        return expires_at

    def _active_ids(self, worker: str) -> tuple[str, ...]:
        with self._store.transaction(read_only=True) as db:
            now = int(self._clock())
            rows = db.execute(
                "SELECT id FROM event_subscriptions WHERE worker = ? AND expires_at > ? ORDER BY expires_at, id",
                (worker, now),
            )
            return tuple(row["id"] for row in rows)

    def _prepare(
        self, worker: str, subscription_id: str, event_id: str, payload: dict[str, Any],
    ) -> PreparedEvent | None:
        with self._store.transaction(read_only=True) as db:
            now = int(self._clock())
            row = db.execute(
                """SELECT url, secret, previous_secret, rotate_until FROM event_subscriptions
                   WHERE id = ? AND worker = ? AND expires_at > ?""",
                (subscription_id, worker, now),
            ).fetchone()
            if row is None:
                return None
            url = row["url"]
            keys = (row["secret"],)
            if row["previous_secret"] and row["rotate_until"] > now:
                keys += (row["previous_secret"],)

        return PreparedEvent(self._callback, url, subscription_id, event_id, payload, keys)

    async def deliver(self, notice: Notice, *, send: SendEvent) -> Outcome | None:
        subscription_ids = await asyncio.to_thread(self._active_ids, notice.worker)
        outcomes = []
        group_size = MAX_ACTIVE_SUBSCRIPTIONS_PER_WORKER
        for offset in range(0, len(subscription_ids), group_size):
            deliveries = [
                asyncio.create_task(self._deliver_subscription(notice, subscription_id, send))
                for subscription_id in subscription_ids[offset:offset + group_size]
            ]
            try:
                outcomes.extend(await asyncio.gather(*deliveries))
            except BaseException:
                for delivery in deliveries:
                    delivery.cancel()
                await asyncio.gather(*deliveries, return_exceptions=True)
                raise
        return _best_outcome(outcomes)

    async def _deliver_subscription(
        self, notice: Notice, subscription_id: str, send: SendEvent,
    ) -> Outcome | None:
        event_id = "evt_" + hashlib.sha256(f"{notice.id}/{subscription_id}".encode()).hexdigest()
        data = {"batch_id": notice.batch, "kind": notice.kind}
        if notice.task is not None:
            data["task_id"] = notice.task
        payload = {
            "eventId": event_id, "name": EVENT, "timestamp": event_time(notice.reserved_at),
            "data": data, "cursor": None,
        }
        best = None
        for index in range(3):
            prepared = await asyncio.to_thread(self._prepare, notice.worker, subscription_id, event_id, payload)
            if prepared is None:
                break
            outcome = await send(prepared)
            # The latest attempt wins ties within a subscription.
            best = _best_outcome((outcome, best))
            if not outcome.retryable or index == 2:
                break
            await self._sleeper(2 ** index)
        return Outcome(best.state, best.detail) if best is not None else None
