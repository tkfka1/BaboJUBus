import asyncio
import os
import smtplib
import ssl
import sys
from email.message import EmailMessage
from typing import Literal, Protocol

from . import _notifications
from ._delivery import EventOutcome, Notice, Outcome
from ._notifications import DeliveryReceipt as DeliveryReceipt
from ._storage import DatabaseError, _Store
from ._subscriptions import EventSubscriptions
from ._webhook import Clock, PreparedEvent
from .config import Config, SmtpFacts, Worker, smtp_facts


Channel = Literal["auto", "events", "smtp", "none"]


class SMTPFactory(Protocol):
    def __call__(
        self, host: str, port: int, *, timeout: int, implicit_tls: bool, context: ssl.SSLContext,
    ) -> smtplib.SMTP: ...


def _open_smtp(
    host: str, port: int, *, timeout: int, implicit_tls: bool, context: ssl.SSLContext,
) -> smtplib.SMTP:
    if implicit_tls:
        return smtplib.SMTP_SSL(host, port, timeout=timeout, context=context)
    return smtplib.SMTP(host, port, timeout=timeout)


NOTICE = {
    "new": "New tasks have been queued.",
    "manual": "Please check the queued tasks.",
    "update": "Additional instructions were added to a task. Check the latest revision for the in-progress task.",
    "new_assignment": "A task has been reassigned to you.",
    "revoked": "Task assignment was revoked. Stop any work running under the previous claim.",
}


def _message(notice: Notice) -> tuple[str, str]:
    batch = notice.batch
    task = notice.task
    title = f"[dot-bridge] {NOTICE[notice.kind]} ({batch})"
    lines = [title, f"Batch ID: {batch}"]
    if task:
        lines.append(f"Task ID: {task}")
    lines.append(
        "Check tasks only through the connected dot-bridge MCP server. Claim new tasks with bridge_claim_tasks, "
        "and check updated instructions on in-progress tasks with bridge_get_task."
    )
    return title, "\n".join(lines)


class Doorbell:
    def __init__(
        self, store: _Store, config: Config, *, clock: Clock, events: EventSubscriptions,
        smtp_factory: SMTPFactory = _open_smtp,
    ):
        self._delivery = _notifications.Delivery(store, clock=clock)
        self._config = config
        self._events = events
        self._smtp_factory = smtp_factory

    async def deliver(self, notification_id: str) -> DeliveryReceipt:
        return await self._delivery.deliver_once(
            notification_id, worker_for=self._config.worker, send_channels=self._send_channels,
        )

    async def _send_channels(
        self, notice: Notice, channel: str, worker: Worker, attempt: _notifications.Attempt,
    ) -> tuple[str, str]:
        mail = smtp_facts(self._config, worker)

        outcome = None
        if channel in ("auto", "smtp") and mail.config and mail.sender and mail.recipient:
            outcome = await attempt("smtp", lambda: self._smtp_outcome(mail, notice))
        elif channel in ("auto", "events"):
            async def post_one(prepared: PreparedEvent) -> EventOutcome:
                return await attempt("mcp-events", prepared.post)

            outcome = await self._events.deliver(notice, send=post_one)

        if outcome is not None:
            return outcome.state, outcome.detail
        return "disabled", {
            "auto": "SMTP is not configured for this worker and no MCP Events subscription is active.",
            "smtp": "SMTP notification is disabled.",
            "events": "No active MCP Events subscription.",
            "none": "Notification suppressed by channel=none.",
        }[channel]

    def _smtp_outcome(self, mail: SmtpFacts, notice: Notice) -> Outcome:
        try:
            return self._send_smtp(mail, notice)
        except DatabaseError:
            raise
        except Exception as error:
            return Outcome("uncertain", type(error).__name__)

    def _send_smtp(self, mail: SmtpFacts, notice: Notice) -> Outcome:
        config = mail.config
        sender = mail.sender
        password = mail.credential(os.environ)
        if not password:
            return Outcome("failed", "No SMTP credential is configured for this Dot's ChatGPT owner address.")
        title, body = _message(notice)
        email = EmailMessage()
        email["From"] = sender
        email["To"] = mail.recipient
        email["Subject"] = title
        email["Message-ID"] = f"<{notice.id}@{sender.rsplit('@', 1)[1]}>"
        email.set_content(body)
        client = None
        submitted = False
        try:
            tls = ssl.create_default_context()
            client = self._smtp_factory(config.host, config.port, timeout=10, implicit_tls=config.implicit_tls, context=tls)
            if not config.implicit_tls:
                client.starttls(context=tls)
                client.ehlo()
            client.login(sender, password)
            submitted = True
            client.send_message(email, from_addr=sender, to_addrs=[mail.recipient])
        except (smtplib.SMTPDataError, smtplib.SMTPRecipientsRefused, smtplib.SMTPSenderRefused) as error:
            return Outcome("failed", f"SMTP rejected the message ({type(error).__name__}).")
        except (OSError, smtplib.SMTPException) as error:
            state = "uncertain" if submitted else "failed"
            return Outcome(state, f"SMTP did not confirm delivery ({type(error).__name__}).")
        finally:
            if client is not None:
                pending = sys.exception()
                try:
                    client.close()
                except DatabaseError:
                    raise
                except Exception:
                    if not isinstance(pending, (*DatabaseError, asyncio.CancelledError)):
                        raise
        return Outcome("accepted", "SMTP accepted the message. Check task claim status separately.")
