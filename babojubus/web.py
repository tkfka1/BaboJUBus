"""Owner web console: sign-in, OAuth consent, batch overview and connection management.

Served by the worker only when the built-in auth_server is configured. Pages are plain
server-rendered HTML without scripts. Every state change is a POST that carries the
session CSRF token; cookies are HttpOnly, SameSite=Lax and Secure on HTTPS.
"""
import asyncio
import html
import json
import time
from collections import deque
from collections.abc import Callable, Iterable
from hmac import compare_digest
from typing import Any
from urllib.parse import quote, urlsplit

from starlette.requests import Request
from starlette.responses import HTMLResponse, RedirectResponse, Response
from starlette.routing import Route

from .auth_server import BuiltinAuthProvider
from .config import Config
from .errors import BridgeError
from .queue import TERMINAL_STATES, Queue

LOGIN_WINDOW_SECONDS = 900
LOGIN_FAILURES = 10            # per client address
LOGIN_FAILURES_GLOBAL = 200    # across all addresses (slows distributed guessing)
MAX_TRACKED_ADDRESSES = 10000
BATCH_LIMIT = 100
SECURITY_HEADERS = {
    "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
    "Cache-Control": "no-store",
    "X-Frame-Options": "DENY",
}
STYLE = """
body{font:15px/1.5 system-ui,sans-serif;margin:0;background:#f6f7f9;color:#1d2330}
header{background:#1d2330;color:#fff;padding:.7rem 1.2rem;display:flex;gap:1.2rem;align-items:center}
header a{color:#cfd6e4;text-decoration:none}header strong{margin-right:auto}
main{max-width:1100px;margin:1.2rem auto;padding:0 1rem}
table{border-collapse:collapse;width:100%;background:#fff}
th,td{text-align:left;padding:.45rem .6rem;border-bottom:1px solid #e3e6ec;vertical-align:top}
th{background:#eef1f5;font-weight:600}
pre{white-space:pre-wrap;word-break:break-word;background:#fff;border:1px solid #e3e6ec;padding:.8rem;max-height:40rem;overflow:auto}
.card{background:#fff;border:1px solid #e3e6ec;padding:1rem 1.2rem;margin:1rem 0}
.state{display:inline-block;padding:0 .5rem;border-radius:.6rem;font-size:.85em;background:#e3e6ec}
.completed{background:#d3f2dc}.unverified{background:#fbefc6}.blocked{background:#f8d7d7}.claimed{background:#d6e6fb}
button{font:inherit;padding:.35rem .9rem;cursor:pointer}input,select{font:inherit;padding:.3rem}
.muted{color:#6b7385}.error{color:#a12020}
"""


def _e(value: Any) -> str:
    return html.escape("" if value is None else str(value))


def _time(value: int | None) -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(value)) if value else "—"


def _attempts(notice: dict[str, Any]) -> str:
    return ", ".join(f"{attempt['transport']}:{attempt['state']}" for attempt in notice.get("attempts") or []) or "—"


def _state(state: str) -> str:
    return f'<span class="state {_e(state)}">{_e(state)}</span>'


class _LoginLimiter:
    """Failed sign-ins per client address, plus a high global ceiling (in-process)."""

    def __init__(self, clock: Callable[[], float]):
        self.clock = clock
        self.failures: dict[str, deque[float]] = {}
        self.total: deque[float] = deque()

    def _trim(self, entries: deque[float]) -> None:
        cutoff = self.clock() - LOGIN_WINDOW_SECONDS
        while entries and entries[0] < cutoff:
            entries.popleft()

    def blocked(self, address: str) -> bool:
        entries = self.failures.get(address)
        if entries is not None:
            self._trim(entries)
            if not entries:
                del self.failures[address]
        return len(self.failures.get(address, ())) >= LOGIN_FAILURES

    def slow(self) -> bool:
        """Many failures across addresses: slow every attempt down, but never refuse a correct password."""
        self._trim(self.total)
        return len(self.total) >= LOGIN_FAILURES_GLOBAL

    def fail(self, address: str) -> None:
        now = self.clock()
        self.total.append(now)
        if address not in self.failures and len(self.failures) >= MAX_TRACKED_ADDRESSES:
            for stale in [key for key, entries in self.failures.items() if not entries or entries[-1] < now - LOGIN_WINDOW_SECONDS]:
                del self.failures[stale]
        self.failures.setdefault(address, deque()).append(now)


class RateLimiter:
    """Sliding-window request budget per client address (in-process)."""

    def __init__(self, limit: int, window: float, clock: Callable[[], float] = time.time):
        self.limit, self.window, self.clock = limit, window, clock
        self.hits: dict[str, deque[float]] = {}

    def allow(self, address: str) -> bool:
        now = self.clock()
        entries = self.hits.setdefault(address, deque())
        while entries and entries[0] <= now - self.window:
            entries.popleft()
        if len(entries) >= self.limit:
            return False
        entries.append(now)
        if len(self.hits) > MAX_TRACKED_ADDRESSES:
            for key in [key for key, value in self.hits.items() if not value or value[-1] <= now - self.window]:
                del self.hits[key]
        return True


def client_address(request: Request, header: str | None) -> str:
    """Client address: the trusted proxy header when configured, else the TCP peer."""
    if header:
        value = request.headers.get(header, "").split(",")[-1].strip()
        if value and len(value) <= 64:
            return value
    return request.client.host if request.client else "unknown"


class Console:
    def __init__(
        self, provider: BuiltinAuthProvider, queue: Queue, config: Config, allowed_hosts: Iterable[str], *,
        clock: Callable[[], float] = time.time,
    ):
        assert config.auth_server is not None
        self.provider = provider
        self.queue = queue
        self.config = config
        self.settings = config.auth_server
        self.password = self.settings.owner_password()
        self.allowed_hosts = {host.lower() for host in allowed_hosts} | {urlsplit(self.settings.public_url).netloc.lower()}
        self.secure = self.settings.public_url.startswith("https://")
        self.cookie = "__Host-babojubus" if self.secure else "babojubus"
        self.limiter = _LoginLimiter(clock)
        self.client_ip_header = (self.settings.client_ip_header or "").lower() or None
        self.headers = dict(SECURITY_HEADERS)
        if self.secure:
            self.headers["Strict-Transport-Security"] = "max-age=31536000"

    # -- plumbing --------------------------------------------------------------------------
    def routes(self) -> list[Route]:
        return [
            Route("/", self.home, methods=["GET"]),
            Route("/console", self.batches, methods=["GET"]),
            Route("/console/login", self.login, methods=["GET", "POST"]),
            Route("/console/logout", self.logout, methods=["POST"]),
            Route("/console/batches/{batch_id:str}", self.batch, methods=["GET"]),
            Route("/console/connections", self.connections, methods=["GET"]),
            Route("/console/connections/revoke", self.revoke, methods=["POST"]),
            Route("/oauth/consent", self.consent, methods=["GET", "POST"]),
        ]

    def _page(self, title: str, body: str, *, status: int = 200, csrf: str | None = None) -> HTMLResponse:
        nav = ""
        if csrf:
            nav = (
                '<a href="/console">Batches</a><a href="/console/connections">Connections</a>'
                f'<form method="post" action="/console/logout" style="margin:0">'
                f'<input type="hidden" name="csrf" value="{_e(csrf)}"><button>Sign out</button></form>'
            )
        document = (
            f'<!doctype html><html lang="en"><head><meta charset="utf-8">'
            f'<meta name="viewport" content="width=device-width,initial-scale=1"><title>{_e(title)} · BaboJUBus</title>'
            f'<style>{STYLE}</style></head><body><header><strong>BaboJUBus</strong>{nav}</header>'
            f'<main><h1>{_e(title)}</h1>{body}</main></body></html>'
        )
        return HTMLResponse(document, status_code=status, headers=self.headers)

    def _client_address(self, request: Request) -> str:
        return client_address(request, self.client_ip_header)

    def _host_ok(self, request: Request) -> bool:
        return request.headers.get("host", "").lower() in self.allowed_hosts

    def _origin_ok(self, request: Request) -> bool:
        origin = request.headers.get("origin")
        return origin is None or origin == self.settings.public_url

    async def _csrf(self, request: Request) -> str | None:
        session = request.cookies.get(self.cookie)
        return await asyncio.to_thread(self.provider.session_csrf, session)

    async def _guard(self, request: Request, *, post: bool = False):
        """Return (csrf, form, None) for an authorized request or (None, None, response)."""
        if not self._host_ok(request):
            return None, None, Response("Invalid Host header", status_code=421)
        csrf = await self._csrf(request)
        if csrf is None:
            target = request.url.path + (f"?{request.url.query}" if request.url.query else "")
            if post:
                return None, None, self._page("Session expired", '<p><a href="/console/login">Sign in again</a>.</p>', status=401)
            return None, None, RedirectResponse(f"/console/login?next={quote(target, safe='')}", status_code=303)
        form = None
        if post:
            form = await request.form()
            supplied = str(form.get("csrf", "")).encode("utf-8")
            if not self._origin_ok(request) or not compare_digest(supplied, csrf.encode("utf-8")):
                return None, None, self._page("Request rejected", "<p>Invalid form token.</p>", status=403, csrf=csrf)
        return csrf, form, None

    # -- sign-in ---------------------------------------------------------------------------
    async def home(self, request: Request) -> Response:
        return RedirectResponse("/console", status_code=303)

    @staticmethod
    def _safe_next(value: str | None) -> str:
        if value and value.startswith("/") and not value.startswith("//") and "\\" not in value:
            return value
        return "/console"

    def _login_form(self, next_url: str, error: str = "", status: int = 200) -> HTMLResponse:
        message = f'<p class="error">{_e(error)}</p>' if error else ""
        return self._page("Sign in", (
            f'{message}<form method="post" action="/console/login" class="card">'
            f'<input type="hidden" name="next" value="{_e(next_url)}">'
            '<label>Owner password <input type="password" name="password" autocomplete="current-password" required autofocus></label> '
            '<button>Sign in</button></form>'
        ), status=status)

    async def login(self, request: Request) -> Response:
        if not self._host_ok(request):
            return Response("Invalid Host header", status_code=421)
        if request.method == "GET":
            return self._login_form(self._safe_next(request.query_params.get("next")))
        form = await request.form()
        next_url = self._safe_next(str(form.get("next", "")))
        if not self._origin_ok(request):
            return self._login_form(next_url, "Request rejected.", 403)
        address = self._client_address(request)
        if self.limiter.blocked(address):
            return self._login_form(next_url, "Too many failed attempts. Try again later.", 429)
        if self.limiter.slow():
            await asyncio.sleep(3)
        supplied = str(form.get("password", "")).encode("utf-8")
        if not compare_digest(supplied, self.password):
            self.limiter.fail(address)
            await asyncio.sleep(0.5)
            return self._login_form(next_url, "Incorrect password.", 401)
        session, _ = await asyncio.to_thread(self.provider.create_session)
        response = RedirectResponse(next_url, status_code=303)
        response.set_cookie(
            self.cookie, session, max_age=self.settings.session_seconds, path="/",
            secure=self.secure, httponly=True, samesite="lax",
        )
        return response

    async def logout(self, request: Request) -> Response:
        _, _, denied = await self._guard(request, post=True)
        if denied:
            return denied
        await asyncio.to_thread(self.provider.end_session, request.cookies.get(self.cookie))
        response = RedirectResponse("/console/login", status_code=303)
        response.delete_cookie(self.cookie, path="/", secure=self.secure, httponly=True, samesite="lax")
        return response

    # -- OAuth consent ---------------------------------------------------------------------
    async def consent(self, request: Request) -> Response:
        csrf, form, denied = await self._guard(request, post=request.method == "POST")
        if denied:
            return denied
        if request.method == "GET":
            request_id = request.query_params.get("request", "")
            pending = await asyncio.to_thread(self.provider.pending, request_id) if request_id else None
            if pending is None:
                return self._page("Authorization request", "<p>This request is unknown or expired. Start the connection again.</p>", status=404, csrf=csrf)
            options = "".join(f'<option value="{_e(worker)}">{_e(worker)}</option>' for worker in self.config.workers)
            body = (
                '<div class="card"><p>An application asks to act as a BaboJUBus worker. It will be able to claim tasks '
                'assigned to the selected worker, read their artifacts and submit results.</p><table>'
                f'<tr><th>Application</th><td>{_e(pending["client_name"] or "(unnamed)")}<br><span class="muted">{_e(pending["client_id"])}</span></td></tr>'
                f'<tr><th>Returns to</th><td>{_e(pending["redirect_uri"])}</td></tr>'
                f'<tr><th>Scopes</th><td>{_e(" ".join(pending["scopes"]))}</td></tr></table></div>'
                '<form method="post" action="/oauth/consent" class="card">'
                f'<input type="hidden" name="csrf" value="{_e(csrf)}"><input type="hidden" name="request" value="{_e(request_id)}">'
                f'<label>Act as worker <select name="worker">{options}</select></label> '
                '<button name="action" value="approve">Approve</button> <button name="action" value="deny">Deny</button></form>'
            )
            return self._page("Authorize application", body, csrf=csrf)
        assert form is not None
        action = form.get("action")
        worker = str(form.get("worker", "")) if action == "approve" else None
        if action not in ("approve", "deny") or (worker is not None and worker not in self.config.workers):
            return self._page("Authorization request", "<p>Choose a registered worker.</p>", status=400, csrf=csrf)
        redirect = await asyncio.to_thread(self.provider.decide, str(form.get("request", "")), worker)
        if redirect is None:
            return self._page("Authorization request", "<p>This request is unknown or expired. Start the connection again.</p>", status=404, csrf=csrf)
        return RedirectResponse(redirect, status_code=303)

    # -- batches ---------------------------------------------------------------------------
    def _batch_rows(self) -> list[dict[str, Any]]:
        # Aggregate in Python: payload JSON is parsed here, not by the database (portable, NUL-safe).
        with self.queue._store.transaction(read_only=True) as db:
            batches = db.execute(
                "SELECT id, created_at FROM batches ORDER BY created_at DESC, id LIMIT ?", (BATCH_LIMIT,),
            ).fetchall()
            ids = [row["id"] for row in batches]
            tasks = db.execute(
                f"SELECT batch, worker, state, payload FROM tasks WHERE batch IN ({','.join('?' * len(ids))})", ids,
            ).fetchall() if ids else []
        rows = {row["id"]: {"id": row["id"], "created_at": row["created_at"], "total": 0, "queued": 0, "claimed": 0,
                            "done": 0, "workers": set(), "projects": set()} for row in batches}
        for task in tasks:
            row = rows[task["batch"]]
            row["total"] += 1
            row["queued"] += task["state"] == "queued"
            row["claimed"] += task["state"] == "claimed"
            row["done"] += task["state"] in TERMINAL_STATES
            row["workers"].add(task["worker"])
            try:
                project = json.loads(task["payload"]).get("project")
            except (ValueError, AttributeError):
                project = None
            if isinstance(project, str):
                row["projects"].add(project)
        return [{**row, "workers": ", ".join(sorted(row["workers"])), "projects": ", ".join(sorted(row["projects"]))}
                for row in rows.values()]

    async def batches(self, request: Request) -> Response:
        csrf, _, denied = await self._guard(request)
        if denied:
            return denied
        rows = await asyncio.to_thread(self._batch_rows)
        if not rows:
            return self._page("Batches", '<p class="muted">No batches yet.</p>', csrf=csrf)
        body = "<table><tr><th>Batch</th><th>Created</th><th>Project</th><th>Worker</th><th>Queued</th><th>Claimed</th><th>Finished</th></tr>"
        for row in rows:
            body += (
                f'<tr><td><a href="/console/batches/{quote(row["id"], safe="")}">{_e(row["id"])}</a></td>'
                f'<td>{_time(row["created_at"])}</td><td>{_e(row["projects"])}</td><td>{_e(row["workers"])}</td>'
                f'<td>{row["queued"] or 0}</td><td>{row["claimed"] or 0}</td><td>{row["done"] or 0} / {row["total"]}</td></tr>'
            )
        return self._page("Batches", body + "</table>", csrf=csrf)

    def _batch_detail(self, batch_id: str):
        status = self.queue.status(batch_id)
        with self.queue._store.transaction(read_only=True) as db:
            payloads = {
                row["id"]: json.loads(row["payload"])
                for row in db.execute("SELECT id, payload FROM tasks WHERE batch = ?", (batch_id,))
            }
        return status, payloads

    async def batch(self, request: Request) -> Response:
        csrf, _, denied = await self._guard(request)
        if denied:
            return denied
        batch_id = request.path_params["batch_id"]
        try:
            status, payloads = await asyncio.to_thread(self._batch_detail, batch_id)
        except BridgeError:
            return self._page("Batch", "<p>Unknown batch.</p>", status=404, csrf=csrf)
        body = ""
        for task in status["tasks"]:
            payload = payloads.get(task["task_id"], {})
            result = task["result"] or {}
            body += (
                f'<div class="card"><h2>{_e(task["task_id"])} {_state(task["state"])}</h2><table>'
                f'<tr><th>Project / role</th><td>{_e(payload.get("project"))} · {_e(payload.get("role"))} · '
                f'{_e(payload.get("model"))} {_e(payload.get("effort"))}</td></tr>'
                f'<tr><th>Worker</th><td>{_e(task["worker"])} (revision {task["revision"]})</td></tr>'
                f'<tr><th>Lease</th><td>claimed {_time(task["claimed_at"])}, until {_time(task["lease_until"])}</td></tr>'
                f'<tr><th>Files</th><td>{_e(", ".join(payload.get("allowed_paths") or []))}</td></tr>'
                f'<tr><th>Progress</th><td>{_e(task["progress"] or "—")}</td></tr></table>'
                f'<h3>Instruction</h3><pre>{_e(payload.get("instruction"))}</pre>'
            )
            if result:
                body += (
                    f'<h3>Result {_state(result.get("outcome", ""))}</h3>'
                    f'<p class="muted">model {_e(result.get("model") or "—")}, effort {_e(result.get("effort") or "—")}, '
                    f'run {_e(result.get("run_reference") or "—")}</p><pre>{_e(result.get("body"))}</pre>'
                )
            body += "</div>"
        if status["notifications"]:
            body += "<h2>Notifications</h2><table><tr><th>Kind</th><th>Worker</th><th>Attempts</th><th>State</th><th>Detail</th></tr>"
            for notice in status["notifications"]:
                body += (
                    f'<tr><td>{_e(notice.get("kind"))}</td><td>{_e(notice.get("worker"))}</td><td>{_e(_attempts(notice))}</td>'
                    f'<td>{_e(notice.get("state"))}</td><td>{_e(notice.get("detail"))}</td></tr>'
                )
            body += "</table>"
        return self._page(f"Batch {batch_id}", body, csrf=csrf)

    # -- connections -----------------------------------------------------------------------
    async def connections(self, request: Request) -> Response:
        csrf, _, denied = await self._guard(request)
        if denied:
            return denied
        grants = await asyncio.to_thread(self.provider.grants)
        if not grants:
            return self._page("Connections", '<p class="muted">No connected applications.</p>', csrf=csrf)
        body = "<table><tr><th>Application</th><th>Worker</th><th>Connected</th><th>Last used</th><th></th></tr>"
        for grant in grants:
            body += (
                f'<tr><td>{_e(grant["client_name"] or "(unnamed)")}<br><span class="muted">{_e(grant["client_id"])}</span></td>'
                f'<td>{_e(grant["worker"])}</td><td>{_time(grant["created_at"])}</td><td>{_time(grant["last_used_at"])}</td>'
                f'<td><form method="post" action="/console/connections/revoke" style="margin:0">'
                f'<input type="hidden" name="csrf" value="{_e(csrf)}"><input type="hidden" name="grant" value="{_e(grant["id"])}">'
                '<button>Disconnect</button></form></td></tr>'
            )
        return self._page("Connections", body + "</table>", csrf=csrf)

    async def revoke(self, request: Request) -> Response:
        _, form, denied = await self._guard(request, post=True)
        if denied:
            return denied
        assert form is not None
        await asyncio.to_thread(self.provider.revoke_grant, str(form.get("grant", "")))
        return RedirectResponse("/console/connections", status_code=303)
