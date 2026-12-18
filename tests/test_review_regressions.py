"""Regression tests for the independent review findings (F1-F13, I2, I6)."""
import asyncio
import base64
import hashlib
import os
import re
import secrets
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import httpx

from babojubus import auth_server
from babojubus._storage import _Store, validate_database_url
from babojubus._subscriptions import EventSubscriptions
from babojubus.config import AuthServer, Config, Hub
from babojubus.dispatcher import Dispatcher
from babojubus.doorbell import Doorbell
from babojubus.errors import PublicBridgeError
from babojubus.queue import Queue, Task
from babojubus.remote import RemoteDispatcher
from babojubus.server import worker_server

PUBLIC = "https://bridge.example.com"
PASSWORD = "owner-password-for-tests"
REDIRECT = "https://chatgpt.com/connector/oauth/abc"
NODE_A = "node-a-token-" + "a" * 32
NODE_B = "node-b-token-" + "b" * 32
SAMPLE = Task(project="p", role="reviewer", effort="high", instruction="Check.", allowed_paths=["a.py"], artifacts={"a.py": "x\n"})


def pkce():
    verifier = secrets.token_urlsafe(48)
    return verifier, base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip("=")


class HubServerCase(unittest.IsolatedAsyncioTestCase):
    """A Hub with the built-in authorization server, two nodes and the console, served in-process."""

    extra_auth: dict = {}

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.config = Config.model_validate({
            "database": str(Path(self.tmp.name) / "hub.sqlite3"),
            "workers": {"dot": {}},
            "auth_server": {"public_url": PUBLIC, **self.extra_auth},
            "nodes": {"a": {"token_env": "NODE_A"}, "b": {"token_env": "NODE_B"}},
        })
        self.store = _Store(self.config.database)
        self.queue = Queue(self.store, 1800)
        events = EventSubscriptions(self.store, clock=time.time)
        self.dispatcher = Dispatcher(self.queue, self.config, doorbell=Doorbell(self.store, self.config, clock=time.time, events=events))
        with patch.dict(os.environ, {"BABOJUBUS_OWNER_PASSWORD": PASSWORD, "NODE_A": NODE_A, "NODE_B": NODE_B}):
            self.app = worker_server(
                self.queue, self.config, 8731, events=events, oauth=True, host="0.0.0.0", dispatcher=self.dispatcher,
            ).streamable_http_app()

    def running(self):
        """Serve the app (lifespan + client) inside the calling test's own task."""
        case = self

        class Running:
            async def __aenter__(self):
                self.lifespan = case.app.router.lifespan_context(case.app)
                await self.lifespan.__aenter__()
                case.http = httpx.AsyncClient(transport=httpx.ASGITransport(case.app), base_url=PUBLIC, follow_redirects=False)
                return case.http

            async def __aexit__(self, *exc):
                await case.http.aclose()
                return await self.lifespan.__aexit__(*exc)

        return Running()

    def node(self, token):
        return {"Authorization": f"Bearer {token}"}

    async def register(self, **extra):
        return await self.http.post("/register", json={
            "client_name": "ChatGPT", "redirect_uris": [REDIRECT], "token_endpoint_auth_method": "none",
            "grant_types": ["authorization_code", "refresh_token"], **extra,
        })

    async def code(self, client_id):
        verifier, challenge = pkce()
        location = (await self.http.get("/authorize", params={
            "response_type": "code", "client_id": client_id, "redirect_uri": REDIRECT, "state": "s",
            "code_challenge": challenge, "code_challenge_method": "S256",
        })).headers["location"]
        path = location[len(PUBLIC):]
        await self.http.post("/console/login", data={"password": PASSWORD, "next": path})
        page = (await self.http.get(path)).text
        csrf = re.search(r'name="csrf" value="([^"]+)"', page).group(1)
        approved = await self.http.post("/oauth/consent", data={
            "csrf": csrf, "request": parse_qs(urlsplit(location).query)["request"][0], "worker": "dot", "action": "approve",
        })
        return parse_qs(urlsplit(approved.headers["location"]).query)["code"][0], verifier


class NodeIsolationTests(HubServerCase):
    async def test_f1_rejected_submission_does_not_claim_the_batch_id(self):
        async with self.running():
            for body in (
                {"batch_id": "future", "worker": "dot", "channel": "bogus", "tasks": [SAMPLE.model_dump()]},
                {"batch_id": "future", "worker": "dot", "channel": "none", "tasks": []},
                {"batch_id": "x" * 500, "worker": "dot", "channel": "none", "tasks": [SAMPLE.model_dump()]},
            ):
                self.assertEqual((await self.http.post("/node/v1/batches", json=body, headers=self.node(NODE_A))).status_code, 400)
            with self.store.transaction(read_only=True) as db:
                self.assertEqual(db.execute("SELECT COUNT(*) FROM node_batches").fetchone()[0], 0)
            # The Hub (or another node) can still use the ID, and node A sees nothing.
            await self.dispatcher.batch_send("future", "dot", [SAMPLE], channel="none")
            self.assertEqual((await self.http.get("/node/v1/batches/future", headers=self.node(NODE_A))).status_code, 404)
            injected = await self.http.post(
                "/node/v1/tasks/future:1/instructions", json={"request_id": "r1", "instruction": "x"}, headers=self.node(NODE_A),
            )
            self.assertEqual(injected.status_code, 404)

    async def test_f1_local_and_node_batches_cannot_take_each_others_ids(self):
        async with self.running():
            body = {"batch_id": "owned", "worker": "dot", "channel": "none", "tasks": [SAMPLE.model_dump()]}
            self.assertEqual((await self.http.post("/node/v1/batches", json=body, headers=self.node(NODE_A))).status_code, 200)
            self.assertEqual((await self.http.post("/node/v1/batches", json=body, headers=self.node(NODE_A))).status_code, 200)
            self.assertEqual((await self.http.post("/node/v1/batches", json=body, headers=self.node(NODE_B))).status_code, 409)
            with self.assertRaises(PublicBridgeError) as local:
                await self.dispatcher.batch_send("owned", "dot", [SAMPLE], channel="none")
            self.assertEqual(local.exception.code, "BATCH_CONFLICT")
            await self.dispatcher.batch_send("local", "dot", [SAMPLE], channel="none")
            taken = await self.http.post("/node/v1/batches", json={**body, "batch_id": "local"}, headers=self.node(NODE_A))
            self.assertEqual(taken.status_code, 409)

    async def test_f9_f10_bad_numbers_bodies_and_wait_limits(self):
        async with self.running():
            await self.http.post("/node/v1/batches", json={
                "batch_id": "w", "worker": "dot", "channel": "none", "tasks": [SAMPLE.model_dump()]}, headers=self.node(NODE_A))
            for wait in ("²", "9" * 5000, "-1", "1.5"):
                self.assertEqual((await self.http.get("/node/v1/batches/w", params={"wait": wait}, headers=self.node(NODE_A))).status_code, 400)
            odd = await self.http.post("/node/v1/batches", content=b"{}", headers={**self.node(NODE_A), "Content-Length": "²".encode("latin-1")})
            self.assertIn(odd.status_code, (400, 411))
            deep = await self.http.post("/node/v1/batches", content=b"[" * 200000, headers={**self.node(NODE_A), "Content-Type": "application/json"})
            self.assertEqual(deep.status_code, 400)
            # Only MAX_WAITS_PER_NODE long polls per node; extra ones get 429 with Retry-After.
            started = time.monotonic()
            waits = [self.http.get("/node/v1/batches/w", params={"wait": 3}, headers=self.node(NODE_A)) for _ in range(6)]
            results = await asyncio.gather(*waits)
            codes = sorted(result.status_code for result in results)
            self.assertEqual(codes, [200, 200, 200, 200, 429, 429])
            busy = next(result for result in results if result.status_code == 429)
            self.assertEqual((busy.headers["retry-after"], busy.json()["error"]["code"]), ("2", "TOO_MANY_WAITS"))
            self.assertLess(time.monotonic() - started, 10)
            # Another node is not affected by node A's waits.
            self.assertEqual((await self.http.get("/node/v1/batches/w", headers=self.node(NODE_B))).status_code, 404)
            with self.store.transaction(read_only=True) as db:
                self.assertEqual(db.execute("SELECT state FROM tasks WHERE id = 'w:1'").fetchone()[0], "queued")


class OAuthHardeningTests(HubServerCase):
    async def test_f2_parallel_redemption_and_refresh_never_500(self):
        async with self.running():
            client_id = (await self.register()).json()["client_id"]
            code, verifier = await self.code(client_id)
            form = {"grant_type": "authorization_code", "code": code, "redirect_uri": REDIRECT, "client_id": client_id,
                    "code_verifier": verifier}
            results = await asyncio.gather(*[self.http.post("/token", data=form) for _ in range(6)])
            self.assertEqual(sorted(result.status_code for result in results), [200, 400, 400, 400, 400, 400])
            refresh = next(result for result in results if result.status_code == 200).json()["refresh_token"]
            rotations = await asyncio.gather(*[self.http.post("/token", data={
                "grant_type": "refresh_token", "refresh_token": refresh, "client_id": client_id}) for _ in range(6)])
            self.assertTrue(all(result.status_code in (200, 400) for result in rotations), [r.status_code for r in rotations])

    async def test_f3_registration_cap_evicts_unused_clients_and_reports_400(self):
        async with self.running():
            self.config.auth_server.max_clients = 3
            with patch.object(auth_server, "UNUSED_CLIENT_SECONDS", 0):
                ids = [(await self.register()).json()["client_id"] for _ in range(5)]
            with self.store.transaction(read_only=True) as db:
                remaining = {row[0] for row in db.execute("SELECT client_id FROM oauth_clients")}
            self.assertEqual(len(remaining), 3)
            self.assertIn(ids[-1], remaining)
            # Clients still within their unused window are not evicted: the cap is reported as a 400.
            full = await self.register()
            self.assertEqual(full.status_code, 400)
            self.assertEqual(full.json()["error"], "invalid_client_metadata")

    async def test_f4_redirect_uris_must_be_https_or_loopback(self):
        async with self.running():
            for uri in ("javascript:alert(1)", "http://evil.example/cb", "data:text/html,x", "custom://cb", "https://a.example/cb#frag"):
                response = await self.register(redirect_uris=[uri])
                self.assertEqual(response.status_code, 400, uri)
            self.assertEqual((await self.register(redirect_uris=["http://127.0.0.1:3000/cb"])).status_code, 201)

    async def test_f9_f13_authorize_rejects_foreign_resource_and_caps_pending(self):
        async with self.running():
            client_id = (await self.register()).json()["client_id"]
            _, challenge = pkce()
            params = {"response_type": "code", "client_id": client_id, "redirect_uri": REDIRECT, "state": "s",
                      "code_challenge": challenge, "code_challenge_method": "S256"}
            foreign = await self.http.get("/authorize", params={**params, "resource": "https://other.example/mcp"})
            self.assertIn("error=invalid_target", foreign.headers["location"])
            good = await self.http.get("/authorize", params={**params, "resource": f"{PUBLIC}/mcp"})
            self.assertTrue(good.headers["location"].startswith(f"{PUBLIC}/oauth/consent"))
            for _ in range(auth_server.MAX_PENDING_PER_CLIENT):
                last = await self.http.get("/authorize", params=params)
            self.assertIn("error=temporarily_unavailable", last.headers["location"])

    async def test_f5_f10_i6_login_limiter_is_per_address_and_csrf_is_safe(self):
        async with self.running():
            self.config.auth_server.client_ip_header = "CF-Connecting-IP"
            console_app = self.app  # same app; the Console reads the header name at construction
            with patch.dict(os.environ, {"BABOJUBUS_OWNER_PASSWORD": PASSWORD, "NODE_A": NODE_A, "NODE_B": NODE_B}):
                app = worker_server(self.queue, self.config, 8731, events=EventSubscriptions(self.store, clock=time.time),
                                    oauth=True, host="0.0.0.0", dispatcher=self.dispatcher).streamable_http_app()
            self.assertIsNot(app, console_app)
            async with app.router.lifespan_context(app), httpx.AsyncClient(
                transport=httpx.ASGITransport(app), base_url=PUBLIC, follow_redirects=False,
            ) as http:
                with patch("babojubus.web.asyncio.sleep"):
                    for _ in range(12):
                        await http.post("/console/login", data={"password": "wrong"}, headers={"CF-Connecting-IP": "203.0.113.9"})
                    blocked = await http.post("/console/login", data={"password": PASSWORD}, headers={"CF-Connecting-IP": "203.0.113.9"})
                    owner = await http.post("/console/login", data={"password": PASSWORD}, headers={"CF-Connecting-IP": "198.51.100.7"})
                self.assertEqual(blocked.status_code, 429)
                self.assertEqual(owner.status_code, 303)
                page = await http.get("/console")
                self.assertEqual(page.headers["strict-transport-security"], "max-age=31536000")
                self.assertEqual(page.headers["x-frame-options"], "DENY")
                odd = await http.post("/console/logout", data={"csrf": "é" * 10})
                self.assertEqual(odd.status_code, 403)


class AnonymousLimitTests(HubServerCase):
    extra_auth = {"client_ip_header": "CF-Connecting-IP"}

    async def test_n1_register_and_authorize_are_rate_limited_per_address(self):
        async with self.running():
            for _ in range(20):
                ok = await self.http.post("/register", json={"redirect_uris": [REDIRECT], "token_endpoint_auth_method": "none"},
                                          headers={"CF-Connecting-IP": "203.0.113.5"})
                self.assertEqual(ok.status_code, 201)
            limited = await self.http.post("/register", json={"redirect_uris": [REDIRECT]}, headers={"CF-Connecting-IP": "203.0.113.5"})
            self.assertEqual((limited.status_code, limited.headers["retry-after"]), (429, "60"))
            other = await self.http.post("/register", json={"redirect_uris": [REDIRECT], "token_endpoint_auth_method": "none"},
                                         headers={"CF-Connecting-IP": "198.51.100.1"})
            self.assertEqual(other.status_code, 201)

    async def test_n1b_owner_signs_in_while_many_addresses_fail(self):
        async with self.running():
            from babojubus import web
            with patch.object(web, "LOGIN_FAILURES_GLOBAL", 5), patch("babojubus.web.asyncio.sleep") as sleep:
                for index in range(8):
                    await self.http.post("/console/login", data={"password": "wrong"}, headers={"CF-Connecting-IP": f"192.0.2.{index}"})
                owner = await self.http.post("/console/login", data={"password": PASSWORD}, headers={"CF-Connecting-IP": "198.51.100.9"})
            self.assertEqual(owner.status_code, 303)
            self.assertIn(3, [call.args[0] for call in sleep.call_args_list])


class RedirectAllowlistTests(HubServerCase):
    extra_auth = {"redirect_hosts": ["chatgpt.com"]}

    async def test_f4_allowlist(self):
        async with self.running():
            self.assertEqual((await self.register()).status_code, 201)
            self.assertEqual((await self.register(redirect_uris=["https://evil.example/cb"])).status_code, 400)


class ConfigAndClientTests(unittest.TestCase):
    def test_f6_database_url_policy(self):
        validate_database_url("postgresql://u@db.example:5432/d?sslmode=verify-full&sslrootcert=/ca.pem")
        validate_database_url("postgresql://u@db.example/d?sslmode=verify-ca")
        for bad in ("postgresql://u@db.example/d", "postgresql://u@db.example/d?sslmode=require",
                    "postgresql://u@db.example/d?sslmode=verify-full&password=x",
                    "postgresql://u@db.example/d?sslmode=verify-full&sslmode=disable",
                    "postgresql://u@db.example/d?sslmode=verify-full&hostaddr=10.0.0.1",
                    "postgresql://u:p@db.example/d?sslmode=verify-full"):
            with self.assertRaises(ValueError, msg=bad):
                validate_database_url(bad)

    def test_i2_public_url_is_normalized(self):
        for raw, expected in (("https://Bridge.Example.com:443/", "https://bridge.example.com"),
                              ("https://bridge.example.com:8443", "https://bridge.example.com:8443"),
                              ("http://LOCALHOST:80", "http://localhost")):
            self.assertEqual(AuthServer(public_url=raw).public_url, expected)

    def test_f12_remote_wait_never_spins_and_rounds_up(self):
        calls = []

        def handler(request):
            calls.append(request.url.params.get("wait"))
            return httpx.Response(200, json={"batch_id": "b", "tasks": [{"state": "queued"}], "notifications": []})

        with patch.dict(os.environ, {"NODE_TOKEN": NODE_A}):
            remote = RemoteDispatcher(Hub(url="https://hub.example.com", token_env="NODE_TOKEN"), transport=httpx.MockTransport(handler))
        remote.batch_status("b", wait=1)
        self.assertEqual(calls[0], "1")  # rounds up instead of sending wait=0
        calls.clear()
        started = time.monotonic()
        with patch("babojubus.remote.HUB_WAIT_SECONDS", 1):
            remote.batch_status("b", wait=3)  # the mock answers at once: sleep instead of spinning
        self.assertGreaterEqual(time.monotonic() - started, 1.5)
        self.assertLessEqual(len(calls), 4)


if __name__ == "__main__":
    unittest.main()
