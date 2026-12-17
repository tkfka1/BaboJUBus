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
from babojubus._storage import _Store
from babojubus._subscriptions import EventSubscriptions
from babojubus.config import Config
from babojubus.queue import Queue, Task
from babojubus.server import worker_server

PUBLIC = "https://bridge.example.com"
PASSWORD = "owner-password-for-tests"
REDIRECT = "https://client.example.com/callback"


def pkce() -> tuple[str, str]:
    verifier = secrets.token_urlsafe(48)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip("=")
    return verifier, challenge


def csrf_of(page: str) -> str:
    return re.search(r'name="csrf" value="([^"]+)"', page).group(1)


class BuiltinAuthTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.config = Config.model_validate({
            "database": str(Path(self.tmp.name) / "state.sqlite3"),
            "workers": {"dot": {}, "other": {}},
            "auth_server": {"public_url": PUBLIC},
        })
        self.store = _Store(self.config.database)
        self.queue = Queue(self.store, 1800)
        self.events = EventSubscriptions(self.store, clock=time.time)

    def app(self):
        with patch.dict(os.environ, {"BABOJUBUS_OWNER_PASSWORD": PASSWORD}):
            return worker_server(self.queue, self.config, 8731, events=self.events, oauth=True, host="0.0.0.0").streamable_http_app()

    def client(self, app, origin=PUBLIC):
        return httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url=origin, follow_redirects=False)

    async def connect(self, http, worker="dot"):
        """Run registration, authorization, owner sign-in, consent and code exchange."""
        registered = await http.post("/register", json={
            "client_name": "ChatGPT", "redirect_uris": [REDIRECT],
            "grant_types": ["authorization_code", "refresh_token"], "token_endpoint_auth_method": "none",
        })
        self.assertEqual(registered.status_code, 201, registered.text)
        client_id = registered.json()["client_id"]
        verifier, challenge = pkce()
        authorize = await http.get("/authorize", params={
            "response_type": "code", "client_id": client_id, "redirect_uri": REDIRECT, "state": "xyz",
            "code_challenge": challenge, "code_challenge_method": "S256", "resource": f"{PUBLIC}/mcp",
        })
        self.assertEqual(authorize.status_code, 302, authorize.text)
        consent_url = authorize.headers["location"]
        self.assertTrue(consent_url.startswith(f"{PUBLIC}/oauth/consent?request="))
        consent_path = consent_url[len(PUBLIC):]

        redirected = await http.get(consent_path)
        if redirected.status_code != 200:
            self.assertEqual(redirected.status_code, 303)
            self.assertTrue(redirected.headers["location"].startswith("/console/login?next="))
            bad = await http.post("/console/login", data={"password": "wrong", "next": consent_path})
            self.assertEqual(bad.status_code, 401)
            signed_in = await http.post("/console/login", data={"password": PASSWORD, "next": consent_path})
            self.assertEqual(signed_in.status_code, 303)
            self.assertEqual(signed_in.headers["location"], consent_path)
            self.assertIn("httponly", signed_in.headers["set-cookie"].lower())
            self.assertIn("secure", signed_in.headers["set-cookie"].lower())

        page = await http.get(consent_path)
        self.assertEqual(page.status_code, 200)
        self.assertIn("ChatGPT", page.text)
        request_id = parse_qs(urlsplit(consent_url).query)["request"][0]
        forged = await http.post("/oauth/consent", data={"csrf": "nope", "request": request_id, "worker": worker, "action": "approve"})
        self.assertEqual(forged.status_code, 403)
        approved = await http.post("/oauth/consent", data={
            "csrf": csrf_of(page.text), "request": request_id, "worker": worker, "action": "approve",
        })
        self.assertEqual(approved.status_code, 303)
        callback = urlsplit(approved.headers["location"])
        self.assertEqual(f"{callback.scheme}://{callback.netloc}{callback.path}", REDIRECT)
        query = parse_qs(callback.query)
        self.assertEqual(query["state"], ["xyz"])
        self.assertEqual(query["iss"], [PUBLIC])
        code = query["code"][0]

        wrong = await http.post("/token", data={
            "grant_type": "authorization_code", "code": code, "redirect_uri": REDIRECT,
            "client_id": client_id, "code_verifier": "x" * 50,
        })
        self.assertEqual(wrong.status_code, 400)
        token = await http.post("/token", data={
            "grant_type": "authorization_code", "code": code, "redirect_uri": REDIRECT,
            "client_id": client_id, "code_verifier": verifier,
        })
        self.assertEqual(token.status_code, 200, token.text)
        replay = await http.post("/token", data={
            "grant_type": "authorization_code", "code": code, "redirect_uri": REDIRECT,
            "client_id": client_id, "code_verifier": verifier,
        })
        self.assertEqual(replay.status_code, 400)
        return client_id, token.json()

    async def mcp(self, http, access, method="tools/list", params=None):
        return await http.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}}, headers={
            "Authorization": f"Bearer {access}", "Accept": "application/json, text/event-stream",
            "Content-Type": "application/json", "MCP-Protocol-Version": "2025-11-25",
        })

    async def test_full_oauth_flow_and_worker_identity(self):
        app = self.app()
        sample = Task(project="p", role="reviewer", effort="high", instruction="Check it.", allowed_paths=["a.py"],
                      artifacts={"a.py": "print(1)\n"})
        self.queue.enqueue("b1", "dot", [sample], "none")
        self.queue.enqueue("b2", "other", [sample], "none")
        async with app.router.lifespan_context(app), self.client(app) as http:
            metadata = (await http.get("/.well-known/oauth-authorization-server")).json()
            self.assertEqual(metadata["issuer"], PUBLIC)
            self.assertIn("S256", metadata["code_challenge_methods_supported"])
            resource = (await http.get("/.well-known/oauth-protected-resource/mcp")).json()
            self.assertEqual(resource["resource"], f"{PUBLIC}/mcp")
            self.assertEqual(resource["authorization_servers"], [PUBLIC])
            self.assertEqual((await http.post("/mcp", json={})).status_code, 401)

            client_id, tokens = await self.connect(http)
            self.assertEqual(tokens["scope"], "bridge:worker")
            claim = await self.mcp(http, tokens["access_token"], "tools/call", {"name": "bridge_claim_tasks", "arguments": {}})
            self.assertEqual(claim.status_code, 200, claim.text)
            claimed = claim.json()["result"]["structuredContent"]["tasks"]
            self.assertEqual([task["batch_id"] for task in claimed], ["b1"])

            def refresh(token):
                return http.post("/token", data={"grant_type": "refresh_token", "refresh_token": token, "client_id": client_id})

            refreshed = await refresh(tokens["refresh_token"])
            self.assertEqual(refreshed.status_code, 200, refreshed.text)
            # The previous access token stays valid until it expires; the new one works too.
            self.assertEqual((await self.mcp(http, tokens["access_token"])).status_code, 200)
            self.assertEqual((await self.mcp(http, refreshed.json()["access_token"])).status_code, 200)
            # A lost refresh response can be retried with the old refresh token inside the grace window.
            retried = await refresh(tokens["refresh_token"])
            self.assertEqual(retried.status_code, 200, retried.text)
            # Reuse after the grace window is treated as a leak: the whole connection ends.
            with patch.object(auth_server, "REFRESH_GRACE_SECONDS", -1):
                self.assertEqual((await refresh(tokens["refresh_token"])).status_code, 400)
            for token in (refreshed.json(), retried.json(), tokens):
                self.assertEqual((await self.mcp(http, token["access_token"])).status_code, 401)
            self.assertEqual((await refresh(retried.json()["refresh_token"])).status_code, 400)

            client_id, tokens = await self.connect(http)
            page = await http.get("/console/connections")
            self.assertIn("ChatGPT", page.text)
            grant = re.search(r'name="grant" value="([^"]+)"', page.text).group(1)
            revoked = await http.post("/console/connections/revoke", data={"csrf": csrf_of(page.text), "grant": grant})
            self.assertEqual(revoked.status_code, 303)
            self.assertEqual((await self.mcp(http, tokens["access_token"])).status_code, 401)
            self.assertEqual((await refresh(tokens["refresh_token"])).status_code, 400)

    async def test_console_pages_and_guards(self):
        app = self.app()
        sample = Task(project="proj<x>", role="reviewer", effort="high", instruction="<script>alert(1)</script>",
                      allowed_paths=["a.py"], artifacts={"a.py": "x\n"})
        self.queue.enqueue("b1", "dot", [sample], "none")
        async with app.router.lifespan_context(app), self.client(app) as http:
            self.assertEqual((await http.get("/healthz")).text, "ok")
            self.assertEqual((await http.get("/console")).status_code, 303)
            await http.post("/console/login", data={"password": PASSWORD})
            listing = await http.get("/console")
            self.assertEqual(listing.status_code, 200)
            self.assertIn("proj&lt;x&gt;", listing.text)
            self.assertIn("default-src 'none'", listing.headers["content-security-policy"])
            detail = await http.get("/console/batches/b1")
            self.assertIn("&lt;script&gt;", detail.text)
            self.assertNotIn("<script>", detail.text)
            self.assertEqual((await http.get("/console/batches/missing")).status_code, 404)
            cross = await http.post("/console/logout", data={"csrf": csrf_of(listing.text)}, headers={"Origin": "https://evil.example"})
            self.assertEqual(cross.status_code, 403)
            out = await http.post("/console/logout", data={"csrf": csrf_of(listing.text)})
            self.assertEqual(out.status_code, 303)
            self.assertEqual((await http.get("/console")).status_code, 303)
            redirect = await http.post("/console/login", data={"password": PASSWORD, "next": "//evil.example/"})
            self.assertEqual(redirect.headers["location"], "/console")
            async with self.client(app, "https://attacker.example") as other:
                self.assertEqual((await other.get("/console/login")).status_code, 421)

    async def test_deny_and_login_limit(self):
        app = self.app()
        async with app.router.lifespan_context(app), self.client(app) as http:
            registered = (await http.post("/register", json={
                "redirect_uris": [REDIRECT], "token_endpoint_auth_method": "none",
            })).json()
            _, challenge = pkce()
            consent = (await http.get("/authorize", params={
                "response_type": "code", "client_id": registered["client_id"], "redirect_uri": REDIRECT,
                "code_challenge": challenge, "code_challenge_method": "S256", "state": "s",
            })).headers["location"][len(PUBLIC):]
            await http.post("/console/login", data={"password": PASSWORD})
            page = await http.get(consent)
            request_id = parse_qs(urlsplit(consent).query)["request"][0]
            denied = await http.post("/oauth/consent", data={"csrf": csrf_of(page.text), "request": request_id, "action": "deny"})
            self.assertEqual(parse_qs(urlsplit(denied.headers["location"]).query)["error"], ["access_denied"])
            again = await http.post("/oauth/consent", data={"csrf": csrf_of(page.text), "request": request_id, "action": "deny"})
            self.assertEqual(again.status_code, 404)
            scoped = await http.post("/register", json={"redirect_uris": [REDIRECT], "scope": "admin"})
            self.assertEqual(scoped.status_code, 400)
        async with self.client(app) as http:
            with patch("babojubus.web.asyncio.sleep"):
                for _ in range(10):
                    await http.post("/console/login", data={"password": "wrong"})
                limited = await http.post("/console/login", data={"password": PASSWORD})
            self.assertEqual(limited.status_code, 429)

    def test_configuration_rules(self):
        with self.assertRaisesRegex(ValueError, "either an external"):
            Config.model_validate({
                "workers": {"dot": {}}, "auth_server": {"public_url": PUBLIC},
                "oauth": {"issuer": "https://a.example", "jwks_url": "https://a.example/j", "resource_url": "https://b.example/mcp"},
            })
        for url in ("http://bridge.example.com", "https://bridge.example.com/sub", "https://u:p@bridge.example.com"):
            with self.assertRaises(ValueError):
                Config.model_validate({"workers": {"dot": {}}, "auth_server": {"public_url": url}})
        self.assertEqual(Config.model_validate({"workers": {"dot": {}}, "auth_server": {"public_url": "http://127.0.0.1:8731"}})
                         .auth_server.resource_url, "http://127.0.0.1:8731/mcp")
        with patch.dict(os.environ, {"BABOJUBUS_OWNER_PASSWORD": "short"}), self.assertRaisesRegex(ValueError, "at least 12"):
            worker_server(self.queue, self.config, 8731, events=self.events, oauth=True)


if __name__ == "__main__":
    unittest.main()
