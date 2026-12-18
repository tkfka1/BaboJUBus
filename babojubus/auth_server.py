"""Built-in OAuth 2.1 authorization server backed by the bridge SQLite database.

The MCP SDK serves the protocol endpoints (metadata, dynamic client registration,
authorize, token with PKCE, revocation). This module stores clients, pending
authorization requests, single-use codes, grants and hashed tokens. The owner
approves each authorization request in the web console and picks the worker the
grant acts as; issued tokens carry that worker ID as their subject.
"""
import asyncio
import hashlib
import json
import secrets
import time
from collections.abc import Callable
from typing import TypedDict

from mcp.server.auth.provider import (
    AccessToken,
    AuthorizationCode,
    AuthorizationParams,
    AuthorizeError,
    RefreshToken,
    RegistrationError,
    TokenError,
    construct_redirect_uri,
)
from mcp.shared.auth import OAuthClientInformationFull, OAuthToken

from ._storage import _Store
from .config import AuthServer, Config

AUTH_SCHEMA = """
CREATE TABLE IF NOT EXISTS oauth_clients (
    client_id TEXT PRIMARY KEY, info TEXT NOT NULL, created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS oauth_requests (
    id TEXT PRIMARY KEY, client_id TEXT NOT NULL REFERENCES oauth_clients(client_id) ON DELETE CASCADE,
    params TEXT NOT NULL, created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS oauth_codes (
    code_hash TEXT PRIMARY KEY, client_id TEXT NOT NULL REFERENCES oauth_clients(client_id) ON DELETE CASCADE,
    worker TEXT NOT NULL, params TEXT NOT NULL, expires_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS oauth_grants (
    id TEXT PRIMARY KEY, client_id TEXT NOT NULL REFERENCES oauth_clients(client_id) ON DELETE CASCADE,
    worker TEXT NOT NULL, scopes TEXT NOT NULL, created_at INTEGER NOT NULL, last_used_at INTEGER
);
CREATE TABLE IF NOT EXISTS oauth_tokens (
    token_hash TEXT PRIMARY KEY, kind TEXT NOT NULL CHECK (kind IN ('access', 'refresh')),
    grant_id TEXT NOT NULL REFERENCES oauth_grants(id) ON DELETE CASCADE, expires_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS oauth_tokens_grant ON oauth_tokens(grant_id);
CREATE TABLE IF NOT EXISTS owner_sessions (
    id_hash TEXT PRIMARY KEY, csrf TEXT NOT NULL, expires_at INTEGER NOT NULL
);
"""

REQUEST_SECONDS = 600
CODE_SECONDS = 300
LAST_USED_GRANULARITY = 60
# A client with no grant and no pending request may be evicted after this long.
UNUSED_CLIENT_SECONDS = 3600
MAX_PENDING_REQUESTS = 1000
MAX_PENDING_PER_CLIENT = 10
# A rotated refresh token may be presented again this long (lost response); later reuse revokes the grant.
REFRESH_GRACE_SECONDS = 60


def _hash(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


class PendingRequest(TypedDict):
    id: str
    client_id: str
    client_name: str | None
    redirect_uri: str
    scopes: list[str]
    resource: str | None


class GrantView(TypedDict):
    id: str
    client_id: str
    client_name: str | None
    worker: str
    scopes: list[str]
    created_at: int
    last_used_at: int | None


class BuiltinAuthProvider:
    """OAuthAuthorizationServerProvider implementation for the MCP SDK."""

    def __init__(self, store: _Store, config: Config, *, clock: Callable[[], float] = time.time):
        if config.auth_server is None:
            raise ValueError("Configure auth_server to use the built-in authorization server.")
        self.store = store
        self.settings: AuthServer = config.auth_server
        self.workers = tuple(config.workers)
        self.clock = clock
        store.setup(AUTH_SCHEMA)
        store.add_column("oauth_tokens", "rotated_at", "INTEGER")

    # -- helpers ---------------------------------------------------------------------------
    def _now(self) -> int:
        return int(self.clock())

    async def _run(self, function, *args):
        return await asyncio.to_thread(function, *args)

    def _cleanup(self, db, now: int) -> None:
        db.execute("DELETE FROM oauth_requests WHERE created_at <= ?", (now - REQUEST_SECONDS,))
        db.execute("DELETE FROM oauth_codes WHERE expires_at <= ?", (now,))
        db.execute("DELETE FROM oauth_tokens WHERE expires_at <= ?", (now,))
        db.execute("DELETE FROM owner_sessions WHERE expires_at <= ?", (now,))
        db.execute(
            "DELETE FROM oauth_grants WHERE NOT EXISTS (SELECT 1 FROM oauth_tokens WHERE grant_id = oauth_grants.id)"
            " AND created_at <= ?", (now - CODE_SECONDS,),
        )

    def _evict_unused_client(self, db, now: int) -> bool:
        row = db.execute(
            """SELECT c.client_id FROM oauth_clients c
               WHERE c.created_at <= ?
                 AND NOT EXISTS (SELECT 1 FROM oauth_grants g WHERE g.client_id = c.client_id)
                 AND NOT EXISTS (SELECT 1 FROM oauth_requests r WHERE r.client_id = c.client_id)
                 AND NOT EXISTS (SELECT 1 FROM oauth_codes k WHERE k.client_id = c.client_id)
               ORDER BY c.created_at, c.client_id LIMIT 1""",
            (now - UNUSED_CLIENT_SECONDS,),
        ).fetchone()
        if row is None:
            return False
        db.execute("DELETE FROM oauth_clients WHERE client_id = ?", (row["client_id"],))
        return True

    def _issue(self, db, grant_id: str, scopes: list[str], now: int) -> OAuthToken:
        access, refresh = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
        db.execute(
            "INSERT INTO oauth_tokens (token_hash, kind, grant_id, expires_at) VALUES (?, 'access', ?, ?), (?, 'refresh', ?, ?)",
            (_hash(access), grant_id, now + self.settings.access_token_seconds,
             _hash(refresh), grant_id, now + self.settings.refresh_token_seconds),
        )
        return OAuthToken(
            access_token=access, token_type="Bearer", expires_in=self.settings.access_token_seconds,
            scope=" ".join(scopes), refresh_token=refresh,
        )

    # -- clients ---------------------------------------------------------------------------
    async def get_client(self, client_id: str) -> OAuthClientInformationFull | None:
        def load():
            with self.store.transaction(read_only=True) as db:
                row = db.execute("SELECT info FROM oauth_clients WHERE client_id = ?", (client_id,)).fetchone()
            return OAuthClientInformationFull.model_validate_json(row["info"]) if row else None
        return await self._run(load)

    async def register_client(self, client_info: OAuthClientInformationFull) -> None:
        scopes = set((client_info.scope or "").split()) - {""}
        if scopes - {self.settings.scope}:
            raise RegistrationError("invalid_client_metadata", f"Only the {self.settings.scope} scope is available.")
        problem = self.settings.redirect_problem([str(uri) for uri in client_info.redirect_uris or []])
        if problem:
            raise RegistrationError("invalid_redirect_uri", problem)
        client_info.scope = self.settings.scope

        def save() -> bool:
            # SDK errors are frozen dataclasses and cannot pass through the transaction
            # context manager; report the outcome and raise after the transaction ends.
            with self.store.transaction() as db:
                now = self._now()
                self._cleanup(db, now)
                count = db.execute("SELECT COUNT(*) FROM oauth_clients").fetchone()[0]
                if count >= self.settings.max_clients and not self._evict_unused_client(db, now):
                    return False
                db.execute(
                    "INSERT INTO oauth_clients (client_id, info, created_at) VALUES (?, ?, ?)",
                    (client_info.client_id, client_info.model_dump_json(), now),
                )
                return True
        if not await self._run(save):
            raise RegistrationError("invalid_client_metadata", "Client registration limit reached. Disconnect unused applications.")

    # -- authorization ---------------------------------------------------------------------
    async def authorize(self, client: OAuthClientInformationFull, params: AuthorizationParams) -> str:
        if params.resource is not None and params.resource.rstrip("/") != self.settings.resource_url:
            raise AuthorizeError("invalid_target", "Unknown resource.")
        if not params.code_challenge:
            raise AuthorizeError("invalid_request", "code_challenge is required.")
        if len(params.state or "") > 512:
            raise AuthorizeError("invalid_request", "state is too long.")
        request_id = secrets.token_urlsafe(24)
        scopes = params.scopes or [self.settings.scope]
        stored = params.model_copy(update={"scopes": scopes})

        def save() -> bool:
            with self.store.transaction() as db:
                now = self._now()
                self._cleanup(db, now)
                total = db.execute("SELECT COUNT(*) FROM oauth_requests").fetchone()[0]
                mine = db.execute("SELECT COUNT(*) FROM oauth_requests WHERE client_id = ?", (client.client_id,)).fetchone()[0]
                if total >= MAX_PENDING_REQUESTS or mine >= MAX_PENDING_PER_CLIENT:
                    return False
                db.execute(
                    "INSERT INTO oauth_requests (id, client_id, params, created_at) VALUES (?, ?, ?, ?)",
                    (_hash(request_id), client.client_id, stored.model_dump_json(), now),
                )
                return True
        if not await self._run(save):
            raise AuthorizeError("temporarily_unavailable", "Too many pending authorization requests; try again later.")
        return f"{self.settings.public_url}/oauth/consent?request={request_id}"

    def pending(self, request_id: str) -> PendingRequest | None:
        with self.store.transaction(read_only=True) as db:
            row = db.execute(
                """SELECT r.client_id, r.params, c.info FROM oauth_requests r
                   JOIN oauth_clients c ON c.client_id = r.client_id WHERE r.id = ? AND r.created_at > ?""",
                (_hash(request_id), self._now() - REQUEST_SECONDS),
            ).fetchone()
        if not row:
            return None
        params = AuthorizationParams.model_validate_json(row["params"])
        info = OAuthClientInformationFull.model_validate_json(row["info"])
        return {
            "id": request_id, "client_id": row["client_id"], "client_name": info.client_name,
            "redirect_uri": str(params.redirect_uri), "scopes": params.scopes or [], "resource": params.resource,
        }

    def decide(self, request_id: str, worker: str | None) -> str | None:
        """Approve (worker given) or deny (worker None) a pending request; return the client redirect."""
        if worker is not None and worker not in self.workers:
            raise ValueError("Unknown worker.")
        with self.store.transaction() as db:
            now = self._now()
            row = db.execute(
                "DELETE FROM oauth_requests WHERE id = ? AND created_at > ? RETURNING client_id, params",
                (_hash(request_id), now - REQUEST_SECONDS),
            ).fetchone()
            if not row:
                return None
            params = AuthorizationParams.model_validate_json(row["params"])
            if worker is None:
                return construct_redirect_uri(
                    str(params.redirect_uri), error="access_denied", state=params.state, iss=self.settings.public_url,
                )
            code = secrets.token_urlsafe(32)
            db.execute(
                "INSERT INTO oauth_codes (code_hash, client_id, worker, params, expires_at) VALUES (?, ?, ?, ?, ?)",
                (_hash(code), row["client_id"], worker, row["params"], now + CODE_SECONDS),
            )
        return construct_redirect_uri(str(params.redirect_uri), code=code, state=params.state, iss=self.settings.public_url)

    async def load_authorization_code(self, client: OAuthClientInformationFull, authorization_code: str):
        def load():
            with self.store.transaction(read_only=True) as db:
                return db.execute(
                    "SELECT worker, params, expires_at FROM oauth_codes WHERE code_hash = ? AND client_id = ?",
                    (_hash(authorization_code), client.client_id),
                ).fetchone()
        row = await self._run(load)
        if not row:
            return None
        params = AuthorizationParams.model_validate_json(row["params"])
        return AuthorizationCode(
            code=authorization_code, scopes=params.scopes or [self.settings.scope], expires_at=row["expires_at"],
            client_id=client.client_id, code_challenge=params.code_challenge, redirect_uri=params.redirect_uri,
            redirect_uri_provided_explicitly=params.redirect_uri_provided_explicitly,
            resource=params.resource, subject=row["worker"],
        )

    async def exchange_authorization_code(self, client: OAuthClientInformationFull, authorization_code: AuthorizationCode) -> OAuthToken:
        def exchange() -> OAuthToken | None:
            with self.store.transaction() as db:
                now = self._now()
                row = db.execute(
                    "DELETE FROM oauth_codes WHERE code_hash = ? AND client_id = ? AND expires_at > ? RETURNING worker",
                    (_hash(authorization_code.code), client.client_id, now),
                ).fetchone()
                if not row:
                    return None
                grant_id = secrets.token_urlsafe(16)
                db.execute(
                    "INSERT INTO oauth_grants (id, client_id, worker, scopes, created_at) VALUES (?, ?, ?, ?, ?)",
                    (grant_id, client.client_id, row["worker"], " ".join(authorization_code.scopes), now),
                )
                return self._issue(db, grant_id, authorization_code.scopes, now)
        tokens = await self._run(exchange)
        if tokens is None:
            raise TokenError("invalid_grant", "authorization code does not exist")
        return tokens

    # -- tokens ----------------------------------------------------------------------------
    def _token_row(self, db, token: str, kind: str):
        now = self._now()
        return db.execute(
            """SELECT t.grant_id, t.expires_at, t.rotated_at, g.client_id, g.worker, g.scopes, g.last_used_at
               FROM oauth_tokens t JOIN oauth_grants g ON g.id = t.grant_id
               WHERE t.token_hash = ? AND t.kind = ? AND t.expires_at > ? AND g.created_at > ?""",
            (_hash(token), kind, now, now - self.settings.grant_seconds),
        ).fetchone()

    async def load_refresh_token(self, client: OAuthClientInformationFull, refresh_token: str) -> RefreshToken | None:
        def load():
            with self.store.transaction(read_only=True) as db:
                return self._token_row(db, refresh_token, "refresh")
        row = await self._run(load)
        if not row or row["client_id"] != client.client_id or row["worker"] not in self.workers:
            return None
        return RefreshToken(
            token=refresh_token, client_id=row["client_id"], scopes=row["scopes"].split(),
            expires_at=row["expires_at"], resource=self.settings.resource_url, subject=row["worker"],
        )

    async def exchange_refresh_token(self, client: OAuthClientInformationFull, refresh_token: RefreshToken, scopes: list[str]) -> OAuthToken:
        def rotate() -> OAuthToken | None:
            with self.store.transaction() as db:
                now = self._now()
                row = db.execute(
                    """SELECT t.grant_id, t.rotated_at, g.scopes FROM oauth_tokens t JOIN oauth_grants g ON g.id = t.grant_id
                       WHERE t.token_hash = ? AND t.kind = 'refresh' AND t.expires_at > ? AND g.client_id = ?""",
                    (_hash(refresh_token.token), now, client.client_id),
                ).fetchone()
                if not row:
                    return None
                if row["rotated_at"] is not None and now - row["rotated_at"] > REFRESH_GRACE_SECONDS:
                    # Reuse of an already rotated token: assume it leaked and end the connection.
                    db.execute("DELETE FROM oauth_grants WHERE id = ?", (row["grant_id"],))
                    return None
                if row["rotated_at"] is None:
                    db.execute("UPDATE oauth_tokens SET rotated_at = ? WHERE token_hash = ?", (now, _hash(refresh_token.token)))
                granted = row["scopes"].split()
                return self._issue(db, row["grant_id"], [scope for scope in scopes if scope in granted] or granted, now)
        tokens = await self._run(rotate)
        if tokens is None:
            raise TokenError("invalid_grant", "refresh token does not exist")
        return tokens

    async def load_access_token(self, token: str) -> AccessToken | None:
        if len(token) > 512:
            return None

        def load():
            with self.store.transaction(read_only=True) as db:
                row = self._token_row(db, token, "access")
            if row and (row["last_used_at"] or 0) + LAST_USED_GRANULARITY <= self._now():
                with self.store.transaction() as db:
                    db.execute("UPDATE oauth_grants SET last_used_at = ? WHERE id = ?", (self._now(), row["grant_id"]))
            return row
        row = await self._run(load)
        if not row or row["worker"] not in self.workers:
            return None
        return AccessToken(
            token=token, client_id=row["client_id"], scopes=row["scopes"].split(), expires_at=row["expires_at"],
            resource=self.settings.resource_url, subject=row["worker"],
        )

    async def revoke_token(self, token: AccessToken | RefreshToken) -> None:
        def revoke():
            with self.store.transaction() as db:
                row = db.execute("SELECT grant_id FROM oauth_tokens WHERE token_hash = ?", (_hash(token.token),)).fetchone()
                if row:
                    db.execute("DELETE FROM oauth_grants WHERE id = ?", (row["grant_id"],))
        await self._run(revoke)

    async def exchange_identity_assertion(self, client, params) -> OAuthToken:  # pragma: no cover - disabled
        raise TokenError("unsupported_grant_type", "Identity assertions are not supported.")

    # -- console ---------------------------------------------------------------------------
    def grants(self) -> list[GrantView]:
        with self.store.transaction(read_only=True) as db:
            rows = db.execute(
                """SELECT g.id, g.client_id, g.worker, g.scopes, g.created_at, g.last_used_at, c.info
                   FROM oauth_grants g JOIN oauth_clients c ON c.client_id = g.client_id
                   WHERE EXISTS (SELECT 1 FROM oauth_tokens t WHERE t.grant_id = g.id AND t.expires_at > ?)
                   ORDER BY g.created_at DESC""",
                (self._now(),),
            ).fetchall()
        return [{
            "id": row["id"], "client_id": row["client_id"],
            "client_name": json.loads(row["info"]).get("client_name"), "worker": row["worker"],
            "scopes": row["scopes"].split(), "created_at": row["created_at"], "last_used_at": row["last_used_at"],
        } for row in rows]

    def revoke_grant(self, grant_id: str) -> bool:
        with self.store.transaction() as db:
            return db.execute("DELETE FROM oauth_grants WHERE id = ?", (grant_id,)).rowcount > 0

    # -- owner sessions --------------------------------------------------------------------
    def create_session(self) -> tuple[str, str]:
        session, csrf = secrets.token_urlsafe(32), secrets.token_urlsafe(24)
        with self.store.transaction() as db:
            now = self._now()
            self._cleanup(db, now)
            db.execute(
                "INSERT INTO owner_sessions (id_hash, csrf, expires_at) VALUES (?, ?, ?)",
                (_hash(session), csrf, now + self.settings.session_seconds),
            )
        return session, csrf

    def session_csrf(self, session: str | None) -> str | None:
        if not session or len(session) > 128:
            return None
        with self.store.transaction(read_only=True) as db:
            row = db.execute(
                "SELECT csrf FROM owner_sessions WHERE id_hash = ? AND expires_at > ?", (_hash(session), self._now()),
            ).fetchone()
        return row["csrf"] if row else None

    def end_session(self, session: str | None) -> None:
        if session:
            with self.store.transaction() as db:
                db.execute("DELETE FROM owner_sessions WHERE id_hash = ?", (_hash(session),))
