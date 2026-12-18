import asyncio
import json
import logging
from typing import Any, Literal, TypedDict, cast

from mcp.server.auth.middleware.bearer_auth import RequireAuthMiddleware
from mcp.server.mcpserver import MCPServer
from mcp.server.transport_security import (
    DEFAULT_MAX_REQUEST_BODY_SIZE,
    RequestBodyLimitMiddleware,
    TransportSecurityMiddleware,
)
from mcp.shared.inbound import (
    ERROR_CODE_HTTP_STATUS,
    InboundLadderRejection,
    classify_inbound_request,
    find_duplicated_routing_header,
)
from mcp.types import HEADER_MISMATCH, JSONRPCRequest
from mcp.types.version import MODERN_PROTOCOL_VERSIONS
from starlette.requests import Request
from starlette.responses import JSONResponse

from ._delivery import EventOutcome as EventOutcome
from ._encoding import encoded
from ._identity import authenticated_worker
from ._subscriptions import (
    EVENT as EVENT,
    CallbackError as CallbackError,
    EventSubscriptions as EventSubscriptions,
    Subscription as Subscription,
    event_time as event_time,
)
from ._webhook import (
    Callback as Callback,
    PreparedEvent as PreparedEvent,
    PublicHTTPSConnection as PublicHTTPSConnection,
    SendEvent as SendEvent,
    post_callback as post_callback,
)
from .errors import BridgeRejection


EVENT_DEFINITION = {
    "name": EVENT,
    "description": "A review task is available or has changed in the authenticated worker's queue.",
    "delivery": ["webhook"],
    "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
    "payloadSchema": {
        "type": "object",
        "properties": {"batch_id": {"type": "string"}, "task_id": {"type": "string"}, "kind": {"type": "string"}},
        "required": ["batch_id", "kind"],
        "additionalProperties": False,
    },
}
logger = logging.getLogger(__name__)

EventMethod = Literal["events/list", "events/subscribe", "events/unsubscribe"]


class EventCatalog(TypedDict):
    events: list[dict[str, Any]]


class SubscriptionReceipt(TypedDict):
    id: str
    refreshBefore: str
    cursor: None
    truncated: Literal[False]


class UnsubscribeReceipt(TypedDict):
    pass


EventResult = EventCatalog | SubscriptionReceipt | UnsubscribeReceipt

MAX_ADVERTISED_RESPONSE_BYTES = 1024 * 1024
MAX_ADVERTISED_RESPONSE_CHUNKS = 256


class EventRequests:
    """Handle the draft event methods outside the SDK's fixed JSON-RPC method set."""

    def __init__(
        self, app, events: EventSubscriptions, security, *,
        max_advertised_response_bytes: int = MAX_ADVERTISED_RESPONSE_BYTES,
        max_advertised_response_chunks: int = MAX_ADVERTISED_RESPONSE_CHUNKS,
    ):
        self.app = app
        self.events = events
        self.security = TransportSecurityMiddleware(security)
        self.max_advertised_response_bytes = max_advertised_response_bytes
        self.max_advertised_response_chunks = max_advertised_response_chunks

    @staticmethod
    def _content_type(start: dict[str, Any]) -> str:
        for key, value in start.get("headers", ()):
            if key.lower() == b"content-type":
                return value.decode("latin-1").split(";", 1)[0].strip().lower()
        return ""

    @staticmethod
    def _is_encoded(start: dict[str, Any]) -> bool:
        for key, value in start.get("headers", ()):
            if key.lower() == b"content-encoding" and value.strip().lower() not in (b"", b"identity"):
                return True
        return False

    async def __call__(self, scope, receive, send):
        if scope["method"] != "POST":
            return await self.app(scope, receive, send)
        request = Request(scope, receive)
        body = await request.body()
        try:
            raw = json.loads(body)
        except (ValueError, UnicodeError):
            raw = {}
        method = raw.get("method") if isinstance(raw, dict) else None
        if method in ("events/list", "events/subscribe", "events/unsubscribe"):
            response = await self.respond(request, raw)
            return await response(scope, receive, send)

        replayed = False

        async def replay():
            nonlocal replayed
            if replayed:
                return await receive()
            replayed = True
            return {"type": "http.request", "body": body, "more_body": False}

        if method not in ("initialize", "server/discover"):
            return await self.app(scope, replay, send)

        start: dict[str, Any] | None = None
        chunks: list[dict[str, Any]] = []
        buffered = 0
        buffering = False
        passthrough = False

        async def flush_original():
            nonlocal start, buffered, buffering, passthrough
            original_start = start
            pending = list(chunks)
            start = None
            chunks.clear()
            buffered = 0
            buffering = False
            passthrough = True
            if original_start is not None:
                await send(original_start)
            for chunk in pending:
                await send(chunk)

        async def advertise(message):
            nonlocal start, buffered, buffering, passthrough
            if message["type"] == "http.response.start":
                if passthrough:
                    await send(message)
                    return
                start = message
                if (
                    message.get("status") != 200
                    or self._content_type(message) != "application/json"
                    or self._is_encoded(message)
                ):
                    buffering = False
                    passthrough = True
                    original_start, start = start, None
                    assert original_start is not None
                    await send(original_start)
                else:
                    buffering = True
                return
            if message["type"] != "http.response.body" or not buffering:
                await send(message)
                return
            chunk_body = message.get("body", b"")
            if (
                len(chunks) >= self.max_advertised_response_chunks
                or buffered + len(chunk_body) > self.max_advertised_response_bytes
            ):
                await flush_original()
                await send(message)
                return
            chunks.append(message)
            buffered += len(chunk_body)
            if message.get("more_body", False):
                return
            original_start = start
            pending = list(chunks)
            start = None
            chunks.clear()
            buffered = 0
            buffering = False
            assert original_start is not None
            data = b"".join(part.get("body", b"") for part in pending)
            replacement = None
            try:
                document = json.loads(data)
            except (ValueError, UnicodeError):
                document = None
            if isinstance(document, dict):
                result = document.get("result")
                capabilities = result.get("capabilities") if isinstance(result, dict) else None
                if isinstance(capabilities, dict):
                    capabilities["events"] = {}
                    data = encoded(document).encode()
                    headers = [
                        (key, value) for key, value in original_start.get("headers", [])
                        if key.lower() not in (b"content-length", b"transfer-encoding")
                    ] + [(b"content-length", str(len(data)).encode())]
                    replacement = {**original_start, "headers": headers}
            if replacement is None:
                await send(original_start)
                for chunk in pending:
                    await send(chunk)
            else:
                await send(replacement)
                await send({"type": "http.response.body", "body": data, "more_body": False})

        try:
            await self.app(scope, replay, advertise)
        finally:
            if start is not None:
                pending_start = start
                pending_chunks = list(chunks)
                start = None
                chunks.clear()
                await send(pending_start)
                for chunk in pending_chunks:
                    await send(chunk)

    async def _dispatch(self, worker: str, method: EventMethod, params: dict[str, Any] | None) -> EventResult:
        if method == "events/list":
            return {"events": [EVENT_DEFINITION]}
        params = params or {}
        if params.get("name") != EVENT or params.get("arguments", {}) != {}:
            raise BridgeRejection("Expected the worker's bridge.work_available event without filters.")
        delivery = params.get("delivery")
        if not isinstance(delivery, dict) or delivery.get("mode") != "webhook":
            raise BridgeRejection("Expected webhook delivery.")
        url = delivery.get("url")
        if method == "events/unsubscribe":
            await asyncio.to_thread(self.events.unsubscribe, worker, url=url)
            return {}
        subscription = await self.events.subscribe(
            worker, url=url, secret=delivery.get("secret"), ttl_ms=params.get("ttlMs"),
        )
        return {
            "id": subscription.id, "refreshBefore": event_time(subscription.expires_at),
            "cursor": None, "truncated": False,
        }

    @staticmethod
    def _modern_error(
        raw: dict[str, Any], code: int, message: str, data: Any = None,
    ) -> JSONResponse:
        request_id = raw.get("id") if isinstance(raw.get("id"), (str, int)) else None
        error = {"code": code, "message": message}
        if data is not None:
            error["data"] = data
        return JSONResponse(
            {"jsonrpc": "2.0", "id": request_id, "error": error},
            status_code=ERROR_CODE_HTTP_STATUS.get(code, 400),
        )

    def _modern_rejection(self, request, raw: dict[str, Any]) -> JSONResponse | None:
        raw_headers = [
            (key.decode("latin-1"), value.decode("latin-1"))
            for key, value in request.scope.get("headers", ())
        ]
        if duplicated := find_duplicated_routing_header(raw_headers):
            return self._modern_error(
                raw, HEADER_MISMATCH, f"{duplicated} header appears more than once",
            )
        headers: dict[str, str] = {}
        protocol_versions: list[str] = []
        has_method = False
        for key, value in raw_headers:
            lower = key.lower()
            headers[lower] = value
            if lower == "mcp-protocol-version":
                protocol_versions.append(value)
            elif lower == "mcp-method":
                has_method = True
        if not has_method and not any(version in MODERN_PROTOCOL_VERSIONS for version in protocol_versions):
            return None
        rejection = classify_inbound_request(raw, headers=headers)
        if isinstance(rejection, InboundLadderRejection):
            return self._modern_error(raw, rejection.code, rejection.message, rejection.data)
        return None

    async def respond(self, request, raw):
        error = await self.security.validate_request(request, is_post=True)
        if error is not None:
            return error
        if "application/json" not in request.headers.get("accept", ""):
            return JSONResponse({"error": "Client must accept application/json."}, status_code=406)
        modern = self._modern_rejection(request, raw)
        if modern is not None:
            return modern
        response = {"jsonrpc": "2.0", "id": None}
        try:
            call = JSONRPCRequest.model_validate(raw)
            response["id"] = call.id
            response["result"] = await self._dispatch(
                authenticated_worker(), cast(EventMethod, call.method), call.params,
            )
        except BridgeRejection as error:
            response["error"] = {"code": -32602, "message": str(error)}
        except ValueError:
            response["error"] = {"code": -32602, "message": "Invalid request."}
        except CallbackError as error:
            logger.warning("MCP event webhook verification failed: %s", error)
            response["error"] = {
                "code": -32015, "message": "Webhook verification failed.", "data": {"reason": error.reason},
            }
        return JSONResponse(response)


class EventsMCPServer(MCPServer):
    _TRANSPORT_OPTIONS = frozenset({
        "host", "port", "streamable_http_path", "json_response", "stateless_http", "event_store",
        "retry_interval", "max_request_body_size", "session_idle_timeout", "max_sessions",
        "transport_security",
    })

    def __init__(self, *args: Any, events: EventSubscriptions, **kwargs: Any) -> None:
        self._transport_options = {
            key: kwargs.pop(key) for key in tuple(kwargs) if key in self._TRANSPORT_OPTIONS
        }
        super().__init__(*args, **kwargs)
        self._events = events
        self.http_middleware: list[Any] = []

    def streamable_http_app(self, **kwargs: Any):
        options = {**self._transport_options, **kwargs}
        app_options = {key: value for key, value in options.items() if key != "port"}
        app = super().streamable_http_app(**app_options)
        path = app_options.get("streamable_http_path", "/mcp")
        routes = [route for route in app.routes if getattr(route, "path", None) == path]
        if len(routes) != 1 or not isinstance(routes[0].app, RequireAuthMiddleware):
            raise RuntimeError("MCP event subscriptions require an authenticated worker endpoint.")
        route = routes[0]
        route.app.app = RequestBodyLimitMiddleware(
            EventRequests(route.app.app, self._events, app_options.get("transport_security")),
            app_options.get("max_request_body_size", DEFAULT_MAX_REQUEST_BODY_SIZE),
        )
        for middleware in self.http_middleware:
            app.add_middleware(middleware)
        return app

    def run(self, transport: Literal["stdio", "sse", "streamable-http"] = "stdio", **kwargs: Any) -> None:
        if transport == "streamable-http":
            super().run(transport, **{**self._transport_options, **kwargs})
        else:
            super().run(transport, **kwargs)
