import json
import os
import re
import sys
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path, PurePath, PurePosixPath, PureWindowsPath
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

from ._storage import is_database_url, validate_database_url
from .errors import BridgeError, BridgeRejection, PublicBridgeError


IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}")
CONFIG_OVERRIDE_HINT = "Pass --config PATH or set BABOJUBUS_CONFIG."


def _resolve_database_path(value: str, directory: PurePath) -> str:
    """Resolve a database path lexically using the config directory's path flavor."""
    if not value.strip() or "\x00" in value:
        raise ValueError("The database must be a non-blank path without NUL characters.")
    if is_database_url(value):
        return validate_database_url(value)
    path = type(directory)(value)
    if path.is_absolute():
        return value
    if path.drive or path.root:
        raise ValueError("The database must be an absolute path or a relative path without a drive or root.")
    return str(directory / path)


def resolve_config_path(
    explicit: str | os.PathLike[str] | None = None,
    *,
    env: Mapping[str, str] | None = None,
    platform: str | None = None,
    cwd: PurePath | None = None,
    home: PurePath | None = None,
) -> PurePath:
    """Select a config path lexically, using a pure path for a non-native path flavor."""
    env = os.environ if env is None else env
    platform = sys.platform if platform is None else platform
    windows = platform == "win32"
    if windows == (sys.platform == "win32"):
        path_type = Path
    else:
        path_type = PureWindowsPath if windows else PurePosixPath

    def home_directory() -> PurePath:
        try:
            directory = path_type(Path.home() if home is None else home)
        except RuntimeError:
            raise ValueError(f"Cannot determine the home directory. {CONFIG_OVERRIDE_HINT}") from None
        if not directory.is_absolute() or "\x00" in str(directory):
            raise ValueError(f"The home directory must be a valid absolute path. {CONFIG_OVERRIDE_HINT}")
        return directory

    raw = os.fspath(explicit) if explicit is not None else env.get("BABOJUBUS_CONFIG")
    if raw is not None:
        source = "--config" if explicit is not None else "BABOJUBUS_CONFIG"
        if not raw.strip() or "\x00" in raw:
            raise ValueError(f"{source} must be a non-blank path without NUL characters. {CONFIG_OVERRIDE_HINT}")
        if raw.startswith("~"):
            separators = ("/", "\\") if windows else ("/",)
            if raw != "~" and raw[1] not in separators:
                raise ValueError(f"{source} only supports ~ for the current user. {CONFIG_OVERRIDE_HINT}")
            directory = home_directory()
            tail = raw[1:].lstrip("".join(separators))
            if not tail:
                return directory
            prefix = str(directory)
            separator = "" if prefix.endswith(separators) else "/"
            return path_type(f"{prefix}{separator}{tail}")

        path = path_type(raw)
        if path.is_absolute():
            return path
        if explicit is None or (windows and (path.drive or path.root)):
            raise ValueError(f"{source} must be an absolute path. {CONFIG_OVERRIDE_HINT}")
        directory = path_type(Path.cwd() if cwd is None else cwd)
        if not directory.is_absolute():
            raise ValueError(f"Cannot anchor --config without an absolute working directory. {CONFIG_OVERRIDE_HINT}")
        return directory / path

    if windows:
        appdata = env.get("APPDATA")
        if appdata:
            base = path_type(appdata)
            if not base.is_absolute() or "\x00" in appdata:
                raise ValueError(f"APPDATA must be an absolute path without NUL characters. {CONFIG_OVERRIDE_HINT}")
        else:
            base = home_directory() / "AppData" / "Roaming"
    elif platform == "darwin":
        base = home_directory() / "Library" / "Application Support"
    else:
        xdg = env.get("XDG_CONFIG_HOME", "")
        if "\x00" in xdg:
            raise ValueError(f"XDG_CONFIG_HOME must not contain NUL characters. {CONFIG_OVERRIDE_HINT}")
        base = path_type(xdg)
        if not base.is_absolute():
            base = home_directory() / ".config"
    return base / "babojubus" / "config.json"


def identifier(value: str) -> str:
    if not IDENTIFIER.fullmatch(value):
        raise BridgeRejection("Use 1–80 letters, digits, dots, underscores or hyphens for IDs.")
    return value


def address(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", value):
        raise ValueError("Expected one plain email address.")
    return value


class Worker(BaseModel):
    model_config = ConfigDict(extra="forbid")
    token_env: str | None = Field(default=None, pattern=r"^[A-Z_][A-Z0-9_]*$")
    oauth_subject: str | None = Field(default=None, min_length=1)
    dot_email: str | None = None
    owner_email: str | None = None

    @model_validator(mode="after")
    def validate_mail(self):
        if bool(self.dot_email) != bool(self.owner_email):
            raise ValueError("Configure both dot_email and its ChatGPT owner_email.")
        if self.dot_email and self.owner_email:
            domain = address(self.dot_email).lower().split("@")[1]
            if domain != "dotmail.com" and not domain.endswith(".dotmail.com"):
                raise ValueError("Expected a Dot Mail inbox.")
            address(self.owner_email)
        return self


class Smtp(BaseModel):
    model_config = ConfigDict(extra="forbid")
    host: str
    port: int = Field(default=465, ge=1, le=65535)
    implicit_tls: bool = True
    # Each owner uses their own sender account. Values are environment variable names.
    password_env_by_sender: dict[str, str]

    @field_validator("password_env_by_sender")
    @classmethod
    def normalize_senders(cls, senders):
        normalized = {address(sender).lower(): variable for sender, variable in senders.items()}
        if len(normalized) != len(senders):
            raise ValueError("Duplicate SMTP sender.")
        if any(not re.fullmatch(r"[A-Z_][A-Z0-9_]*", name) for name in normalized.values()):
            raise ValueError("SMTP credentials must be environment variable names.")
        return normalized


class OAuth(BaseModel):
    model_config = ConfigDict(extra="forbid")
    issuer: str
    jwks_url: str
    resource_url: str
    scope: str = Field(default="bridge:worker", pattern=r"^[a-zA-Z0-9:_.-]+$")

    @field_validator("issuer", "jwks_url", "resource_url")
    @classmethod
    def validate_https(cls, value):
        url = urlsplit(value)
        if url.scheme != "https" or not url.hostname or url.username or url.password or url.fragment or url.query:
            raise ValueError("OAuth URLs must use HTTPS without credentials, query or fragment.")
        return value

    @field_validator("resource_url")
    @classmethod
    def validate_resource(cls, value):
        if urlsplit(value).path != "/mcp":
            raise ValueError("The public MCP resource URL path must be /mcp.")
        return value


def _is_loopback_http(url) -> bool:
    return url.scheme == "http" and url.hostname in ("127.0.0.1", "localhost", "::1")


class AuthServer(BaseModel):
    """Built-in OAuth 2.1 authorization server and owner web console."""

    model_config = ConfigDict(extra="forbid")
    public_url: str = Field(description="Public HTTPS origin, for example https://bridge.example.com.")
    owner_password_env: str = Field(default="BABOJUBUS_OWNER_PASSWORD", pattern=r"^[A-Z_][A-Z0-9_]*$")
    scope: str = Field(default="bridge:worker", pattern=r"^[a-zA-Z0-9:_.-]+$")
    access_token_seconds: int = Field(default=3600, ge=300, le=86400)
    refresh_token_seconds: int = Field(default=30 * 86400, ge=3600, le=180 * 86400)
    session_seconds: int = Field(default=12 * 3600, ge=300, le=30 * 86400)
    grant_seconds: int = Field(default=90 * 86400, ge=86400, le=365 * 86400)
    max_clients: int = Field(default=50, ge=1, le=1000)
    # Exact hostnames allowed in registered https redirect URIs (empty: any https host).
    redirect_hosts: list[str] = Field(default_factory=list)
    # Request header with the client address set by a trusted proxy (for sign-in rate limits).
    client_ip_header: str | None = Field(default=None, pattern=r"^[A-Za-z0-9-]{1,64}$")

    @field_validator("public_url")
    @classmethod
    def validate_public_url(cls, value):
        url = urlsplit(value)
        if url.scheme != "https" and not _is_loopback_http(url):
            raise ValueError("The public URL must use HTTPS (plain HTTP only for loopback testing).")
        if not url.hostname or url.username or url.password or url.query or url.fragment or url.path not in ("", "/"):
            raise ValueError("The public URL must be an origin without credentials, path, query or fragment.")
        host = url.hostname.lower()
        if ":" in host:
            host = f"[{host}]"
        default = {"https": 443, "http": 80}[url.scheme]
        return f"{url.scheme}://{host}" + (f":{url.port}" if url.port and url.port != default else "")

    @field_validator("redirect_hosts")
    @classmethod
    def normalize_redirect_hosts(cls, hosts):
        return [host.strip().lower().rstrip(".") for host in hosts if host.strip()]

    def redirect_problem(self, uris: list[str]) -> str | None:
        """Return why a client's redirect URIs are unacceptable, or None."""
        if not uris:
            return "Register at least one redirect URI."
        for uri in uris:
            url = urlsplit(uri)
            if url.fragment or url.username or url.password:
                return "Redirect URIs must not contain a fragment or credentials."
            if url.scheme == "http" and url.hostname in ("127.0.0.1", "localhost", "::1"):
                continue
            if url.scheme != "https" or not url.hostname:
                return "Redirect URIs must use https (or http on loopback)."
            if self.redirect_hosts and url.hostname.lower().rstrip(".") not in self.redirect_hosts:
                return "This redirect host is not allowed by the bridge operator."
        return None

    @property
    def resource_url(self) -> str:
        return f"{self.public_url}/mcp"

    def owner_password(self, env: Mapping[str, str] | None = None) -> bytes:
        value = (os.environ if env is None else env).get(self.owner_password_env, "")
        if len(value) < 12:
            raise ValueError(f"Set {self.owner_password_env} to an owner password of at least 12 characters.")
        return value.encode("utf-8")


class Node(BaseModel):
    """An enrolled submitting environment (Hub side)."""

    model_config = ConfigDict(extra="forbid")
    token_env: str = Field(pattern=r"^[A-Z_][A-Z0-9_]*$")


class Hub(BaseModel):
    """Remote Hub connection (node side): dispatch through the Hub instead of a local queue."""

    model_config = ConfigDict(extra="forbid")
    url: str
    token_env: str = Field(default="BABOJUBUS_NODE_TOKEN", pattern=r"^[A-Z_][A-Z0-9_]*$")
    timeout_seconds: float = Field(default=30, ge=1, le=120)

    @field_validator("url")
    @classmethod
    def validate_url(cls, value):
        url = urlsplit(value)
        if url.scheme != "https" and not _is_loopback_http(url):
            raise ValueError("The Hub URL must use HTTPS (plain HTTP only for loopback testing).")
        if not url.hostname or url.username or url.password or url.query or url.fragment or url.path not in ("", "/"):
            raise ValueError("The Hub URL must be an origin without credentials, path, query or fragment.")
        return f"{url.scheme}://{url.netloc}"

    def token(self, env: Mapping[str, str] | None = None) -> str:
        value = (os.environ if env is None else env).get(self.token_env, "")
        if len(value) < 32 or not re.fullmatch(r"[A-Za-z0-9_~+./=-]+", value):
            raise ValueError(f"Set {self.token_env} to the node token issued by the Hub operator (at least 32 characters).")
        return value


class Config(BaseModel):
    model_config = ConfigDict(extra="forbid")
    database: str = "state.sqlite3"
    workers: dict[str, Worker] = Field(default_factory=dict)
    smtp: Smtp | None = None
    oauth: OAuth | None = None
    auth_server: AuthServer | None = None
    nodes: dict[str, Node] = Field(default_factory=dict)
    hub: Hub | None = None
    lease_seconds: int = Field(default=1800, ge=60, le=86400)

    @model_validator(mode="after")
    def validate_auth_mode(self):
        if self.oauth and self.auth_server:
            raise ValueError("Configure either an external oauth issuer or the built-in auth_server, not both.")
        if self.hub:
            if self.workers or self.smtp or self.oauth or self.auth_server or self.nodes:
                raise ValueError("A node config with hub holds only hub settings; workers, notifications and nodes live on the Hub.")
        elif not self.workers:
            raise ValueError("Register at least one worker.")
        for node_id in self.nodes:
            identifier(node_id)
        variables = [node.token_env for node in self.nodes.values()]
        variables += [worker.token_env for worker in self.workers.values() if worker.token_env]
        if len(variables) != len(set(variables)):
            raise ValueError("Each node and worker needs its own token_env.")
        return self

    @field_validator("workers")
    @classmethod
    def validate_workers(cls, workers):
        for worker_id in workers:
            identifier(worker_id)
        for name in ("token_env", "oauth_subject", "dot_email"):
            values = [getattr(worker, name) for worker in workers.values() if getattr(worker, name)]
            if name == "dot_email":
                values = [value.lower() for value in values]
            if len(values) != len(set(values)):
                raise ValueError(f"Each worker needs its own {name}.")
        return workers

    @classmethod
    def load(cls, path: Path) -> "Config":
        try:
            config = cls.model_validate_json(path.read_text(encoding="utf-8"))
        except OSError as error:
            reason = error.strerror or type(error).__name__
        except UnicodeDecodeError:
            reason = "The config file must be UTF-8."
        except ValidationError as error:
            details = error.errors(include_input=False, include_context=False, include_url=False)
            if details[0]["type"] == "json_invalid":
                reason = "Invalid JSON."
            else:
                issues = ", ".join(
                    f"{cls._validation_location(issue['loc'])} ({issue['type']})" for issue in details
                )
                reason = f"Invalid config fields: {issues}."
        else:
            try:
                config.database = _resolve_database_path(config.database, path.parent)
            except ValueError as error:
                reason = str(error)
            else:
                return config

        raise BridgeError("CONFIG_INVALID", f"Could not load config at {path}: {reason} {CONFIG_OVERRIDE_HINT}")

    @classmethod
    def _validation_location(cls, location: tuple[str | int, ...]) -> str:
        # Dictionary keys and unknown fields in a Pydantic location come from the input.
        if not location or location[0] not in cls.model_fields:
            return "config"
        field, *nested = location
        if field == "workers" and nested:
            field = "workers.<worker>"
            nested = nested[1:]
        if field == "nodes" and nested:
            field = "nodes.<node>"
            nested = nested[1:]
        model = {
            "workers.<worker>": Worker, "smtp": Smtp, "oauth": OAuth, "auth_server": AuthServer,
            "nodes.<node>": Node, "hub": Hub,
        }.get(field)
        if model is not None and nested and nested[0] in model.model_fields:
            return f"{field}.{nested[0]}"
        return str(field)

    def worker(self, worker_id: str) -> Worker:
        if worker_id not in self.workers:
            raise PublicBridgeError("UNKNOWN_WORKER", "Unknown worker.")
        return self.workers[worker_id]


@dataclass(frozen=True)
class OAuthWorker:
    worker_id: str
    subject: str | None = field(repr=False)


def oauth_workers(config: Config) -> tuple[OAuthWorker, ...]:
    return tuple(
        OAuthWorker(worker_id, worker.oauth_subject if config.oauth else None)
        for worker_id, worker in config.workers.items()
    )


@dataclass(frozen=True)
class SmtpFacts:
    config: Smtp | None
    sender: str | None
    recipient: str | None
    password_env: str | None

    def credential(self, env: Mapping[str, str]) -> str | None:
        return (env.get(self.password_env) or None) if self.password_env else None


def smtp_facts(config: Config, worker: Worker) -> SmtpFacts:
    smtp = config.smtp
    sender = worker.owner_email or None
    password_env = smtp.password_env_by_sender.get(sender.lower()) if smtp and sender else None
    return SmtpFacts(smtp, sender, worker.dot_email or None, password_env)


@dataclass(frozen=True)
class WorkerToken:
    worker_id: str
    value: bytes


def worker_tokens(config: Config, selected: list[str] | None = None) -> list[WorkerToken]:
    tokens = []
    for worker_id in selected or config.workers:
        variable = config.worker(worker_id).token_env
        if variable is None:
            raise ValueError(f"Configure a token_env for worker {worker_id} in bearer mode.")
        value = os.environ.get(variable, "")
        if len(value) < 32 or not re.fullmatch(r"[A-Za-z0-9_~+./=-]+", value):
            raise ValueError(f"Set {variable} to a random bearer token of at least 32 characters.")
        tokens.append(WorkerToken(worker_id, value.encode("ascii")))
    if len({token.value for token in tokens}) != len(tokens):
        raise ValueError("Worker bearer tokens must be unique.")
    return tokens


@dataclass(frozen=True)
class NodeToken:
    node_id: str
    value: bytes


def node_tokens(config: Config, env: Mapping[str, str] | None = None) -> list[NodeToken]:
    env = os.environ if env is None else env
    tokens = []
    for node_id, node in config.nodes.items():
        value = env.get(node.token_env, "")
        if len(value) < 32 or not re.fullmatch(r"[A-Za-z0-9_~+./=-]+", value):
            raise ValueError(f"Set {node.token_env} to a random node token of at least 32 characters.")
        tokens.append(NodeToken(node_id, value.encode("ascii")))
    if len({token.value for token in tokens}) != len(tokens):
        raise ValueError("Node tokens must be unique.")
    return tokens
