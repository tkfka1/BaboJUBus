import os
import re
import sqlite3
import threading
import weakref
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, urlsplit

try:  # Optional: pip install "babojubus[postgres]"
    import psycopg
    import psycopg.conninfo
except ImportError:  # pragma: no cover - exercised only without the extra
    psycopg = None


SCHEMA = """
CREATE TABLE IF NOT EXISTS batches (
    id TEXT PRIMARY KEY, submission_hash TEXT NOT NULL, created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS tasks (
    id TEXT PRIMARY KEY, batch TEXT NOT NULL REFERENCES batches(id), worker TEXT NOT NULL,
    payload TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'queued', revision INTEGER NOT NULL DEFAULT 1,
    claim_token TEXT, claimed_at INTEGER, lease_until INTEGER, progress TEXT, result TEXT
);
CREATE INDEX IF NOT EXISTS worker_queue ON tasks(worker, state, batch);
CREATE TABLE IF NOT EXISTS changes (
    request_id TEXT PRIMARY KEY, task TEXT NOT NULL REFERENCES tasks(id), operation TEXT NOT NULL,
    value TEXT NOT NULL, revision INTEGER NOT NULL, created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS notifications (
    id TEXT PRIMARY KEY, event TEXT NOT NULL, batch TEXT NOT NULL REFERENCES batches(id),
    worker TEXT NOT NULL, kind TEXT NOT NULL, channel TEXT NOT NULL, task TEXT REFERENCES tasks(id),
    state TEXT NOT NULL DEFAULT 'pending', detail TEXT, updated_at INTEGER NOT NULL,
    UNIQUE(event, worker)
);
CREATE TABLE IF NOT EXISTS deliveries (
    notification TEXT NOT NULL REFERENCES notifications(id), sequence INTEGER NOT NULL,
    transport TEXT NOT NULL, state TEXT NOT NULL, detail TEXT, updated_at INTEGER NOT NULL,
    PRIMARY KEY(notification, sequence)
);
CREATE TABLE IF NOT EXISTS event_subscriptions (
    id TEXT PRIMARY KEY, worker TEXT NOT NULL, url TEXT NOT NULL, secret BLOB NOT NULL,
    verified_at INTEGER NOT NULL, expires_at INTEGER NOT NULL,
    previous_secret BLOB, rotate_until INTEGER
);
CREATE INDEX IF NOT EXISTS event_subscriptions_worker ON event_subscriptions(worker, expires_at);
CREATE TABLE IF NOT EXISTS event_verifications (
    ticket TEXT PRIMARY KEY, worker TEXT NOT NULL,
    subscription_id TEXT NOT NULL, created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS event_verifications_owner ON event_verifications(worker, subscription_id);
CREATE INDEX IF NOT EXISTS event_verifications_age ON event_verifications(created_at);
CREATE TABLE IF NOT EXISTS node_batches (
    batch TEXT PRIMARY KEY, node TEXT NOT NULL, created_at INTEGER NOT NULL
);
"""

# SQLite orders tasks and notifications by their implicit rowid. PostgreSQL has no rowid,
# so those tables get an explicit identity column with the same name as their last column.
_ROWID_TABLES = ("tasks", "notifications")
# One application-wide advisory lock serializes PostgreSQL write transactions the way
# BEGIN IMMEDIATE serializes SQLite writers (claims, lease expiry, notification reservations).
_WRITE_LOCK = 0x6261626F6A7562  # "babojub"
_POOL_SIZE = 4
# Upper bound on simultaneous PostgreSQL connections from one process (the role allows 8).
_MAX_CONNECTIONS = 6
_ACQUIRE_SECONDS = 30
_LOCK_TIMEOUT = "15s"
_STATEMENT_TIMEOUT = "30s"
_FORBIDDEN_URL_PARAMETERS = ("password", "passfile", "sslpassword")

if psycopg is not None:
    DatabaseError: tuple[type[BaseException], ...] = (sqlite3.Error, psycopg.Error)
else:  # pragma: no cover
    DatabaseError = (sqlite3.Error,)


def is_database_url(value: str) -> bool:
    return value.startswith(("postgresql://", "postgres://"))


def validate_database_url(value: str) -> str:
    url = urlsplit(value)
    if not url.hostname or not url.path.strip("/") or url.fragment:
        raise ValueError("A PostgreSQL database URL needs a host and database name: postgresql://user@host:5432/name.")
    parameters = parse_qsl(url.query, keep_blank_values=True)
    names = [name.lower() for name, _ in parameters]
    if url.password or any(name in _FORBIDDEN_URL_PARAMETERS for name in names):
        raise ValueError("Keep the PostgreSQL password out of config.json; set PGPASSWORD (or a libpq .pgpass) instead.")
    modes = [mode for name, mode in parameters if name.lower() == "sslmode"]
    if len(modes) != 1 or modes[0] not in ("verify-ca", "verify-full"):
        raise ValueError("Set exactly one sslmode=verify-full (or verify-ca) in the PostgreSQL URL.")
    if "hostaddr" in names:
        raise ValueError("Use host, not hostaddr, so the server certificate can be verified.")
    return value


def _statements(script: str) -> list[str]:
    return [statement.strip() for statement in script.split(";") if statement.strip()]


def _postgres_ddl(statement: str) -> str:
    statement = re.sub(r"\bINTEGER\b", "BIGINT", statement)
    statement = re.sub(r"\bBLOB\b", "BYTEA", statement)
    match = re.match(r"CREATE TABLE IF NOT EXISTS (\w+) \(", statement)
    if match and match.group(1) in _ROWID_TABLES:
        statement = statement[: statement.rindex(")")].rstrip() + ",\n    rowid BIGINT GENERATED BY DEFAULT AS IDENTITY\n)"
    return statement


class _Row(tuple):
    """sqlite3.Row-compatible row: index by position or column name, and dict(row) works."""

    _names: tuple[str, ...] = ()

    def __getitem__(self, key: Any) -> Any:  # type: ignore[override]
        if isinstance(key, str):
            return tuple.__getitem__(self, self._names.index(key))
        return tuple.__getitem__(self, key)

    def keys(self) -> list[str]:
        return list(self._names)


class _Cursor:
    def __init__(self, cursor: Any):
        self._cursor = cursor
        description = cursor.description or ()
        names = tuple(column.name for column in description)
        self._row = type("Row", (_Row,), {"_names": names}) if names else None

    @property
    def rowcount(self) -> int:
        return self._cursor.rowcount

    def _wrap(self, values):
        return None if values is None else self._row(values)  # type: ignore[misc]

    def fetchone(self):
        return self._wrap(self._cursor.fetchone()) if self._row else None

    def fetchall(self):
        return [self._row(values) for values in self._cursor.fetchall()] if self._row else []  # type: ignore[misc]

    def __iter__(self):
        return iter(self.fetchall())


class _PostgresConnection:
    """The subset of sqlite3.Connection the queue modules use, over psycopg."""

    def __init__(self, connection: Any):
        self._connection = connection

    @staticmethod
    def _sql(sql: str) -> str:
        return sql.replace("%", "%%").replace("?", "%s")

    @staticmethod
    def _values(parameters: Sequence[Any]) -> tuple[Any, ...]:
        values = tuple(parameters)
        if any(isinstance(value, str) and "\x00" in value for value in values):
            # PostgreSQL text cannot hold NUL; refuse it the same way for every caller.
            from .errors import BridgeRejection
            raise BridgeRejection("Text must not contain NUL characters.")
        return values

    def execute(self, sql: str, parameters: Sequence[Any] = ()) -> _Cursor:
        cursor = self._connection.cursor()
        cursor.execute(self._sql(sql), self._values(parameters))
        return _Cursor(cursor)

    def executemany(self, sql: str, rows: Sequence[Sequence[Any]]) -> None:
        with self._connection.cursor() as cursor:
            cursor.executemany(self._sql(sql), [self._values(row) for row in rows])


def _close_all(connections: list[Any]) -> None:
    while connections:
        connections.pop().close()


class _Postgres:
    def __init__(self, url: str):
        if psycopg is None:
            raise ValueError('PostgreSQL storage needs the optional dependency: pip install "babojubus[postgres]".')
        self.url = validate_database_url(url)
        self._idle: list[Any] = []
        self._lock = threading.Lock()
        self._slots = threading.BoundedSemaphore(_MAX_CONNECTIONS)
        # Close idle pooled connections when the store is discarded or the process exits.
        weakref.finalize(self, _close_all, self._idle)

    def _open(self):
        # Keep any options from the URL (for example a search_path) and add a server-side guard.
        existing = psycopg.conninfo.conninfo_to_dict(self.url).get("options") or ""
        options = f"{existing} -c idle_in_transaction_session_timeout=60s".strip()
        return psycopg.connect(
            self.url, autocommit=False, connect_timeout=10, cursor_factory=psycopg.ClientCursor, options=options,
        )

    def _pooled(self):
        with self._lock:
            while self._idle:
                connection = self._idle.pop()
                if not connection.closed and connection.info.transaction_status == psycopg.pq.TransactionStatus.IDLE:
                    return connection
                connection.close()
        return None

    def _release(self, connection, healthy: bool) -> None:
        if healthy and not connection.closed and connection.info.transaction_status == psycopg.pq.TransactionStatus.IDLE:
            with self._lock:
                if len(self._idle) < _POOL_SIZE:
                    self._idle.append(connection)
                    return
        connection.close()

    def _begin(self, connection, read_only: bool) -> _PostgresConnection:
        wrapper = _PostgresConnection(connection)
        if read_only:
            # One snapshot for the whole read, taken before callers sample the clock.
            wrapper.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        wrapper.execute(f"SET LOCAL lock_timeout = '{_LOCK_TIMEOUT}'")
        wrapper.execute(f"SET LOCAL statement_timeout = '{_STATEMENT_TIMEOUT}'")
        if read_only:
            wrapper.execute("SELECT 1").fetchone()
        else:
            wrapper.execute("SELECT pg_advisory_xact_lock(?)", (_WRITE_LOCK,))
        return wrapper

    def _start(self, read_only: bool):
        """Begin on a pooled connection, replacing it once if the server dropped it while idle."""
        connection = self._pooled()
        if connection is not None:
            try:
                return connection, self._begin(connection, read_only)
            except psycopg.OperationalError:
                connection.close()
            except BaseException:
                connection.close()
                raise
        connection = self._open()
        try:
            return connection, self._begin(connection, read_only)
        except BaseException:
            connection.close()
            raise

    @contextmanager
    def transaction(self, *, read_only: bool) -> Iterator[_PostgresConnection]:
        if not self._slots.acquire(timeout=_ACQUIRE_SECONDS):
            raise psycopg.OperationalError("Timed out waiting for a database connection.")
        try:
            connection, wrapper = self._start(read_only)
            healthy = False
            try:
                try:
                    yield wrapper
                except BaseException:
                    connection.rollback()
                    healthy = True
                    raise
                connection.commit()
                healthy = True
            finally:
                self._release(connection, healthy)
        finally:
            self._slots.release()

    def setup(self, script: str) -> None:
        with self.transaction(read_only=False) as db:
            for statement in _statements(script):
                db.execute(_postgres_ddl(statement))


class _Store:
    def __init__(self, database: str):
        self._database = database
        self._postgres = _Postgres(database) if is_database_url(database) else None
        if self._postgres is None:
            Path(database).parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            os.close(os.open(database, os.O_CREAT | os.O_WRONLY, 0o600))
        self.setup(SCHEMA)

    @property
    def database(self) -> str:
        return self._database

    @property
    def postgres(self) -> bool:
        return self._postgres is not None

    def setup(self, script: str) -> None:
        """Create tables and indexes idempotently (CREATE ... IF NOT EXISTS statements)."""
        if self._postgres is not None:
            self._postgres.setup(script)
            return
        db = self._connect()
        try:
            db.executescript(script)
        finally:
            db.close()

    def add_column(self, table: str, column: str, kind: str) -> None:
        """Add a nullable column to an existing table if it is missing (simple forward migration)."""
        for name in (table, column):
            if not re.fullmatch(r"[a-z_][a-z0-9_]*", name):
                raise ValueError("Unsupported identifier.")
        if kind not in ("INTEGER", "TEXT"):
            raise ValueError("Unsupported column type.")
        if self._postgres is not None:
            with self._postgres.transaction(read_only=False) as db:
                db.execute(_postgres_ddl(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {column} {kind}"))
            return
        db = self._connect()
        try:
            with db:
                columns = {row["name"] for row in db.execute(f"PRAGMA table_info({table})")}
                if column not in columns:
                    db.execute(f"ALTER TABLE {table} ADD COLUMN {column} {kind}")
        finally:
            db.close()

    def _connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(self._database, timeout=5)
        db.row_factory = sqlite3.Row
        try:
            db.execute("PRAGMA foreign_keys = ON")
        except BaseException:
            db.close()
            raise
        return db

    @contextmanager
    def transaction(self, *, read_only: bool = False) -> Iterator[Any]:
        if self._postgres is not None:
            with self._postgres.transaction(read_only=read_only) as db:
                yield db
            return
        db = self._connect()
        try:
            if read_only:
                db.execute("PRAGMA query_only = ON")
                db.execute("BEGIN")
            else:
                db.execute("BEGIN IMMEDIATE")
            with db:
                if read_only:
                    # Acquire the read snapshot before callers sample lease or expiry time.
                    db.execute("SELECT 1 FROM sqlite_schema LIMIT 1").fetchone()
                yield db
        finally:
            db.close()
