"""Run the storage-backed suites against PostgreSQL.

Set BABOJUBUS_TEST_POSTGRES_URL (for example
postgresql://postgres@localhost:5432/postgres?sslmode=verify-full&sslrootcert=/path/ca.pem with
PGPASSWORD) to enable.
Each SQLite path a test would create maps to its own PostgreSQL schema, so reopening the
"same file" reopens the same queue. Tests that inspect the SQLite file directly, patch
sqlite3, or drive the CLI in a subprocess stay SQLite-only.
"""
import hashlib
import os
import unittest
from unittest.mock import patch
from urllib.parse import quote

import babojubus.queue
from babojubus._storage import _Store, is_database_url, psycopg

import test_auth_server
import test_bridge
import test_claims
import test_dispatcher
import test_doorbell
import test_hub
import test_mcp_events

URL = os.environ.get("BABOJUBUS_TEST_POSTGRES_URL", "")
PREFIX = "bjbtest_"
_schemas: set[str] = set()

# SQLite-specific tests: direct sqlite3 access, sqlite3 patching or subprocess CLI on a file.
SQLITE_ONLY = {
    "test_claims.ClaimsTests": {
        "test_legacy_blocked_projection_and_replay_after_reopen", "test_reassignment_rolls_back_if_second_notice_fails",
    },
    "test_dispatcher.DispatcherTests": {
        "test_cli_and_mcp_share_auto_default_and_reject_changed_channel",
        "test_dispatch_operations_yield_under_writer_contention",
    },
    "test_doorbell.DoorbellTests": {
        "test_preexisting_sending_and_terminal_rows_project_and_replay",
        "test_storage_failures_preserve_durable_progress_without_resending",
    },
    "test_mcp_events.EventSubscriptionsTests": {
        "test_cancelled_verification_discards_only_its_ticket", "test_independent_verifications_race_for_the_last_slot",
        "test_pre_upgrade_database_reopens_and_delivers_in_ordered_groups", "test_worker_event_adapter",
        "test_worker_modern_event_methods_and_validation",
        "test_subscription_discovery_and_preparation_read_through_reserved_writer",
    },
    "test_bridge.BridgeTests": {
        "test_local_cli_dispatch_and_read_results_from_another_directory", "test_mcp_dispatch_claim_and_submit",
    },
    "test_hub.HubTests": {"test_cli_in_node_mode"},
}


def _url(schema: str) -> str:
    separator = "&" if "?" in URL else "?"
    return f"{URL}{separator}options={quote(f'-csearch_path={schema}')}"


class PostgresStore(_Store):
    """_Store that maps a would-be SQLite path to a PostgreSQL schema."""

    def __init__(self, database: str):
        if is_database_url(database):
            super().__init__(database)
            return
        schema = PREFIX + hashlib.sha256(os.path.abspath(database).encode()).hexdigest()[:24]
        if schema not in _schemas:
            with psycopg.connect(URL, autocommit=True) as connection:
                connection.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
                connection.execute(f'CREATE SCHEMA "{schema}"')
            _schemas.add(schema)
        super().__init__(_url(schema))
        self._database = database


def _patches(module):
    targets = [babojubus.queue, module]
    return [patch.object(target, "_Store", PostgresStore) for target in targets if hasattr(target, "_Store")]


def postgres_variant(module, name: str):
    base = getattr(module, name)
    skipped = SQLITE_ONLY.get(f"{module.__name__}.{name}", set())

    class Variant(base):  # type: ignore[valid-type, misc]
        @classmethod
        def setUpClass(cls):
            cls._class_patches = _patches(module)
            for item in cls._class_patches:
                item.start()
            try:
                super().setUpClass()
            except BaseException:
                for item in cls._class_patches:
                    item.stop()
                raise

        @classmethod
        def tearDownClass(cls):
            try:
                super().tearDownClass()
            finally:
                for item in cls._class_patches:
                    item.stop()

        def setUp(self):
            if self._testMethodName in skipped:
                self.skipTest("SQLite-specific test")
            super().setUp()

    Variant.__name__ = Variant.__qualname__ = f"Postgres{name}"
    return unittest.skipUnless(URL and psycopg, "set BABOJUBUS_TEST_POSTGRES_URL to run PostgreSQL tests")(Variant)


PostgresClaimsTests = postgres_variant(test_claims, "ClaimsTests")
PostgresDispatcherTests = postgres_variant(test_dispatcher, "DispatcherTests")
PostgresDoorbellTests = postgres_variant(test_doorbell, "DoorbellTests")
PostgresEventSubscriptionsTests = postgres_variant(test_mcp_events, "EventSubscriptionsTests")
PostgresBridgeTests = postgres_variant(test_bridge, "BridgeTests")
PostgresBuiltinAuthTests = postgres_variant(test_auth_server, "BuiltinAuthTests")
PostgresHubTests = postgres_variant(test_hub, "HubTests")


class PostgresStorageTests(unittest.TestCase):
    @unittest.skipUnless(URL and psycopg, "set BABOJUBUS_TEST_POSTGRES_URL to run PostgreSQL tests")
    def test_write_transactions_serialize_and_reads_are_read_only(self):
        store = PostgresStore(os.path.join("/nonexistent", "serial.sqlite3"))
        with store.transaction(read_only=True) as db:
            with self.assertRaises(psycopg.errors.ReadOnlySqlTransaction):
                db.execute("INSERT INTO batches VALUES (?, ?, ?)", ("b", "h", 1))
        with store.transaction() as db:
            db.execute("INSERT INTO batches VALUES (?, ?, ?)", ("b", "h", 1))
            row = db.execute("SELECT id, created_at FROM batches WHERE id = ?", ("b",)).fetchone()
            self.assertEqual((row["id"], row[1], dict(row)), ("b", 1, {"id": "b", "created_at": 1}))
        with self.assertRaises(RuntimeError), store.transaction() as db:
            db.execute("INSERT INTO batches VALUES (?, ?, ?)", ("c", "h", 1))
            raise RuntimeError("roll back")
        with store.transaction(read_only=True) as db:
            self.assertEqual([r["id"] for r in db.execute("SELECT id FROM batches ORDER BY id")], ["b"])

    @unittest.skipUnless(URL and psycopg, "set BABOJUBUS_TEST_POSTGRES_URL to run PostgreSQL tests")
    def test_concurrent_claims_never_double_lease(self):
        from concurrent.futures import ThreadPoolExecutor

        from babojubus.queue import Queue, Task
        queue = Queue(PostgresStore(os.path.join("/nonexistent", "race.sqlite3")), 1800)
        task = Task(project="p", role="reviewer", effort="high", instruction="Check.", allowed_paths=["a"], artifacts={"a": "x"})
        queue.enqueue("race", "dot", [task] * 4, "none")
        with ThreadPoolExecutor(12) as pool:
            claims = [claim for batch in pool.map(lambda _: queue.claim("dot", 1, "race"), range(12)) for claim in batch]
        self.assertEqual(sorted(claim["task_id"] for claim in claims), [f"race:{i}" for i in range(1, 5)])
        self.assertEqual(len({claim["claim_token"] for claim in claims}), 4)

    @unittest.skipUnless(URL and psycopg, "set BABOJUBUS_TEST_POSTGRES_URL to run PostgreSQL tests")
    def test_dropped_idle_connections_are_replaced(self):
        store = PostgresStore(os.path.join("/nonexistent", "stale.sqlite3"))
        with store.transaction() as db:
            db.execute("INSERT INTO batches VALUES (?, ?, ?)", ("s", "h", 1))
        with psycopg.connect(URL, autocommit=True) as admin:
            admin.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                          "WHERE pid <> pg_backend_pid() AND application_name = '' AND datname = current_database()")
        with store.transaction(read_only=True) as db:
            self.assertEqual(db.execute("SELECT id FROM batches").fetchone()["id"], "s")

    @unittest.skipUnless(URL and psycopg, "set BABOJUBUS_TEST_POSTGRES_URL to run PostgreSQL tests")
    def test_nul_text_is_rejected_and_console_survives_escaped_nul(self):
        from babojubus.errors import BridgeRejection
        from babojubus.queue import Queue, Task
        store = PostgresStore(os.path.join("/nonexistent", "nul.sqlite3"))
        queue = Queue(store, 1800)
        task = Task(project="p\x00q", role="reviewer", effort="high", instruction="Check.", allowed_paths=["a"], artifacts={"a": "x"})
        queue.enqueue("nul", "dot", [task], "none")  # stored as JSON with an escaped \u0000
        claim = queue.claim("dot", 1, "nul")[0]
        with self.assertRaises(BridgeRejection):
            queue.progress("dot", claim["task_id"], claim["claim_token"], "bad \x00 progress")
        from babojubus.web import Console
        rows = Console._batch_rows(type("C", (), {"queue": queue})())
        self.assertEqual(rows[0]["projects"], "p\x00q")

    def test_url_rules(self):
        from babojubus._storage import validate_database_url
        validate_database_url("postgresql://bridge@db.example:5432/bridge?sslmode=verify-full")
        validate_database_url("postgresql://bridge@db.example:5432/bridge?sslmode=verify-ca")
        for bad in ("postgresql://bridge:secret@db.example/bridge?sslmode=verify-full", "postgresql://db.example/",
                    "postgresql://bridge@db.example/bridge?sslmode=disable", "postgresql://bridge@db.example/bridge"):
            with self.assertRaises(ValueError):
                validate_database_url(bad)


def tearDownModule():
    if URL and psycopg and _schemas:
        with psycopg.connect(URL, autocommit=True) as connection:
            for schema in _schemas:
                connection.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


if __name__ == "__main__":
    unittest.main()
