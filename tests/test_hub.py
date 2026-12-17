import asyncio
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import uvicorn

from babojubus._storage import _Store
from babojubus._subscriptions import EventSubscriptions
from babojubus.config import Config, Hub
from babojubus.dispatcher import Dispatcher
from babojubus.doorbell import Doorbell
from babojubus.errors import BridgeRejection, PublicBridgeError
from babojubus.queue import Queue, Result, Task
from babojubus.remote import RemoteDispatcher
from babojubus.server import worker_server

WORKER_TOKEN = "w" * 40
LAPTOP = "laptop-node-token-" + "a" * 30
DESKTOP = "desktop-node-token-" + "b" * 30
ENV = {"HUB_WORKER_TOKEN": WORKER_TOKEN, "LAPTOP_TOKEN": LAPTOP, "DESKTOP_TOKEN": DESKTOP}
SAMPLE = Task(project="p", role="reviewer", effort="high", instruction="Review it.",
              allowed_paths=["a.py"], artifacts={"a.py": "print(1)\n"})
DONE = Result(outcome="unverified", body="No findings. Run reference unavailable.")


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class HubTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.config = Config.model_validate({
            "database": str(Path(cls.tmp.name) / "hub.sqlite3"),
            "workers": {"dot": {"token_env": "HUB_WORKER_TOKEN"}, "other-dot": {"token_env": "OTHER_WORKER_TOKEN"}},
            "nodes": {"laptop": {"token_env": "LAPTOP_TOKEN"}, "desktop": {"token_env": "DESKTOP_TOKEN"}},
        })
        cls.store = _Store(cls.config.database)
        cls.queue = Queue(cls.store, 1800)
        events = EventSubscriptions(cls.store, clock=time.time)
        dispatcher = Dispatcher(cls.queue, cls.config, doorbell=Doorbell(cls.store, cls.config, clock=time.time, events=events))
        cls.port = free_port()
        env = {**ENV, "OTHER_WORKER_TOKEN": "o" * 40}
        with patch.dict(os.environ, env):
            app = worker_server(cls.queue, cls.config, cls.port, events=events, dispatcher=dispatcher).streamable_http_app()
        cls.server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=cls.port, log_level="warning"))
        cls.thread = threading.Thread(target=cls.server.run, daemon=True)
        cls.thread.start()
        while not cls.server.started:
            time.sleep(0.05)
        cls.url = f"http://127.0.0.1:{cls.port}"

    @classmethod
    def tearDownClass(cls):
        cls.server.should_exit = True
        cls.thread.join(5)
        cls.tmp.cleanup()

    def node(self, variable: str, token: str, url: str | None = None) -> RemoteDispatcher:
        with patch.dict(os.environ, {variable: token}):
            return RemoteDispatcher(Hub(url=url or self.url, token_env=variable))

    def test_submit_follow_and_collect(self):
        laptop = self.node("LAPTOP_TOKEN", LAPTOP)
        self.assertEqual(laptop.whoami(), {"node": "laptop", "workers": ["dot", "other-dot"]})
        sent = asyncio.run(laptop.batch_send("hub-b1", "dot", [SAMPLE, SAMPLE], channel="none"))
        self.assertEqual(sent["notification"]["state"], "disabled")
        self.assertEqual(asyncio.run(laptop.batch_send("hub-b1", "dot", [SAMPLE, SAMPLE], channel="none")), sent)
        with self.assertRaises(PublicBridgeError) as conflict:
            asyncio.run(laptop.batch_send("hub-b1", "dot", [SAMPLE], channel="none"))
        self.assertEqual(conflict.exception.code, "BATCH_CONFLICT")
        with self.assertRaises(PublicBridgeError) as unknown:
            asyncio.run(laptop.batch_send("hub-b9", "nobody", [SAMPLE], channel="none"))
        self.assertEqual(unknown.exception.code, "UNKNOWN_WORKER")

        added = asyncio.run(laptop.add_instruction("hub-b1:1", "req-1", "Also check naming."))
        self.assertEqual(len(added["notifications"]), 1)
        ring = asyncio.run(laptop.ring_doorbell("hub-b1", "dot", "ring-1", channel="none"))
        self.assertEqual(ring["state"], "disabled")
        moved = asyncio.run(laptop.reassign_task("hub-b1:2", "req-2", "other-dot"))
        self.assertTrue(moved["notifications"])

        claims = self.queue.claim("dot", 6, "hub-b1")
        self.assertEqual([claim["task_id"] for claim in claims], ["hub-b1:1"])

        def finish():
            time.sleep(1)
            claim = claims[0]
            self.queue.submit("dot", claim["task_id"], claim["claim_token"], claim["revision"], DONE)
            other = self.queue.claim("other-dot", 6, "hub-b1")[0]
            self.queue.submit("other-dot", other["task_id"], other["claim_token"], other["revision"], DONE)

        threading.Thread(target=finish).start()
        started = time.monotonic()
        status = laptop.batch_status("hub-b1", wait=20)
        self.assertLess(time.monotonic() - started, 15)
        self.assertEqual([task["state"] for task in status["tasks"]], ["unverified", "unverified"])
        self.assertEqual(status["tasks"][0]["result"]["body"], DONE.body)

    def test_nodes_are_isolated(self):
        laptop = self.node("LAPTOP_TOKEN", LAPTOP)
        desktop = self.node("DESKTOP_TOKEN", DESKTOP)
        asyncio.run(laptop.batch_send("hub-iso", "dot", [SAMPLE], channel="none"))
        self.queue.enqueue("legacy-local", "dot", [SAMPLE], "none")
        for call in (
            lambda: desktop.batch_status("hub-iso"),
            lambda: asyncio.run(desktop.ring_doorbell("hub-iso", "dot", "ring-x", channel="none")),
            lambda: asyncio.run(desktop.add_instruction("hub-iso:1", "req-x", "Leak?")),
            lambda: asyncio.run(desktop.reassign_task("hub-iso:1", "req-y", "other-dot")),
            lambda: laptop.batch_status("legacy-local"),
        ):
            with self.assertRaises(PublicBridgeError) as rejected:
                call()
            self.assertIn(rejected.exception.code, ("UNKNOWN_BATCH", "UNKNOWN_TASK"))
        for batch in ("hub-iso", "legacy-local"):
            with self.assertRaises(PublicBridgeError) as taken:
                asyncio.run(desktop.batch_send(batch, "dot", [SAMPLE], channel="none"))
            self.assertEqual(taken.exception.code, "BATCH_CONFLICT")

    def test_authentication_and_transport_errors(self):
        with self.assertRaises(PublicBridgeError) as denied:
            self.node("LAPTOP_TOKEN", "x" * 40).whoami()
        self.assertEqual(denied.exception.code, "HUB_UNAUTHORIZED")
        with self.assertRaises(PublicBridgeError) as down:
            self.node("LAPTOP_TOKEN", LAPTOP, f"http://127.0.0.1:{free_port()}").whoami()
        self.assertEqual(down.exception.code, "HUB_UNREACHABLE")
        with self.assertRaises(BridgeRejection):
            asyncio.run(self.node("LAPTOP_TOKEN", LAPTOP).add_instruction("hub-none:1", "r", "x" * 20000))
        with patch.dict(os.environ, {"LAPTOP_TOKEN": "short"}), self.assertRaisesRegex(ValueError, "node token"):
            RemoteDispatcher(Hub(url=self.url, token_env="LAPTOP_TOKEN"))

    def test_cli_in_node_mode(self):
        laptop = self.node("LAPTOP_TOKEN", LAPTOP)
        asyncio.run(laptop.batch_send("hub-cli", "dot", [SAMPLE], channel="none"))
        config = Path(self.tmp.name) / "node.json"
        config.write_text(json.dumps({"hub": {"url": self.url, "token_env": "LAPTOP_TOKEN"}}), encoding="utf-8")
        env = {**os.environ, "LAPTOP_TOKEN": LAPTOP}
        run = subprocess.run(
            [sys.executable, "-m", "babojubus", "--config", str(config), "status", "hub-cli"],
            capture_output=True, text=True, env=env, check=False,
        )
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertEqual(json.loads(run.stdout)["tasks"][0]["state"], "queued")
        task = Path(self.tmp.name) / "task.json"
        task.write_text(SAMPLE.model_dump_json(), encoding="utf-8")
        sent = subprocess.run(
            [sys.executable, "-m", "babojubus", "--config", str(config), "dispatch", "hub-cli-2",
             "--worker", "dot", "--channel", "none", "--task", str(task)],
            capture_output=True, text=True, env=env, check=False,
        )
        self.assertEqual(sent.returncode, 0, sent.stderr)
        self.assertEqual(json.loads(sent.stdout)["batch_id"], "hub-cli-2")
        missing = subprocess.run(
            [sys.executable, "-m", "babojubus", "--config", str(config), "--json-errors", "status", "nope"],
            capture_output=True, text=True, env=env, check=False,
        )
        self.assertEqual(json.loads(missing.stderr)["error"]["code"], "UNKNOWN_BATCH")
        worker = subprocess.run(
            [sys.executable, "-m", "babojubus", "--config", str(config), "worker"],
            capture_output=True, text=True, env=env, check=False,
        )
        self.assertIn("Hub", worker.stderr)


class HubConfigTests(unittest.TestCase):
    def test_rules(self):
        Config.model_validate({"hub": {"url": "https://hub.example.com"}})
        with self.assertRaisesRegex(ValueError, "only hub settings"):
            Config.model_validate({"hub": {"url": "https://hub.example.com"}, "workers": {"dot": {}}})
        with self.assertRaisesRegex(ValueError, "at least one worker"):
            Config.model_validate({})
        with self.assertRaises(ValueError):
            Config.model_validate({"hub": {"url": "http://hub.example.com"}})
        with self.assertRaisesRegex(ValueError, "own token_env"):
            Config.model_validate({"workers": {"dot": {"token_env": "SAME"}}, "nodes": {"n": {"token_env": "SAME"}}})
        self.assertEqual(Config.model_validate({"hub": {"url": "https://hub.example.com/"}}).hub.url, "https://hub.example.com")


if __name__ == "__main__":
    unittest.main()
