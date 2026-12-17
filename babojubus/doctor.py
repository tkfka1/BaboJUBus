"""Local diagnostics. Never open the queue, start a worker or contact a service."""
import os
import stat
from pathlib import Path
from typing import Literal, TypedDict

from .config import Config, node_tokens, oauth_workers, resolve_config_path, smtp_facts


class _Check(TypedDict):
    code: str
    status: Literal["passed", "failed", "skipped"]


class DoctorReport(TypedDict):
    ok: bool
    config: str | None
    workers: list[str]
    oauth_workers: list[str]
    checks: list[_Check]


def render_text(report: DoctorReport) -> str:
    return "\n".join((
        f"Config: {report['config']}",
        "Workers: " + (", ".join(report["workers"]) or "unknown"),
        "OAuth workers: " + (", ".join(report["oauth_workers"]) or "none confirmed"),
        *(f"{check['status']} {check['code']}" for check in report["checks"]),
    ))


def diagnose(explicit: str | None) -> DoctorReport:
    report: DoctorReport = {"ok": True, "config": None, "workers": [], "oauth_workers": [], "checks": []}

    def check(code: str, status: Literal["passed", "failed", "skipped"] = "passed"):
        report["checks"].append({"code": code, "status": status})
        if status == "failed":
            report["ok"] = False

    try:
        path = Path(resolve_config_path(explicit))
        report["config"] = str(path)
        if ".." in path.parts or any(p.is_symlink() for p in (*reversed(path.parents), path)):
            check("CONFIG_UNSAFE_PATH", "failed")
            return report
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode):
            check("CONFIG_NOT_REGULAR", "failed")
            return report
        if os.name == "posix":
            for item, mode, code in ((path.parent.stat(), 0o700, "DIRECTORY_PERMISSIONS"),
                                     (info, 0o600, "CONFIG_PERMISSIONS")):
                private = item.st_uid == os.geteuid() and stat.S_IMODE(item.st_mode) == mode
                check(code, "passed" if private else "failed")
            if not report["ok"]:
                return report
        else:
            check("CONFIG_ACL", "skipped")
        config = Config.load(path)
    except FileNotFoundError:
        check("CONFIG_MISSING", "failed")
        return report
    except OSError:
        check("CONFIG_INACCESSIBLE", "failed")
        return report
    except ValueError:
        check("CONFIG_INVALID", "failed")
        return report

    check("CONFIG_VALID")
    if config.hub:
        check("HUB_CONFIGURED")
        try:
            config.hub.token()
        except ValueError:
            check("NODE_TOKEN_MISSING", "failed")
        else:
            check("NODE_TOKEN_PRESENT")
        check("HUB_CONNECTIVITY", "skipped")
        return report
    report["workers"] = sorted(config.workers)
    if config.nodes:
        try:
            node_tokens(config)
        except ValueError:
            check("NODE_TOKENS_MISSING", "failed")
        else:
            check("NODE_TOKENS_PRESENT")
    if config.oauth:
        report["oauth_workers"] = sorted(worker.worker_id for worker in oauth_workers(config) if worker.subject)
        if report["oauth_workers"]:
            check("OAUTH_CONFIGURED" if report["oauth_workers"] == report["workers"] else "OAUTH_PARTIAL")
        else:
            check("OAUTH_SUBJECT_MISSING", "failed")
    elif config.auth_server:
        report["oauth_workers"] = sorted(config.workers)
        check("AUTH_SERVER_CONFIGURED")
        try:
            config.auth_server.owner_password()
        except ValueError:
            check("OWNER_PASSWORD_MISSING", "failed")
        else:
            check("OWNER_PASSWORD_PRESENT")
    else:
        check("OAUTH", "skipped")

    mail = (smtp_facts(config, worker) for worker in config.workers.values())
    senders = {facts.password_env: facts for facts in mail if facts.config and facts.sender}
    if senders:
        if None in senders:
            check("SMTP_SENDER_MISSING", "failed")
        elif not all(facts.credential(os.environ) for facts in senders.values()):
            check("SMTP_PASSWORD_MISSING", "failed")
        else:
            check("SMTP_PASSWORD_PRESENT")
    else:
        check("SMTP", "skipped")
    for code in ("WORKER_SERVICE", "HTTPS_CONNECTIVITY", "NOTIFICATION_DELIVERY"):
        check(code, "skipped")
    return report
