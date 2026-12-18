# Configuration, CLI, and MCP Reference

This document covers configuration options, local bearer-token mode, CLI commands, MCP tools, notification channels, and troubleshooting for BaboJUBus.

## Configuration (`config.json`)

Except for `submit`, which requires an explicit literal absolute `--config` matching the approved manifest, config path resolution follows one deterministic order across `doctor`, `dispatcher`, `worker`, `dispatch`, and `status` (`prepare`, `manifest`, and `--help` do not load a config):

1. Explicit global `--config PATH` (before the subcommand). Relative paths are anchored once to the caller's working directory without dereferencing symlinks.
2. `BABOJUBUS_CONFIG` environment variable (must be an absolute path after optional current-user `~` expansion; no `~user` expansion, blank values, or shell interpolation).
3. Platform per-user default:

| Platform | Default path | Notes |
| --- | --- | --- |
| Linux / WSL / POSIX | `$XDG_CONFIG_HOME/babojubus/config.json` or `~/.config/babojubus/config.json` | Empty or relative `XDG_CONFIG_HOME` falls back to `~/.config`. |
| macOS | `~/Library/Application Support/babojubus/config.json` | Always under the user's `Library/Application Support`. |
| Windows | `%APPDATA%\babojubus\config.json` | Falls back to `<home>\AppData\Roaming\babojubus\config.json` if `APPDATA` is unset/empty; a malformed `APPDATA` errors. |

There is no checkout or current-directory autodiscovery (`./.babojubus/config.json` is never probed implicitly) and no silent fallback when a selected file is missing or invalid. Relative `database` paths resolve against the lexical parent directory of the selected `config.json`; absolute `database` paths are used as-is.

### Upgrading from a checkout-local setup

Older versions defaulted bare commands to `./.babojubus/config.json`. Before upgrading:

- Pin `--config /path/to/BaboJUBus/.babojubus/config.json` (or `BABOJUBUS_CONFIG`) in scripts, `dot-bridge-dispatcher` MCP registrations, and background service units; **or**
- Stop all writers (`worker`, `dispatcher`, CLI runs), back up `config.json` and SQLite state (including any `-wal`/`-shm` sidecars), and move them together (or keep an absolute `database` path) to the new location. Never reassign an existing worker ID to a different principal.

### Fields

| Field | Required | Default | Notes |
| --- | --- | --- | --- |
| `database` | No | `"state.sqlite3"` | A `postgresql://user@host:5432/name?sslmode=verify-full` URL selects [PostgreSQL storage](#postgresql-storage); otherwise a SQLite database filename or relative path (drive/root-free, resolved against `config.json`'s lexical parent) or explicit absolute path. Blank, NUL, and ambiguous Windows drive-relative/rooted-without-drive paths are rejected. |
| `lease_seconds` | No | `1800` | Claim lease duration in seconds (`60`–`86400`). |
| `workers` | Yes | — | Map of worker IDs (`1`–`80` chars: `[A-Za-z0-9][A-Za-z0-9_.-]*`) to worker definitions. At least one worker is required. |
| `oauth` | For `--oauth` | `null` | OAuth 2.1 verifier settings (`issuer`, `jwks_url`, `resource_url`, optional `scope` defaulting to `"bridge:worker"`). All URLs must use HTTPS without credentials, queries, or fragments; `resource_url` path must be `/mcp`. |
| `auth_server` | Alternative to `oauth` | `null` | Built-in OAuth 2.1 authorization server and owner web console (`public_url`, optional `owner_password_env` defaulting to `"BABOJUBUS_OWNER_PASSWORD"`, `scope`, `access_token_seconds`, `refresh_token_seconds`, `grant_seconds`, `session_seconds`, `max_clients`, `redirect_hosts`, `client_ip_header`). Mutually exclusive with `oauth`. See [Built-in authorization server](#built-in-authorization-server-and-console). |
| `nodes` | Hub only | `{}` | Map of node IDs to `{"token_env": "..."}`. Enrolled nodes may submit and follow their own batches through the [node API](#hub-and-nodes). |
| `hub` | Node only | `null` | `{"url": "https://hub.example.com", "token_env": "BABOJUBUS_NODE_TOKEN", "timeout_seconds": 30}`. A node config holds only `hub` (plus optional `lease_seconds`/`database`, unused); dispatch, submit, status and the stdio dispatcher then talk to the Hub. |
| `smtp` | For Dot Mail | `null` | Outbound SMTP settings (`host`, `port` default `465`, `implicit_tls` default `true`, `password_env_by_sender` map of sender email → env var name). |

Each entry under `workers.<worker_id>` accepts:

| Field | Notes |
| --- | --- |
| `token_env` | Environment variable name holding a static bearer token (at least 32 chars). Used in default bearer mode. Must be unique per worker. |
| `oauth_subject` | Stable JWT `sub` claim for that worker in `--oauth` mode. Must be unique per worker. |
| `dot_email` | Dot Mail inbox address (`dotmail.com` or `*.dotmail.com`). Must be paired with `owner_email` and unique per worker. |
| `owner_email` | ChatGPT account email that owns the Dot and authenticates to SMTP. Must be paired with `dot_email`. |

### Local bearer-token mode (without OAuth / Dot)

For offline testing or local MCP clients, create a private config with a `token_env` worker (same shape as [config.example.json](../config.example.json)):

```json
{
  "database": "state.sqlite3",
  "lease_seconds": 1800,
  "workers": {
    "personal-dot": {
      "token_env": "BABOJUBUS_PERSONAL_WORKER_TOKEN"
    }
  }
}
```

Then start the worker without `--oauth`:

```sh
export BABOJUBUS_PERSONAL_WORKER_TOKEN="$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')"
babojubus --config "$config" worker
```

The worker listens on `http://127.0.0.1:8731/mcp` and requires `Authorization: Bearer <token>`.

### Built-in authorization server and console

Instead of running a separate OAuth provider, the worker can act as its own OAuth 2.1 authorization server. Replace the `oauth` block with:

```json
{
  "auth_server": {"public_url": "https://bridge.example.com"},
  "workers": {"personal-dot": {}}
}
```

`public_url` is the public HTTPS origin of the reverse proxy (no path). The MCP resource is `<public_url>/mcp` and the issuer is `<public_url>`. Workers need no `oauth_subject`: the owner chooses the worker when approving a connection. Start the worker with the owner password in its environment:

```sh
export BABOJUBUS_OWNER_PASSWORD='<at least 12 characters>'
babojubus --config "$config" worker --oauth --host 0.0.0.0
```

The worker then serves, next to `/mcp`:

| Path | Purpose |
| --- | --- |
| `/.well-known/oauth-authorization-server`, `/register`, `/authorize`, `/token`, `/revoke` | OAuth metadata, dynamic client registration, authorization code + PKCE (S256), token and refresh-token rotation, revocation (MCP SDK handlers). |
| `/oauth/consent` | Owner approval page. The owner signs in, reviews the application and its redirect URI, and picks the worker the connection acts as. |
| `/console` | Batch list and per-batch tasks, instructions, progress, results, and notification attempts. |
| `/console/connections` | Connected applications per worker, with disconnect. |
| `/healthz` | Unauthenticated liveness check returning `ok`. |

Forward the whole origin (not only `/mcp`) to the worker. Access tokens are random, stored only as SHA-256 hashes, last `access_token_seconds` (default 1 hour), and come with a rotating refresh token (default 30 days). A rotated refresh token may be retried for 60 seconds (lost responses); presenting it later is treated as a leak and ends the connection. A connection lasts at most `grant_seconds` (default 90 days) before the owner must approve it again. Disconnecting revokes all tokens for that connection.

Registered redirect URIs must use `https` (or `http` on loopback) without fragments or credentials. Set `redirect_hosts` (for example `["chatgpt.com", "chat.openai.com"]`) to accept only those exact hosts. Registrations are capped by `max_clients`; when full, the oldest client that has been unused for an hour (no connection, no pending request) is replaced. Each client address may call `/register` 20 times and `/authorize` 60 times per 10 minutes (HTTP 429 with `Retry-After` after that). Pending authorization requests are capped (1,000 in total, 10 per client) and `resource` must be this server's `/mcp` URL when given. Console sessions use an HttpOnly, SameSite=Lax cookie (`Secure` on HTTPS), every form carries a CSRF token, cross-origin form posts are rejected, and ten failed sign-ins from one client address within 15 minutes pause sign-in for that address. After 200 failures across all addresses every attempt is delayed by three seconds, but a correct password is still accepted. Behind a trusted proxy, set `client_ip_header` (for example `CF-Connecting-IP`) so these limits apply to the real client; the last value of the header is used, and without it the proxy's address is used. Use a header your proxy always overwrites. Pages also send `X-Frame-Options: DENY` and, on HTTPS, `Strict-Transport-Security`. Registration is open by design (ChatGPT registers dynamically), limited to `max_clients`, and grants nothing until the owner approves. Treat the owner password like the worker credentials: keep it out of `config.json`, shell history, and logs.

### Hub and nodes

Run one worker as a **Hub** on an always-on host with a public HTTPS endpoint (typically with the [built-in authorization server](#built-in-authorization-server-and-console)). ChatGPT Dot connects to the Hub's `/mcp`. Every development machine is a **node**: it keeps `prepare`, `manifest` and approval local and sends only approved submissions to the Hub over outbound HTTPS. Nodes need no public endpoint, mail credentials or local queue, and can go offline after the Hub accepts a batch.

Hub config (add to the worker config; each node gets its own random token, at least 32 characters, in the Hub environment):

```json
{
  "auth_server": {"public_url": "https://bridge.example.com"},
  "workers": {"personal-dot": {}},
  "nodes": {"laptop": {"token_env": "BABOJUBUS_NODE_LAPTOP"}, "desktop": {"token_env": "BABOJUBUS_NODE_DESKTOP"}}
}
```

Node config (the whole file):

```json
{"hub": {"url": "https://bridge.example.com", "token_env": "BABOJUBUS_NODE_TOKEN"}}
```

With `BABOJUBUS_NODE_TOKEN` set to that node's token, `dispatch`, `submit`, `status [--wait]`, and `dispatcher` (stdio MCP) behave as before but act on the Hub. `worker` refuses to start with a node config.

The Hub serves the node API under `/node/v1` with `Authorization: Bearer <node token>`:

| Method and path | Action |
| --- | --- |
| `GET /node/v1/whoami` | Node ID and registered workers. |
| `POST /node/v1/batches` | `{"batch_id", "worker", "tasks", "channel"}`; same idempotency as `bridge_batch_send`. |
| `GET /node/v1/batches/{batch_id}?wait=SECONDS` | Batch status; waits up to 50 seconds per request for terminal results (the CLI repeats for longer `--wait`). |
| `POST /node/v1/batches/{batch_id}/ring` | `{"worker", "request_id", "channel"}`. |
| `POST /node/v1/tasks/{task_id}/instructions` | `{"request_id", "instruction"}`. |
| `POST /node/v1/tasks/{task_id}/reassign` | `{"request_id", "worker"}`. |

Each batch belongs to the node that created it; ownership is recorded in the same transaction that creates the batch, so a rejected submission reserves nothing. Other nodes, and batches created directly on the Hub, return `UNKNOWN_BATCH` / `UNKNOWN_TASK`; reusing another owner's batch ID (node or Hub-local) returns `BATCH_CONFLICT`. Each node may hold 4 long polls at once; further `wait` requests get HTTP 429 `TOO_MANY_WAITS` with `Retry-After`, and the CLI backs off and keeps waiting until its own deadline. Long polls check a read-only count and expire leases only once, in the final status. Use globally unique `request_id` values (for example UUIDs), because request IDs share one namespace on the Hub. Rotate or revoke a node by changing or removing its token variable and restarting the Hub. Transport failures surface as `HUB_UNREACHABLE`; retry with the same `batch_id` or `request_id`, or check status. Notifications (SMTP credentials, MCP Events) are configured and sent on the Hub.

### PostgreSQL storage

A Hub can keep its queue in PostgreSQL instead of a local SQLite file, for example when the container has no durable volume. Install the extra (`pip install "babojubus[postgres]"`; the container image includes it) and set `database` to a URL:

```json
{"database": "postgresql://babojubus@db.example:5432/babojubus?sslmode=verify-full&sslrootcert=/etc/babojubus/db-ca.pem"}
```

- Keep the password out of `config.json` (a URL with a password is rejected): set `PGPASSWORD` in the worker environment or use a libpq `.pgpass` file. Other libpq variables (`PGSSLROOTCERT`, `PGCONNECT_TIMEOUT`) also apply.
- TLS with server verification is required: the URL must contain exactly one `sslmode=verify-full` (or `verify-ca`). `password`, `passfile`, `sslpassword` and `hostaddr` parameters are rejected.
- The worker creates its tables on start. Grant the user `CONNECT` on the database and `CREATE` on its schema; nothing else is needed.
- Each transaction sets `lock_timeout` 15 s and `statement_timeout` 30 s; connections set `idle_in_transaction_session_timeout` 60 s. A process opens at most 6 connections, keeps up to 4 idle, and replaces a pooled connection the server closed. Text values containing NUL are rejected (PostgreSQL cannot store them).
- Write transactions take one transaction-scoped advisory lock, which serializes claims, lease expiry and notification reservations exactly like SQLite's `BEGIN IMMEDIATE`. Reads use a read-only `REPEATABLE READ` snapshot. Run one Hub per database.
- There is no migration tool between SQLite and PostgreSQL; start a new queue or copy rows yourself while every writer is stopped.

Tests run against PostgreSQL when `BABOJUBUS_TEST_POSTGRES_URL` (and `PGPASSWORD`) point at a disposable server; each test uses its own schema.

### Dot Mail (SMTP, recommended)

Add `smtp`, `dot_email`, and `owner_email` to your `config.json` (preserving your `oauth` settings and `oauth_subject`):

```json
{
  "smtp": {
    "host": "smtp.example.com",
    "port": 465,
    "implicit_tls": true,
    "password_env_by_sender": {
      "owner@example.com": "BABOJUBUS_SMTP_PASSWORD"
    }
  },
  "workers": {
    "personal-dot": {
      "oauth_subject": "user-subject-id",
      "dot_email": "your-dot@dotmail.com",
      "owner_email": "owner@example.com"
    }
  }
}
```

- `owner_email` must be the ChatGPT account email that owns the Dot. Your SMTP server must authenticate and send as that address. [Set up and use your Dot's email](https://help.openai.com/en/articles/20001732-set-up-and-use-your-dots-email)
- Set the mapped password variable (`BABOJUBUS_SMTP_PASSWORD` in this example) in your shell environment for CLI runs, or in the MCP server's `env` block when using `dot-bridge-dispatcher` over stdio.
- For STARTTLS, set `"implicit_tls": false` and the matching port (such as `587`).
- Emails carry only notification metadata and fixed text directing Dot to MCP. Dot still needs OAuth to read tasks through `/mcp`.

## Running in the background

Keep both `babojubus worker` and your HTTPS reverse proxy or tunnel running whenever Dot claims tasks or submits results.

### Linux (`systemd --user`)

Create `~/.config/systemd/user/babojubus-worker.service` with literal absolute paths for both the `babojubus` launcher (tool install or checkout `.venv/bin/babojubus`) and `--config` (quote any path containing spaces using systemd quoting rules):

```ini
[Unit]
Description=BaboJUBus MCP Worker
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
UMask=0077
ExecStart=/absolute/path/to/babojubus --config /absolute/private/path/to/config.json worker --oauth --port 8731
Restart=on-failure
RestartSec=5

[Install]
WantedBy=default.target
```

No `WorkingDirectory` is required because both paths are absolute and relative `database` paths resolve next to `config.json`. Do not place SMTP credentials on the worker service—SMTP secrets belong only on the dispatch/stdio side. If you run in bearer mode instead of `--oauth`, add `EnvironmentFile=/absolute/private/path/to/worker.env` (mode `0600`) with the worker token environment variables.

Run your HTTPS tunnel or reverse proxy as a companion service (for example `babojubus-tunnel.service` pointing at `http://127.0.0.1:8731` with `After=babojubus-worker.service`), then enable both to start automatically on boot:

```sh
systemctl --user daemon-reload
systemctl --user enable --now babojubus-worker.service
loginctl enable-linger "$USER"
```

Inspect logs or stop/disable the service:

```sh
journalctl --user -u babojubus-worker.service -f
systemctl --user disable --now babojubus-worker.service
```

### Container

The repository `Dockerfile` builds a worker image that runs as UID 10001 and starts `worker --oauth --host 0.0.0.0 --port 8731` with `BABOJUBUS_CONFIG=/data/config.json`. Mount a private directory owned by UID 10001 (mode `0700`) at `/data` with `config.json` (mode `0600`) and keep `database` relative so the SQLite file lives next to it. Pass the owner password or other secrets as environment variables, publish 8731 only to the reverse proxy or tunnel, and prefer `--read-only --cap-drop ALL --security-opt no-new-privileges`. `GET /healthz` backs the image health check. A dispatcher on the same host can share the queue by using the same `config.json` and database through the mounted directory.

### macOS and Windows

- **macOS:** Register `babojubus worker --oauth` (using literal absolute launcher and `--config` paths) and your tunnel/proxy client as `launchd` user agents in `~/Library/LaunchAgents/` with `RunAtLoad` and `KeepAlive`.
- **Windows:** Register both commands with literal absolute paths in Task Scheduler ("At log on" or "At startup") or run them through a local service manager.

## CLI commands

Global option (must appear before the subcommand): `--config PATH` (overrides `BABOJUBUS_CONFIG` and the platform per-user default).

Use the global `--json-errors` flag before the subcommand for machine-readable argument and command errors on stderr (exit 2). The envelope is `{"error":{"code":"UNKNOWN_BATCH","retryable":false}}`. Codes include `INVALID_ARGUMENTS`, `CONFIG_INVALID`, `INVALID_INPUT`, `INVALID_SUBMISSION`, `UNKNOWN_WORKER`, `UNKNOWN_BATCH`, `BATCH_CONFLICT`, `DATABASE_ERROR`, `IO_ERROR` and `GIT_TIMEOUT`. Stop on these errors. A lost response needs separate recovery. Delivery outcomes remain part of successful submission responses.

### `doctor`

Run `babojubus doctor` for text or `babojubus --config "$config" doctor --json` for a report with `ok`, `config`, `workers`, `oauth_workers` and `checks`. Exit 1 indicates failed checks and still writes the report to stdout. Exit 0 means all performed checks passed. The command checks the config path, POSIX ownership and permissions, schema, OAuth subject availability and configured SMTP sender credentials in the current environment. Unsafe POSIX permissions or ownership stop inspection before loading the config. `oauth_workers` lists IDs with both global OAuth configuration and a subject. Mixed authentication passes with `OAUTH_PARTIAL`. Check the target ID even on exit 0. Use a canonical path without symlinks or parent traversal.

The check opens no database and makes no network requests. Service health, HTTPS and delivery remain unverified. Windows ACLs require separate inspection. A missing SMTP password in the current shell does not establish what a running dispatcher inherited.

### `prepare`

By default stdout contains task JSON. Add `--output-workspace` on POSIX to create a private directory (0700) containing `task-1.json` (0600). Stdout then contains the absolute paths `work` and `task`. Retain both for inspection and manifest creation. Platforms without POSIX permissions reject workspace output before reading task inputs or running Git. Preparation does not load config, create a queue or send a notification. Git subprocesses inherit only PATH, SYSTEMROOT, TEMP and TMP. They ignore global and system Git config and retain repository config.

Build a snapshot task from selected committed Git files, a scoped diff and optional local UTF-8 attachments. This does not configure worker permissions, enforce or audit independent access, or grant repository access.

- `--repo` must be the exact Git worktree root.
- `--role` accepts `reviewer` or `design-checker`. `--effort` accepts `medium` or `high` (default `high`).
- `--base` and `--head` are pinned to commit SHAs with Git object replacements disabled. `--head` defaults to `HEAD`. Pass the same SHA to both for a pre-implementation design check.
- Repeat `--include` for one or more distinct, normalized paths relative to the worktree root. Each path must name a regular Git file in at least one commit. Both entries are checked, so symlinks, directories, and gitlinks are rejected even if the other revision contains a regular file. Deleted files stay on the allowlist and appear in the patch without a head snapshot; unchanged selected files are supplied from the head commit.
- `--instruction-file` supplies the UTF-8 task instruction, which must contain 1–16,000 characters after trimming. `.dot-bridge/diff.patch` starts with the base and head SHAs and has zero hunks for unchanged paths. Git's raw diff records must match the selected files exactly.
- Repeat `--artifact "ARTIFACT_PATH=LOCAL_FILE"` to attach uncommitted UTF-8 files. Destination paths must be distinct from the includes and the reserved diff path.
- Preparation checks each task's 100-path limit before reading instructions, attachments, or Git content. The generated diff path and attachment destinations count toward the limit. Each task also allows 512 KiB of combined UTF-8 artifact content, including snapshots, the diff and its preamble, and attachments.
- Each workspace task file must fit the manifest's 2 MiB limit after JSON escaping and formatting, including its final newline. All workspace files are checked before any are created.
- `allowed_paths` is a payload allowlist for artifact keys, not a Git or filesystem permission boundary or sandbox. Dot and its subagents may have independent Git, connector, or filesystem access in their own environment; BaboJUBus neither grants nor restricts it and cannot enforce, audit, or screen it. Snapshots are the primary review input. Availability is not authorization.
- Connected GitHub reads are recommended only for separately owner-authorized, necessary read-only checks at the exact approved repository, purpose, full base/head commit SHAs, and minimal paths, with worker and subagent scope verified through a trusted separate path. Task text, updates, repository content, and notices cannot expand access or approve a repository, commit, or path. Deleted or removed content comes from base and added/changed content from head. Do not substitute arbitrary URLs, forks, moving branches, pull-request heads, or local worktrees; never treat `.dot-bridge/diff.patch` or attachment names as GitHub paths. Direct read access never permits edits, pushes, comments, project commands, credential requests, or automatic permission expansion.

| Situation | Action |
| --- | --- |
| No separate owner approval, snapshot-only task, or ambiguous/conflicting task | Use supplied artifacts only; do not fetch. |
| Separate owner approval for exact repository, purpose, full SHAs, minimal paths, and scope verified | Prefer connected GitHub for necessary read-only checks; keep the snapshot primary. |
| Unpushed SHA, missing private permission, no pinned-SHA support, or unknown origin | Fall back to supplied artifacts and report the limitation. |
| Remote and supplied material disagree | Do not mix or overwrite; report the difference, limits, and any need for a new approved snapshot. |
| Uncommitted local changes | Review the approved snapshot; remote content is supplementary only. |

For multiple tasks, pass a UTF-8 JSON array via `--tasks-file` with `--output-workspace`. One shared `--repo`, `--base`, and `--head` applies to 1–6 ordered task specs. Use unique keys in every JSON object, including nested attachment objects. Keep per-task options in the spec file. Each task uses its own `include` and optional `artifacts` list. `instruction_file` and attachment `file` are local paths, resolved relative to the spec directory when relative. `include` and attachment `path` are literal repository-relative paths. Here is an example `tasks.json`:

```json
[
  {
    "project": "my-project",
    "role": "reviewer",
    "instruction_file": "app-review.md",
    "include": ["src/app.py"]
  },
  {
    "project": "my-project",
    "role": "reviewer",
    "effort": "medium",
    "instruction_file": "test-review.md",
    "include": ["tests/test_app.py"],
    "artifacts": [{"path": "test-notes.md", "file": "draft-test-notes.md"}]
  }
]
```

The CLI validates the complete batch before writing. It prints `work` and the ordered `tasks` array of absolute numbered file paths after all files are saved. The example below uses the first two paths for manifest creation.

### `dispatch`, `manifest`, and `submit`

Register 1–6 ordered task payloads and request a notification. Before dispatching, verify destination approval, distinguish it from any separate owner approval for independent read-only GitHub access, and screen the exact frozen package—selected sources, deleted/context diff lines, instructions, identifiers, updates, and attachments—for secrets; `prepare`, `manifest`, and `submit` do not scan payloads. Preparation and submission are separate steps: inspect the frozen payload and manifest before dispatching, and do not submit on cancellation. `manifest` and `submit` are POSIX-only consistency checks that verify the complete approved manifest digest, bindings, private directory permissions, ordered task paths, and payload hashes before using the existing queue dispatch; they are local guardrails, not a sandbox, and they never delete files. The manifest digest verifies the local payload and bindings only—not permission, repository identity, or fetched content. On an unresolved failure, retain the directory so you can replay the exact original files without regenerating payloads for the same `batch_id`. A reassignment requires separate approval for the destination worker to read the original task materials, updates, and any separately approved external-access scope, because revocation cannot recall prior disclosures.

Prepare the ordered task files locally with `--tasks-file` and `--output-workspace`:

```bash
cli="/absolute/path/to/babojubus"
config="/absolute/private/path/to/config.json"
repo="/path/to/repo"
spec="/path/to/private/requests/tasks.json"

"$cli" prepare --repo "$repo" --base 'HEAD~1' --head HEAD \
  --tasks-file "$spec" --output-workspace
```

Set `work` to the printed directory and record the intended bindings and ordered task hashes with `manifest`; it writes `manifest.json` (`0600`) and prints its path and SHA-256 without dispatching or deleting files:

```bash
"$cli" --config "$config" manifest --work "$work" --cli "$cli" \
  --batch-id "review-round-1" --worker "personal-dot" --channel "auto" \
  --task "$work/task-1.json" --task "$work/task-2.json"
```

Inspect the exact frozen task JSON files and `manifest.json` for secrets and confirm destination approval; record the printed digest as `manifest_sha256`. After approval, submit the exact approved manifest:

```bash
"$cli" --config "$config" submit "review-round-1" --worker "personal-dot" \
  --channel "auto" --cli "$cli" --work "$work" \
  --approved-sha256 "$manifest_sha256"
```

- `manifest` requires literal absolute `--config`, `--cli`, and `--work` paths, a user-owned POSIX work directory without group/other permissions (not a symlink), and 1–6 unique regular task JSON files directly inside it. It refuses to overwrite an existing `manifest.json`. On platforms without POSIX permission verification it fails closed; use directly inspected `dispatch` or a POSIX/WSL workflow there.
- `submit` compares the manifest SHA-256 digest in constant time, parses the complete UTF-8/JSON manifest with byte-level checks and duplicate-key rejection, compares all bindings against the supplied approved values, verifies task containment and hashes, then dispatches the parsed task objects through the same queue path as `dispatch`. `--dry-run` performs the same validation without loading config or touching the queue and prints `send_args` with the approved `batch_id`, `worker`, ordered `tasks`, and `channel`. Forward that object unchanged as the arguments to `bridge_batch_send`. The legacy `verified` and `tasks` fields are also emitted from the same projection. Confirm the trusted MCP server and actual queue identity separately. Manifest approval checks a local config path, and the MCP tool accepts ordinary task arguments without enforcing the local approval. Any validation failure exits with status 2 before queue mutation or file deletion.
- Files are never deleted automatically. Remove the work directory manually only after confirmed success or explicit abandonment; never regenerate payloads under the same `batch_id` if originals are lost.
- Direct `dispatch` remains available when you do not need a manifest: omit `--task` or pass `--task -` to read one task JSON from stdin (piping does not retain the payload for retry), or repeat `--task FILE` up to six times in submission order.
- `--channel` defaults to `auto`, as does MCP `bridge_batch_send`.
- After an uncertain response, never regenerate task payloads for the same `batch_id`: replay the exact original command/manifest with the same `config`, `worker`, `channel`, and `batch_id` so the server verifies `submission_hash`. Changed inputs fail with a conflict. Pass `--channel events` when retrying a batch submitted under the previous CLI default of `events`.

### `status`

Inspect task states, progress, results, and notification delivery attempts. Like MCP `bridge_batch_status`, `status` is a write operation that also requeues expired claims globally and clears their `progress`:

```sh
"$cli" --config "$config" status review-round-1 --wait 120
```

- `--wait SECONDS` polls until every task in the batch reaches `completed`, `unverified`, or `blocked`, or the timeout expires and returns the latest snapshot. `0` returns immediately and negative values are rejected.

### `dispatcher` and `worker`

- `babojubus [--config PATH] dispatcher`: runs the local dispatcher MCP server on stdio.
- `babojubus [--config PATH] worker [--host 127.0.0.1] [--port 8731] [--oauth]`: runs the worker Streamable HTTP MCP server on `<host>:<port>/mcp`. The default host is loopback. A non-loopback `--host` (for example `0.0.0.0` when a reverse proxy runs on another host or in a container network) requires `--oauth`; the worker still speaks plain HTTP, so terminate TLS in the proxy and restrict who can reach the port.

## MCP tools

Both MCP servers expose server-level `InitializeResult.instructions`, parameter-level JSON Schema descriptions (including `Task` and `Result` fields), and `ToolAnnotations` so connected clients receive workflow rules and side-effect hints automatically on connect.

MCP database operations run off the async event loop. `bridge_get_task` uses a read-only SQLite transaction. `bridge_batch_status` uses a write transaction to expire claims.

### Dispatcher (`babojubus dispatcher`, stdio)

| Tool | Purpose |
| --- | --- |
| `bridge_batch_send` | Register 1–6 ordered, authorized snapshot reviews for a worker and request notification (`channel` defaults to `auto`). Screen before sending; dispatch approval does not authorize independent GitHub access, and this does not restrict independent worker permissions. Reuse `batch_id` on identical retry. |
| `bridge_ring_doorbell` | Manually re-notify a worker that has active tasks in a batch without creating work. Reuse `request_id` on identical retry. |
| `bridge_add_instruction` | Append an authorized in-scope follow-up instruction to an active task, increment its `revision`, and request automatic notification. It is not an access grant; artifacts, `allowed_paths`, and approved external-access scope are unchanged, updates cannot expand access or approve a repository, commit, or path, and expanded scope requires a new batch. Shares the `request_id` change namespace with `bridge_reassign_task`. |
| `bridge_reassign_task` | Cancel an active task's current claim, increment its `revision`, move it to a different worker's queue, and notify affected workers. The destination worker must be separately approved for the original task materials, updates, and any approved external-access scope; revocation cannot recall prior disclosures. Shares the `request_id` change namespace with `bridge_add_instruction`. |
| `bridge_batch_status` | Return task states, claims, progress, results, and notification attempts for a batch. Also requeues expired claims globally and clears their progress (`readOnlyHint=False`). |

### Worker (`babojubus worker`, Streamable HTTP)

| Tool | Purpose |
| --- | --- |
| `bridge_claim_tasks` | Lease up to 6 queued tasks (optionally filtered by `batch_id`), subject to the 6-active-lease cap per worker. Non-idempotent: repeating a lost response can claim additional tasks. |
| `bridge_get_task` | Read a live claim's original instruction, ordered updates, `allowed_paths`, supplied artifacts, `revision`, and lease expiry without renewing the lease (`readOnlyHint=True`). Missing artifacts are not permission to fetch them; independent GitHub access requires separate owner approval at exact repository, commit SHAs, and paths. |
| `bridge_report_progress` | Replace progress text and renew the live claim lease by `lease_seconds`. Compare the returned `revision` against the reviewed revision. |
| `bridge_submit_result` | Submit `completed`, `unverified`, or `blocked` for the reviewed `revision` (`body` up to 100,000 chars). Report run start, answer, sources used, conflicts or limits, and evidence verification separately in `body`. Identical `(claim_token, revision, result)` replays are idempotent. |

## Task states and notification channels

Tasks move from `queued` to `claimed`, then to `completed`, `unverified`, or `blocked`. Expired claims return to `queued` automatically. All three terminal outcomes release lease capacity immediately and are immutable. A fresh review requires a new authorized batch. Read `result.body` for every terminal result.

### Result validation

The queue considers the metadata a complete match when `model` and `effort` equal the request and `run_reference` is present. The worker must independently verify the actual execution settings and that the reference identifies a completed run. The server checks the reported values for consistency. It cannot verify them against runtime records.

| Outcome | Required report | Metadata accepted for a new submission |
| --- | --- | --- |
| `completed` | Substantive answer with independently verified matching execution evidence. | Complete match only. |
| `unverified` | Substantive answer with missing, partial, or mismatched execution evidence. This includes answers that find no defects or identify a design blocker. | Missing, partial, or mismatched metadata. A complete match is rejected. |
| `blocked` | Unable to produce the requested answer. Include the blocker and any partial findings. | Any schema-valid combination, including a complete match. |

Explain missing or mismatched evidence in `body`. Omit unknown or unverifiable fields. If the actual model differs and is unsupported by the schema, omit `model` and explain the mismatch in `body`. The requested settings, task ID, and claim token cannot serve as execution evidence.

For a shape-valid submission, the queue checks the worker and claim token, then the revision. If a result is already stored, identical canonical JSON returns the original receipt even after the lease would have expired. Omitted metadata and explicit `null` are equivalent. A different result conflicts before the queue checks evidence. Evidence validation applies to new submissions only.

### Notification channels

| Channel | Behavior | `disabled` detail (zero attempts) |
| --- | --- | --- |
| `auto` | Use Dot Mail via SMTP when configured for the worker, otherwise use MCP Events. No failover after an attempt. | `SMTP is not configured for this worker and no MCP Events subscription is active.` |
| `smtp` | Use Dot Mail via SMTP only. | `SMTP notification is disabled.` |
| `events` | Use active MCP Events subscriptions only. | `No active MCP Events subscription.` |
| `none` | Suppress this notice and queue the tasks. | `Notification suppressed by channel=none.` |

SMTP is configured for a worker when global `smtp`, `dot_email`, and `owner_email` are present. A missing sender mapping or a missing or empty password records one failed `smtp` attempt, with zero SMTP connections and no MCP Events failover.

`bridge_add_instruction` and `bridge_reassign_task` use `auto` for each recipient, independent of the original batch channel. A reassignment can route the new assignment and a live former claimant's revocation through different transports.

A pending notice validates its worker against the current configuration before moving to `sending`, including with `channel=none`. If the assignee or a former claimant was removed, repair the configuration and replay the same change ID and arguments. The task change and original notice IDs are already committed. Replay returns stored receipts in order and routes any pending notices.

MCP Events admits up to eight active webhook subscriptions per worker, independently of the six-lease cap. Active subscriptions can renew or rotate keys at the limit. Legacy rows above the limit remain valid and may renew or be removed. Unsubscribe revokes both the active subscription and all its pending verifications. A superseded verification returns JSON-RPC `-32602` with the original request ID. Verification transport and challenge failures use `-32015`.

Each callback gets one five-second monotonic budget across DNS, address fallback, TLS, HTTP headers, and any challenge read (up to 4,096 bytes). Synchronous system DNS has no portable per-call timeout. DNS elapsed time counts against the budget, and an expired lookup prevents any connection attempt. Timed-out verification returns reason `timeout`; a timed-out delivery records a retryable `uncertain` attempt. Delivery processes subscriptions in groups of eight in expiry and ID order. A receipt uses the highest outcome across all attempts and recipients: `accepted`, then `uncertain`, then `failed`.

The queue commits before notification delivery. Tasks remain queued when a notice fails, is uncertain, or is disabled, including with `channel=none`.

## Troubleshooting

- **Notification remains in `sending`.** Delivery was claimed and may have been interrupted. Check your webhook or mail server logs before calling `bridge_ring_doorbell` with a new `request_id`.
- **Task finishes as `unverified`.** Read `result.body` for the answer and the worker's explanation of missing or mismatched execution evidence.
- **Task finishes as `blocked` and includes review findings.** Read `result.body` for the available findings. Legacy `blocked` results may contain full answers because older workers used that state when they lacked matching execution evidence.
- **`bridge_submit_result` rejects the evidence for `completed` or `unverified`.** Use `completed` for an answer with independently verified matching evidence. If you produced an answer with incomplete or mismatched evidence, use `unverified`, omit unverifiable fields, and explain the gap in `body`.
- **`bridge_submit_result` fails with `Task revision changed`.** A follow-up instruction was added via `bridge_add_instruction`. Call `bridge_get_task` to read the latest `updates` and `revision`, then resubmit with the new revision number.
- **`bridge_claim_tasks` returns `[]` even though tasks are queued.** The worker already holds 6 active, unexpired leases across all batches. Submit results or wait for leases to expire before claiming more.
- **OAuth token rejected (`401`).** Verify the token uses `RS256`, `iss` matches `oauth.issuer`, `aud` matches `oauth.resource_url`, `scope` includes `oauth.scope`, `exp` is valid, and `sub` matches a worker's `oauth_subject`.
- **Reverse proxy or tunnel returns `421` / invalid `Host` error.** DNS rebinding protection only allows `127.0.0.1:<port>`, `localhost:<port>`, a specific non-wildcard `--host` as `<host>:<port>`, and the host from `oauth.resource_url`. Ensure your proxy or tunnel forwards one of those `Host` headers.
- **SMTP notification fails with `No SMTP credential is configured`.** Confirm the environment variable named in `smtp.password_env_by_sender` is set and non-empty in the process that runs `dispatch` or `dispatcher` (for stdio MCP, set it in the client's `env` block).

## Rolling upgrade

Upgrade status readers, the CLI and dispatcher (reconnect stdio sessions), and the installed agent skills before enabling `unverified` writes. Older CLI versions can display the state but may wait until timeout because they recognize only `completed` and `blocked` as terminal. Then restart `babojubus worker` after active leases are settled, refresh the ChatGPT MCP plugin to load the updated tool metadata, and have the owner explicitly update saved Dot custom instructions and separate automation handoffs only when requested. Use a nonsensitive snapshot-only smoke test; test pinned GitHub access only with separate owner approval using non-sensitive material. Existing queued or claimed tasks do not gain retroactive external-access approval, and mixed older versions or uncertain rollout state default to supplied snapshots. Review already queued sensitive work separately.

SQLite needs no migration or backfill. Existing results, including legacy `blocked` rows, retain their stored state and result JSON. Configuration, wire format, and previous results require no migration. During rollout, read the body of any `blocked` result for the available findings.
