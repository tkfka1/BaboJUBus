# Architecture, Security, and Development

This document describes BaboJUBus's internal architecture, data boundaries, security controls, repository layout, and test suite.

## System overview

BaboJUBus runs two separate processes backed by one shared local SQLite database:

```text
Local coding agent / shell
   │ (MCP stdio or CLI)
   ▼
Dispatcher ──► SQLite queue ◄───────────── Worker (Streamable HTTP, loopback by default)
   │                                       ▲
   │ (Dot Mail SMTP / MCP Events webhook)  │ (HTTPS reverse proxy or tunnel + OAuth 2.1)
   ▼                                       │
ChatGPT Dot ───────────────────────────────┘
```

- **Dispatcher** (`babojubus dispatcher` or `dispatch`/`status` CLI) writes batches, follow-up instructions, and reassignments to SQLite, then delivers doorbell notifications.
- **Worker** (`babojubus worker`) exposes authenticated claim, retrieval, lease/progress, and result tools plus draft MCP Events endpoints (`events/list`, `events/subscribe`, `events/unsubscribe`) over Streamable HTTP.
- Both MCP servers publish protocol-level `InitializeResult.instructions`, parameter and model (`Task`/`Result`) schema descriptions, and `ToolAnnotations` (no MCP `prompts` or `resources` in v0.1).
- Both processes share SQLite. `BEGIN IMMEDIATE` serializes claims, lease expirations, and notification reservations across connections.

The CLI composes one `_Store` and clock per invocation and passes both to `Queue` and `EventSubscriptions`. The worker server receives those modules for task tools and authenticated event requests. The dispatcher commands also construct a `Doorbell` with the same store, clock, and subscriptions, then inject it into `Dispatcher`. The two processes open the same database file independently.

`_Store` owns connection setup and transaction mode. Read operations such as `Queue.get_task`, subscription discovery, and per-attempt recipient preparation use `PRAGMA query_only = ON` and a deferred read transaction that establishes its snapshot before sampling time. `Queue.status` uses a write transaction because it expires claims across batches. Async paths offload whole synchronous database operations to threads. Each connection opens, executes, commits or rolls back, and closes on one thread. The MCP adapters resolve authenticated identity before offloading queue calls. Startup schema setup remains synchronous.

## Queue, lease, and revision model

- `Queue` opens each transaction and reads the clock once inside it. The private `_Claims` implementation applies task transitions using that connection and timestamp. The same transaction commits the task mutation, its change history, and any notification reservations. On live reassignment, `new_assignment` is reserved before `revoked`.
- **Idempotent batches and requests:**
  - `enqueue` hashes `(worker, payloads, channel)` into `batches.submission_hash`. Repeating the same `batch_id` with identical inputs replays the existing notification; reusing it with different inputs raises an error.
  - `ring`, `add_instruction`, and `reassign_task` key off `request_id` so retries return the existing delivery state without duplicating mutations or notifications (`add_instruction` and `reassign_task` share the `changes.request_id` namespace).
- **Claims and leases:**
  - Each worker can hold at most 6 active (`state = 'claimed'` and `lease_until > now`) leases across all batches combined.
  - Claiming assigns a random 24-byte URL-safe `claim_token` and sets `lease_until = now + lease_seconds`.
  - At the lease deadline, `claim` requeues expired leases for its worker and `status` does so across all workers and batches. Expiry clears the token, deadline, and progress and retains `claimed_at`.
  - `bridge_report_progress` sets `lease_until` to the current time plus `lease_seconds` for a valid live claim.
- **Revisions and reassignment:**
  - `bridge_add_instruction` appends to `changes` and increments `tasks.revision`. `bridge_submit_result` requires an exact revision match so workers cannot silently ignore mid-flight updates.
  - `bridge_reassign_task` clears the token, deadline, progress, and `claimed_at`, requeues the task under the new worker, increments `revision`, and schedules notices for the new worker and any live former claimant.
- **Terminal task outcomes:**
  - `queue.py` defines `TerminalOutcome` (`completed`, `unverified`, `blocked`) and derives `TERMINAL_STATES` from it. Claim replay and dispatcher wait polling share that set. New rings, instructions, and reassignments require an active (`queued` or `claimed`) task.
  - A new result atomically writes the terminal state and canonical result JSON and clears `lease_until`, releasing capacity immediately. The worker, token, revision, and stored result support identical replay after the lease deadline. Ownership and revision checks precede replay and conflict checks, which precede evidence checks. Terminal results are immutable and receive no automatic retries.
  - SQLite stores `tasks.state` as unconstrained `TEXT`. Adding `unverified` requires no migration or rewrite. Status decodes historical result JSON directly, including legacy `blocked` results with full answers.
- **Notification state machine:**
  - Notification outcomes describe transport delivery separately from task outcomes. An `accepted` notice records a transport acknowledgment.
  - Notifications transition `pending` → `sending` → `accepted` / `failed` / `uncertain` / `disabled`. Each transport attempt is recorded in `deliveries`.
  - At claim time, `auto` selects Dot Mail via SMTP if global SMTP settings and both recipient email fields are present. Otherwise it checks the recipient's active MCP Events subscriptions. Each recipient's notice is routed independently.
  - Each notification uses a single channel with no cross-channel failover after an attempt. SMTP makes one attempt. MCP Events can retry on the same channel for each subscription.
  - Replay preserves the stored channel. Claiming a pending notice validates its worker against the current configuration before changing its state, then uses that worker for routing. A missing worker leaves the notice pending with no attempts. Restoring the worker and replaying the same change ID and arguments routes pending notices in their original order. A `sending` or terminal notice returns its stored receipt without consulting worker configuration.
  - `Dispatcher` hands committed notification IDs to `Doorbell.deliver`. Doorbell commits each attempt before transport I/O and records its outcome afterward in a separate transaction. It also commits the notification's final receipt. An interrupted delivery can leave a durable `sending` receipt.
  - `EventSubscriptions` owns concurrent fan-out and refreshes the live URL and keys before each attempt. It processes active subscriptions in `expires_at, id` order in concurrent groups of up to eight. It passes a prepared webhook post to Doorbell for durable execution and cancels and awaits siblings if an unexpected error interrupts a group. The receipt prefers `accepted` over `uncertain` over `failed`. Equal outcomes keep the latest attempt for a subscription and the first subscription in discovery order.

## Data boundaries

- **Local packaging boundary (`prepare`):** `prepare_tasks` pins one worktree root and one commit pair for up to six ordered specs with object replacements disabled. It checks each task's exact literal paths against both commit trees and caches only immutable blob text by object ID. Only regular blobs may be included. It validates add, delete, and modify records from the same invocation that produces the patch, then reads the selected head blobs by object ID. Unchanged selected content comes from the head commit and deleted files appear only in the diff. `.dot-bridge/diff.patch` begins with resolved commit SHAs and the preamble counts toward the artifact budget. The UTF-8 instruction comes from `--instruction-file` and is validated after trimming (1–16,000 characters). Explicit UTF-8 attachments may be uncommitted. In a batch spec, relative instruction and attachment sources are relative to the spec file's directory. The CLI publishes numbered files in a fresh private workspace after all tasks validate. All `allowed_paths` must be normalized relative POSIX paths without `..`, backslashes, or control characters. This packaging step does not configure worker permissions, verify what tools the worker uses, enforce, audit, or screen independent reads, or include untracked/ignored working-tree files unless explicitly attached. `allowed_paths` is a payload allowlist, not a permission boundary or sandbox. Independent Git, connector, or filesystem access that Dot or its subagents may have in their own environment is neither granted nor restricted by BaboJUBus, and the bridge verifies neither repository identity nor access approval nor fetched content. Policy starts from supplied snapshots and permits connected GitHub only for separately owner-authorized, necessary read-only checks at exact approved repository, commit SHAs, and minimal paths, falling back to supplied artifacts when approval, identity, pinning, or access is uncertain.
- **Approved submission.** The manifest module returns verified local bindings with the ordered task values it parsed from the hashed bytes. CLI dispatch uses that pair directly. Dry-run projects the same delivery arguments into `send_args` for forwarding to the MCP tool. The operator confirms the actual queue separately.
- **Worker configuration.** OAuth startup and doctor derive eligibility from the same worker records. Doorbell and doctor share case-normalized SMTP account lookup and local credential presence rules. Doctor chooses check statuses and renders a redacted report without opening the queue.
- **Storage boundary:** `_Store` creates the database parent directory with mode `0700` and the SQLite file with mode `0600`. It stores batches, task payloads/artifacts, claims, revisions, delivery attempts, and MCP Events webhook subscriptions (including signing secrets).
- **Bridge notification and retrieval boundary:**
  - Outbound notices sent by the bridge (MCP Events webhooks and SMTP messages) contain only metadata (`batch_id`, `kind`, and optional `task_id`), never code, diffs, or task instructions; keep IDs non-sensitive. These delivery controls apply to the bridge only, not to SQLite, local copies of task JSON, or independent integrations.
  - The bridge returns task payloads and artifacts only over the authenticated `/mcp` endpoint to the worker holding a live `claim_token`. This controls payload retrieval only; `allowed_paths` is a payload allowlist for artifact keys, not a permission boundary, and independent reads are outside the bridge.

## Security controls

- **Worker transport hardening:**
  - Binds to `127.0.0.1` by default (`stateless_http=True`, `json_response=True`). `--host` selects another bind address only in OAuth mode; bearer mode refuses non-loopback addresses.
  - Enables MCP SDK DNS rebinding protection (`allowed_hosts` restricted to loopback, a specific non-wildcard `--host`, and, in OAuth mode, the `resource_url` host; `allowed_origins=[]`).
  - Enforces a 1 MiB HTTP request body limit (`max_request_body_size`).
- **Authentication:**
  - Bearer mode compares tokens with `hmac.compare_digest` against unique environment-supplied tokens (`>= 32` characters).
  - OAuth mode (`--oauth`) advertises `/.well-known/oauth-protected-resource/mcp`, verifies `RS256` JWT signatures via `PyJWKClient` (`jwks_url`), requires `exp`, `iss`, `aud` (matching `resource_url`), `sub` (mapped to `oauth_subject`), and `scope`, and rejects tokens over 16 KiB.
- **MCP Events webhook security (`babojubus/_subscriptions.py` and `babojubus/_webhook.py`):**
  - Requires HTTPS callback URLs without credentials or fragments. Each callback resolves once, validates every IP address as public, and tries validated numeric destinations with the original hostname for SNI and certificate validation.
  - Uses one five-second monotonic deadline per callback for DNS, connection fallback, TLS, and HTTP I/O, including up to 4,096 bytes of challenge data. Synchronous system DNS has no portable per-call cutoff. Resolution time is charged and a late lookup prevents a connection.
  - Issues a short-lived ticket in `event_verifications` before a challenge POST. Only a still-present ticket can be consumed to finish verification and write a subscription. Unsubscribe deletes every ticket for the worker and subscription along with the active row in one transaction. Tickets contain no URL, secret, or challenge. Existing databases gain the table and indexes on startup. Same-key renewals can use the one-hour verification cache.
  - Enforces `MAX_ACTIVE_SUBSCRIPTIONS_PER_WORKER = 8` independently of lease capacity. Admission is checked when issuing a ticket and again when consuming it. Active IDs can renew at quota, including legacy rows above quota.
  - Signs every verification and delivery request with Standard Webhooks HMAC-SHA256 (`webhook-id`, `webhook-timestamp`, `webhook-signature`, `X-MCP-Subscription-Id`).
  - Supports 24-hour maximum subscription TTLs, a 5-minute dual-key rotation window when secrets rotate, and up to 3 delivery attempts with exponential backoff on retryable failures (`408`, `429`, `5xx`, or network errors).
- **Execution evidence and attestation:**
  - `completed` reports a substantive answer with independently verified matching execution evidence. `Queue.submit` checks that the reported model and effort match the request and that a run reference is present. `unverified` reports a substantive answer with missing, partial, or mismatched evidence, and the queue rejects a complete match for this outcome. `blocked` reports an inability to answer and accepts any schema-valid metadata.
  - For all three outcomes, execution metadata is a worker claim. The queue cannot verify the actual model, effort, or completed run. Independent verification relies on Dot or the connected runtime's records. Review reports distinguish supplied-snapshot findings, any separately approved external reads, conflicts or limits, and execution evidence; the bridge validates only the schema and consistency of the reported fields.

## Repository layout

| Path | Responsibility |
| --- | --- |
| `babojubus/__main__.py` | CLI entry point and composition of the shared store, clock, queue, subscriptions, and dispatcher. |
| `babojubus/config.py` | Pydantic config validation (`Config`, `Worker`, `OAuth`, `Smtp`) and bearer token loading. |
| `babojubus/prepare.py` | Scoped Git snapshot, diff generation (`.dot-bridge/diff.patch`), and local artifact packaging. |
| `babojubus/manifest.py` | Private work-directory manifest creation and approved-submission validation (digest, bindings, permissions, paths, payload hashes). |
| `babojubus/queue.py` | Task/result schemas, transaction-scoped claim transitions, and atomic notification reservation. |
| `babojubus/dispatcher.py` | Coordinates queue mutations with doorbell delivery and `status --wait` polling. |
| `babojubus/doorbell.py` | `deliver(id)` owns notification replay, routing, durable attempts, and SMTP delivery. |
| `babojubus/mcp_events.py` | Authenticated MCP Events request adapter for catalog, subscribe, unsubscribe, and initialize/discover capability advertisement, wrapped inside the MCP SDK 2.3.0 streamable HTTP route. |
| `babojubus/_subscriptions.py` | Subscription storage, verification, expiry, key rotation, fan-out, and retry policy. |
| `babojubus/_webhook.py` | HTTPS destination validation, DNS pinning, signing, and outcomes for individual webhook posts. |
| `babojubus/auth_server.py` | Built-in OAuth 2.1 authorization server provider: clients, pending requests, single-use codes, grants, hashed rotating tokens, owner sessions. |
| `babojubus/web.py` | Owner web console: sign-in, OAuth consent, batch overview, connection management. |
| `babojubus/hub.py` | Hub node API (`/node/v1`): node token authentication, per-node batch ownership, long-poll status. |
| `babojubus/remote.py` | Node-side `RemoteDispatcher` with the same surface as `Dispatcher`, used when the config has `hub`. |
| `babojubus/server.py` | `MCPServer` dispatcher server, `EventsMCPServer` worker server, MCP `instructions`/annotations/schemas, bearer and OAuth verifiers. |
| `babojubus/_storage.py` | Schema, connection lifetime, and read/write transaction modes for SQLite (default) and PostgreSQL (`postgresql://` URL: advisory write lock, read-only snapshots, small connection pool). |
| `babojubus/_notifications.py` | Reservation, replay checks, and status projection within the caller's transaction. |
| `babojubus/_delivery.py` | Shared delivery data types (`Notice`, `Outcome`, `EventOutcome`). |
| `babojubus/_identity.py` | Shared authenticated worker-subject lookup and rejection for HTTP event and MCP tool surfaces. |
| `babojubus/_encoding.py` | Canonical JSON encoding for fingerprints, subscription IDs, and webhook signatures. |
| `skills/ask-babo/` | Explicit help and read-only diagnosis using local checks. |
| `skills/babojubus/` | Self-contained operational agent skill bundle (`SKILL.md` and `references/`) teaching local coding agents the `prepare` → dispatch → status workflow. |
| `skills/setup-babojubus/` | Self-contained setup agent skill bundle (`SKILL.md` and `references/`) covering installation, OAuth/HTTPS connection, notifications, layered verification, services, upgrades, migration, and removal. |
| `tests/` | Unit and integration tests covering bridge HTTP/stdio flows, MCP guidance/schemas, claims, dispatcher, doorbell, and MCP Events. |

## Development and tests

Run the full test suite from the repository root:

```sh
.venv/bin/python -B -m unittest discover -s tests -v
```
