# hermes-sidecar

> Personal project released under the [GNU GPL v3](LICENSE). Copyright (C) 2026 Maxence Mottard.

Lightweight Rust API that runs next to a self-hosted [Hermes Agent](https://hermes-agent.nousresearch.com) instance and adds custom endpoints to it.

Hermes plugins can add tools, hooks and commands to the agent, but not HTTP routes to its API server. This sidecar fills that gap: clients call it with the same API key as Hermes, and it talks to Hermes over the internal Docker network.

```
App ──HTTPS──▶ reverse proxy ──▶ sidecar (:8080) ──HTTP, internal network──▶ Hermes (:8642)
```

## Authentication

Every route except `/health` requires `Authorization: Bearer <API_SERVER_KEY>`, the same key Hermes uses. The sidecar reads it from its environment (point both services at the same `.env`) and compares it in constant time. It does not ask Hermes to validate the key: Hermes `GET /health` answers without checking it.

## Configuration

Every setting comes from the environment, and nothing specific to an installation is in the code. [`.env.example`](.env.example) lists them all: copy it to `.env` for a local run (`mise run run` loads it), pass that file to Docker with `--env-file`, or paste the same variables in your platform's settings (Dokploy: the application's Environment tab).

| Variable | Required | Default | Description |
|---|---|---|---|
| `API_SERVER_KEY` | yes | | Key shared with Hermes. The sidecar refuses to start without it. |
| `HERMES_URL` | yes | | Hermes base URL on the internal network, e.g. `http://hermes:8642`. |
| `DATABASE_PATH` | yes | | Absolute path of the sidecar's SQLite file, created on first start, e.g. `/data/sidecar.db`. Put it on a volume. See [Database](#database). |
| `BIND_ADDR` | no | `0.0.0.0:8080` | Listen address. |
| `HERMES_MEDIA_DIR` | no | | Hermes `native-inputs` folder, mounted read-only, that `GET /media/{sha256}` reads. Must be absolute. Unset, the route answers `503`. See [Images](#images). |
| `HERMES_FILES_DIR` | no | | Root folder that `GET /files/{*path}` serves, mounted read-only. Must be absolute. Unset, the route answers `503`. See [Files](#files). |
| `APNS_KEY_PATH` | no | | Absolute path of the APNs signing key (`.p8`), mounted read-only. With the three below, turns push notifications on. See [Push notifications](#push-notifications). |
| `APNS_KEY_ID` | no | | Id of that key, from the Apple Developer portal. |
| `APNS_TEAM_ID` | no | | Apple Developer team id. |
| `APNS_TOPIC` | no | | The app's bundle id. |
| `API_DOCS_ENABLED` | no | `false` | Serves the OpenAPI spec and the Scalar docs (`true`/`false`, `1`/`0`, `yes`/`no`, `on`/`off`). Any other value stops startup. |
| `RUST_LOG` | no | `info` | Log filter. |

## Endpoints

| Method | Path | Auth | Description |
|---|---|---|---|
| `GET` | `/health` | no | Liveness probe. Does not call Hermes. |
| `GET` | `/status` | yes | Checks the key and that Hermes is reachable. `502` if Hermes is down. |
| `GET` | `/media/{sha256}` | yes | Image a client attached to a message. See [Images](#images). |
| `GET` | `/files/{*path}` | yes | Downloads a file from the configured files directory. See [Files](#files). |
| `GET` | `/sessions` | yes | Lists Hermes sessions, with `limit` and `offset`. See [Sessions](#sessions). |
| `POST` | `/sessions` | yes | Creates a Hermes session from `{"model", "provider"}` (both optional). |
| `GET` | `/sessions/{id}` | yes | One Hermes session. |
| `PATCH` | `/sessions/{id}` | yes | Renames a Hermes session from `{"title"}`. |
| `DELETE` | `/sessions/{id}` | yes | Deletes a Hermes session and takes it out of its project. |
| `POST` | `/sessions/{id}/fork` | yes | Forks a Hermes session. The fork takes the original's place in its project. |
| `POST` | `/sessions/{id}/chat/stream` | yes | Relays an agent turn from Hermes. Decoupled from the client. See [Chat streams](#chat-streams). |
| `GET` | `/sessions/{id}/stream/status` | yes | Active stream status for a conversation. See [Chat streams](#chat-streams). |
| `GET` | `/sessions/{id}/stream` | yes | Attaches to an ongoing stream, replaying buffered events. See [Chat streams](#chat-streams). |
| `POST` | `/sessions/{id}/approval` | yes | Answers the Approval a turn waits for, from `{"request_id", "choice"}`. See [Approvals](#approvals). |
| `POST` | `/sessions/{id}/stop` | yes | Interrupts the active turn; its pending Approvals end as `interrupted`. See [Approvals](#approvals). |
| `GET` | `/projects` | yes | Every project, sorted by name ignoring case. See [Projects](#projects). |
| `POST` | `/projects` | yes | Creates a project from `{"name"}`. `201`. |
| `GET` | `/projects/{id}` | yes | One project. |
| `PATCH` | `/projects/{id}` | yes | Renames a project from `{"name"}`. |
| `DELETE` | `/projects/{id}` | yes | Deletes a project and its links. `204`. |
| `POST` | `/projects/{id}/repositories` | yes | Attaches a repository from `{"url"}`. `201`, `{id, name, url}`. |
| `DELETE` | `/projects/{id}/repositories/{repository_id}` | yes | Detaches a repository. `204`. |
| `PUT` | `/projects/{id}/conversations/{conversation_id}` | yes | Puts a conversation in a project, moving it from another one. `204`. |
| `DELETE` | `/projects/{id}/conversations/{conversation_id}` | yes | Takes a conversation out of a project. `204`. |
| `PUT` | `/devices/{token}` | yes | Registers a device for push notifications from `{"platform", "environment"}`. `204`. See [Push notifications](#push-notifications). |
| `DELETE` | `/devices/{token}` | yes | Unregisters a device, also when unknown. `204`. |
| `GET` | `/scheduled-tasks` | yes | The recurring Scheduled Tasks, each with its Runs. `503` without push notifications. See [Recurring Scheduled Tasks](#recurring-scheduled-tasks). |
| `PATCH` | `/scheduled-tasks/{id}` | yes | Changes a recurring task from `{"name", "prompt", "schedule"}` (any subset). `422 scheduled_task_rejected` with Hermes's message when it refuses. |
| `POST` | `/scheduled-tasks/{id}/pause` | yes | Pauses a recurring task. |
| `POST` | `/scheduled-tasks/{id}/resume` | yes | Resumes a paused task. |
| `DELETE` | `/scheduled-tasks/{id}` | yes | Deletes a recurring task and its Runs. `{runs_deleted, runs_not_deleted}`. |
| `GET` | `/openapi.json` | no | OpenAPI spec. Only when `API_DOCS_ENABLED=true`. |
| `GET` | `/docs` | no | [Scalar](https://scalar.com) API reference. Only when `API_DOCS_ENABLED=true`. |

Behind the reverse proxy the sidecar is served under a path prefix (for example `https://hermes-api.example.test/sidecar/status`); the proxy strips the prefix, so routes here have none.

Errors are JSON: `{"error": {"code": "...", "message": "..."}}`. A request body that is not the expected JSON is answered with `invalid_body` (`400` for malformed JSON, `415` without `Content-Type: application/json`, `422` for a missing or mistyped field), and a database failure with `500 database_error`.

## Images

Hermes does not return the images clients send. It stores each one as `<native-inputs>/<sha256>/<name>`, the folder name being the SHA-256 of the file, and keeps only the line `[Image attached at: <path>]` in the message text. Its API server has no route that returns the file (the dashboard has `GET /api/media`, but behind its own session token).

`GET /media/{sha256}` fills that gap. The client takes the folder name from the `[Image attached at: …]` path and gets the image back:

- Only PNG, JPEG, GIF and WebP files are served (no SVG), up to 25 MiB, with their `Content-Type` and `X-Content-Type-Options: nosniff`.
- The sidecar hashes the file before sending it. A file whose bytes no longer match its folder name is a `404`, like a missing one.
- Symlinks are ignored, both for the folder and the file.
- `ETag` is the quoted digest and `Cache-Control` is `private, max-age=31536000, immutable`, since the bytes of a digest never change. `If-None-Match` gets a `304` while the image still exists.
- Hermes deletes media it no longer needs, so an old image can become a `404`.

The sidecar reads the files from the Hermes data volume:

- Mount only `cache/documents/native-inputs` (volume `subpath`, Docker 26+), read-only, so the sidecar does not see the rest of the Hermes data (`.env`, `auth.json`).
- Run the sidecar as the Hermes user (`10000:10000` in the official image): the files are `0600`.
- Set `HERMES_MEDIA_DIR` to the mount point.

## Files

`GET /files/{*path}` (or `GET /files?path=...`) allows clients to download files created by the agent or stored in the workspace directory.

- Path resolution is strictly confined to `HERMES_FILES_DIR`. Any attempt to escape via path traversal (`..`, `.`, root prefixes) is rejected with `400 invalid_file_path`.
- Symlinks pointing outside the configured directory are rejected and return `404 file_not_found`.
- If the requested path begins with the configured root path (e.g. `/opt/data/projects/...`), the prefix is automatically stripped so that both relative paths and workspace-prefixed paths resolve identically.
- Only regular files are served (directories return `404 file_not_found`). Files up to 100 MiB are supported.
- Answers with the appropriate `Content-Type` for common formats (Markdown, text, JSON, YAML, PDF, images, source code, archives) or `application/octet-stream`, `Content-Disposition: attachment; filename="..."`, and `X-Content-Type-Options: nosniff`.
- Unset `HERMES_FILES_DIR` turns the route off: it answers `503 files_not_configured`.

To make files downloadable:
- Mount the workspace/projects volume (for example `/opt/data/projects`) read-only into the sidecar container.
- Set `HERMES_FILES_DIR` to the container mount point.

## Sessions

The session lifecycle goes through the sidecar, so clients never need to reach Hermes (`:8642`) directly. Each route calls the matching Hermes route (`/api/sessions…`) and answers with Hermes's status and JSON body as is; the sidecar only adds the side effects on [projects](#conversations).

- `GET /sessions` forwards `limit` and `offset` (non-negative integers, both optional) and no other parameter. A value that is not a non-negative integer is `400 invalid_request`.
- `POST /sessions` forwards `model` and `provider`; a field left out is not sent, so Hermes uses its default. Send `{}` for both defaults.
- `PATCH /sessions/{id}` forwards `{"title": "..."}`. A missing or non-string `title` is `422 invalid_body`.
- `DELETE /sessions/{id}` takes the session out of its project once Hermes has deleted it, and also when Hermes answers `404` (the session was already gone), so it does not stay referenced. Any other Hermes failure keeps the link.
- `POST /sessions/{id}/fork` forwards its body, if any, as is (it must be a JSON object). The new id is read from `session.id`, or else `id`, in Hermes's answer. If the original was in a project, the fork goes into that project and the original leaves it. Without a usable new id, projects are left unchanged.

Errors:

- `422 invalid_conversation_id` for an id that is not 1 to 255 printable ASCII characters, without spaces or `/`, or is `.` or `..`.
- `404 session_not_found` when Hermes has no session with this id.
- `400 invalid_request` when Hermes rejects the request (`400` or `422`), or the fork body is not a JSON object; `400`/`415`/`422 invalid_body` for a create or rename body that is not the expected JSON.
- `502 hermes_unavailable` when Hermes is unreachable, fails, or answers with something that is not JSON.
- `500 database_error` when Hermes succeeded but the project could not be updated: the Hermes change is not rolled back.

## Chat streams

When a client initiates an agent turn directly through Hermes `POST /api/sessions/{id}/chat/stream`, Hermes interrupts and cancels the turn if the client HTTP connection drops (such as when iOS backgrounds the app or switches networks).

`POST /sessions/{id}/chat/stream` proxies the request to Hermes and decouples the connection:

- Accepts `{"message": ...}` (same schema as Hermes).
- Runs in a background task that reads Hermes's SSE stream to completion, even if the client disconnects mid-stream.
- Buffers events of the ongoing turn in memory and streams them back to the caller as Server-Sent Events (`run.started`, `assistant.delta`, `tool.*`, `assistant.completed`, `run.*`, `done`, and the sidecar's own `approval.resolved`, see [Approvals](#approvals)).
- Returns `404 session_not_found` if the session does not exist, `400 invalid_request` if the body is invalid, and `502 hermes_unavailable` if Hermes cannot be reached. Multiple turns in the same session are queued and relayed in order.

`GET /sessions/{id}/stream/status` checks whether an agent turn is currently running for this conversation:
- Returns `{"is_active": bool, "message_id": string | null, "started_at": string | null, "pending_approval": object | null}`. `pending_approval` is the Approval the turn waits for (see [Approvals](#approvals)), `null` when it waits for none; a client that ignores it is not affected.

`GET /sessions/{id}/stream` allows a client to attach to an ongoing turn (e.g. on reconnection or from another device):
- If active, returns `200 OK` (`text/event-stream`), replays buffered events in order (or events after `Last-Event-ID` if provided), and continues streaming live events until `done`.
- If no stream is active, returns `404 stream_not_active`.

### Approvals

Hermes can park a relayed turn on a command that needs the user's consent: it sends an `approval.request` event (with its `request_id`, `command`, `description` and `choices`) and waits, 300 seconds by default. The sidecar keeps the `run_id` that every Hermes event carries, next to the `message_id` of the turn, and drops it with the turn.

- While a turn waits (an `approval.request` was relayed in it), `GET /sessions/{id}/stream/status` reads `GET /v1/runs/{run_id}` on Hermes and returns the approval of its `pending_controls` as `pending_approval`: `{"request_id", "command", "description", "choices", "timeout_s"?, "edit"?}`. A reopened conversation or a second device shows the card from it. It is `null` once the run no longer waits or the turn ended. A turn that never asks for an approval costs no call, and a Hermes that cannot answer gives `null` rather than an error. The run id and its execution generation are never sent to clients.
- `command` and `description` are redacted by Hermes and are free text (a shell command, a file path, the description of a consent prompt). The sidecar never logs them.
- The sidecar needs the canonical approval mode of Hermes (`features.run_unknown_resolution` in `GET /v1/capabilities`). It reads that once at startup and logs a warning when it is not set or cannot be read; nothing is blocked.

`POST /sessions/{id}/approval` answers the Approval of the active turn. The body is `{"request_id": string, "choice": string}`, with `choice` one of `once`, `session`, `always` and `deny`:

- The sidecar finds the run of the turn, reads the `execution_generation` of that `request_id` from `GET /v1/runs/{run_id}`, and calls Hermes `POST /v1/runs/{run_id}/approval` with `{request_id, execution_generation, choice}`. Clients never see `/v1/*`, the run id or the generation.
- The choice is forwarded without checking it against the `choices` of the Approval. Hermes refuses one it does not offer, and the refusal comes back as `422 approval_rejected` (the message holds Hermes's reason code, never the choice).
- `always` is saved by Hermes in its command allowlist and has no undo through the API: the app should confirm before sending it. `session` lasts for the session, in memory.
- Success is `200` with `{"request_id", "status": "resolved" | "already_resolved"}`; `already_resolved` means another answer won, and nothing changed.
- Errors: `404 stream_not_active` when no turn runs in the conversation; `409 approval_not_pending` when that `request_id` is not waiting any more (answered, timed out, or the turn moved on); `409 stale_generation`; `404 run_not_found`; `422 approval_rejected`; `502 hermes_unavailable` when Hermes is unreachable or fails.
- Answers to one turn are handled one at a time. Two answers at once never reach Hermes twice for the same Approval: the second finds it gone and gets `409 approval_not_pending`.
- The choice and the text of the request are never logged and never in an error body.

#### Stopping a turn

`POST /sessions/{id}/stop` (no body) interrupts the active turn, for instance when the user sends a message while an Approval waits: that turn only ends once the Approval is answered, so a queued message would stay stuck.

- The sidecar calls Hermes `POST /v1/runs/{run_id}/stop` for the run of the turn and answers `200 {"status": "stopping"}`. The turn then ends on its own stream (`done`), like any other; the app can attach to it or poll `GET /sessions/{id}/stream/status` until `is_active` is `false` before it sends the next message.
- Each Approval the turn still waits for gets an `approval.resolved` event with `resolution: "interrupted"` (see below), not `expired` or `elsewhere`. The event comes before `done`.
- Errors: `404 stream_not_active` when no turn runs in the conversation, or when Hermes answers that its run is no longer active; `404 run_not_found` when Hermes has no such run, or the turn has no run id yet (Hermes names it in its first event); `422 invalid_conversation_id`; `502 hermes_unavailable` when Hermes is unreachable or fails. After an error the turn goes on and nothing is announced as interrupted.
- Stopping does not wait for Hermes to finish the turn. That Hermes ends a turn promptly when it is stopped while parked on an Approval was read from its source, not observed on a live instance.
- The text of messages is never logged.

#### The `approval.resolved` event

Hermes sends nothing on the session stream when an Approval is resolved, whoever answered it (this sidecar, another device, the dashboard) and also when its wait runs out. The sidecar fills the gap: while a turn waits for an Approval, it reads `GET /v1/runs/{run_id}` every 2 seconds (a constant, not a setting; a turn that never asks costs no call), and when the run no longer shows the Approval it adds its own event to the turn's buffer, the same one that holds Hermes's events. A client attached live gets it at once, and an attach (`GET /sessions/{id}/stream`) replays it after its `approval.request`, with an `id` like any other event.

```
event: approval.resolved
data: {"event": "approval.resolved", "run_id": "run_abc", "request_id": "7f3c2a9e1b4d", "resolution": "allowed", "choice": "once", "message_id": "msg_01UrVhedgopyjZZmYfBHSF4c"}
```

| `resolution` | When |
|---|---|
| `allowed` | The answer went through `POST /sessions/{id}/approval` with `once`, `session` or `always` (`choice` says which). |
| `denied` | The answer went through the sidecar with `deny` (`choice` is `deny`). |
| `expired` | Nobody answered and the wait Hermes announced (`timeout_s`) is over. |
| `elsewhere` | The Approval is gone and the sidecar did not answer it: another device or the dashboard did. `choice` is absent: the run does not show whether it was allowed or denied. |
| `interrupted` | The turn was stopped through `POST /sessions/{id}/stop` while the Approval waited. `choice` is absent. It is written by the stop route itself (or by the relay if the turn ends first), before `done`, never by the watcher's read of the run. |

`message_id` is `null` until Hermes has named the message. Each Approval is announced once, but clients should handle the event idempotently, as they do the whole replayed stream. A failed read of the run is retried at the next tick and never ends the turn. The watcher stops with the turn (`done`, an error, or 30 minutes without a byte from Hermes), so an Approval resolved within one tick of the end of the turn may get no event: the stream then ends with `done`. A sidecar restart leaves nothing behind, as Hermes interrupts the run when the relay's connection drops. See [ADR 0006](docs/adr/0006-approvals-resolved-by-the-sidecar.md).

## Push notifications

When a turn relayed by `POST /sessions/{id}/chat/stream` completes, the sidecar sends a notification through the Apple Push Notification service (APNs) to every registered device, whether or not a client is still attached. It is off unless all four `APNS_*` variables are set; a partial set stops startup, and so does a key file that cannot be read or is not a P-256 key in PKCS#8 PEM.

- `PUT /devices/{token}` registers a device, or updates it: `{"platform": "ios" | "macos", "environment": "sandbox" | "production"}`. The token is the APNs device token in hex (16 to 400 characters, stored lowercase), else `422 invalid_device_token`; an unknown platform or environment is `422 invalid_body`. A build run from Xcode gets `sandbox` tokens, an ad hoc or App Store build `production` ones.
- `DELETE /devices/{token}` unregisters it, and answers `204` also for an unknown token.
- Without the `APNS_*` variables, both answer `503 push_not_configured`.
- A turn completes when Hermes sends `done` with no `error` or `run.failed` before it. A failed turn, or one whose stream breaks or ends without `done`, notifies nobody.
- The notification shows the Conversation's title and a preview of the agent's last reply, so that text goes through Apple (see `docs/adr/0005-notification-content-in-the-payload.md`): `{"aps": {"alert": {"title": "Release checklist", "body": "All 12 items are checked and the build is green…"}, "sound": "default", "thread-id": "<session_id>"}, "session_id": "<session_id>"}`. Once the turn completed and the session is free, the sidecar reads `GET /api/sessions/{id}` (title) and `GET /api/sessions/{id}/messages?order=latest&limit=10` (last reply of the agent), 5 seconds at most each.
- The preview is plain text on one line: line breaks and runs of white space become one space, heading, quote and list markers and `*` and backticks are dropped, and it is cut at 150 characters with an ellipsis (the title at 100). Whatever Hermes cannot give in time (an error, no title yet, no reply) is replaced by the generic text: title `Hermes`, body `New reply` (`New message` for a scheduled run). The payload stays far under the 4 KB APNs limit. `thread-id` groups the notifications of a Conversation, and the app opens it from `session_id`.
- Users who do not want the text on the lock screen can hide previews in iOS settings. The text never appears in the sidecar's logs.
- It is sent over HTTP/2 to `api.push.apple.com` or `api.sandbox.push.apple.com` (per device `environment`), port 443, with an ES256 provider token reused for 40 minutes. TLS uses roots built into the binary, so the image needs no CA bundle.
- APNs answers `410`, or `400 BadDeviceToken` / `DeviceTokenNotForTopic`: the device is deleted (logged as a warning, since a wrong `environment` also gives `BadDeviceToken`). `403 ExpiredProviderToken` / `InvalidProviderToken`: a new token is signed and the notification sent once more. Other failures are logged; the device is kept.
- Turns live in memory, so a restart during a turn loses its notification.

### Scheduled runs

Hermes cannot deliver the output of a scheduled (cron) job to the app: its API is stateless, so `deliver: origin` and `deliver: local` both leave the message in a new session with the source `cron`. With push notifications on, the sidecar asks Hermes for those sessions every 60 seconds (`GET /api/sessions?source=cron&limit=50&offset=…`, reading older pages only while they bring new runs, 10 pages at most) and sends `{"aps": {"alert": {"title": "Daily report · Dec 01 08:00", "body": "3 new issues…"}, …}, "session_id": "<session_id>"}` for each run that (the run's title and a preview of its reply, both already read by the watch; `Hermes` and `New message` when missing):

- has ended, with `end_reason` `cron_complete` (the last message is a reply of the agent);
- did not reply with a silence marker (`[SILENT]`, `SILENT`, `NO_REPLY`, `NO REPLY` and their formatted or damaged variants, ported from Hermes's `is_autonomous_silence_response`; a variant it does not know still notifies);
- ended less than an hour ago, so a sidecar that was down does not send a burst of old runs.

Each run notifies at most once: the sessions already looked at are kept in the database for 30 days. The first poll after push notifications are turned on only records the existing runs. A notification can therefore come up to a minute after the run ends.

#### Runs delivered into their Conversation

Hermes keeps no origin for a Scheduled Task created from an API session, so a reminder asked for in a conversation of the app would land in a session of its own. With push notifications on, the sidecar links it back (see `docs/adr/0003-runs-delivered-into-their-conversation.md`):

- Before each relayed turn it reads `GET /api/jobs?include_disabled=true`. If the turn called the `cronjob` tool, the **one-off** tasks (`schedule.kind` is `once`) that appeared during the turn are linked to that Conversation (table `task_conversations`). A recurring task is never linked: its Runs would flood the Conversation.
- When a Run ends with a reply, the cron watch looks for its task: the Run's first message holds the task's prompt after Hermes's cron instructions. For a linked task, it starts a relayed turn in the Conversation with a message starting with `[SCHEDULED TASK: <task name>]` and holding the Run's reply, so the agent gives the result there, in context; the end of that turn sends the usual notification of a reply, with the Conversation's title and the agent's answer. The Run's own session is then deleted.
- When the Conversation cannot take the turn (deleted, Hermes down), the Run stays and is notified as before. A link to a task Hermes no longer has is dropped. Tasks created outside a relayed turn are not linked.

#### Recurring Scheduled Tasks

The Runs of a recurring Scheduled Task stay in sessions of their own, and Hermes keeps no link from a Run's session to its task: only the task's prompt (first message) and name (title) as they were when the Run started. So the cron watch records the link when it first sees a Run that ended (table `task_runs`, see `docs/adr/0004-runs-linked-to-their-task-when-first-seen.md`): the task whose prompt is in the Run's first message; if several tasks carry it, the one whose name is in the Run's title; otherwise none. The link then holds when the task is renamed or its prompt changes. Runs that existed before this was installed are not linked.

`GET /scheduled-tasks` lists the recurring tasks (`schedule.kind` other than `once`, not `completed`), sorted by name:

```json
[
  {
    "id": "a1b2c3d4e5f6",
    "name": "Morning mail summary",
    "prompt": "Summarise the unread mail in five points.",
    "schedule": { "kind": "cron", "expr": "0 8 * * *", "minutes": null, "display": "0 8 * * *" },
    "paused": false,
    "next_run_at": "2026-12-02T08:00:00+01:00",
    "runs": [
      { "conversation_id": "local-…", "ended_at": "2026-12-01T07:00:42Z", "outcome": "replied" }
    ]
  }
]
```

- `runs` are most recent first; `outcome` is `replied` (the Run ended with a message, `end_reason` `cron_complete`) or `no_reply`. The messages of a Run are read from Hermes, in its session: the sidecar keeps none.
- Each call reads `GET /api/jobs?include_disabled=true` and, when there are links, the cron sessions (`GET /api/sessions?source=cron`, 10 pages of 50 at most) to drop the links of the Runs and tasks that no longer exist.
- Without the `APNS_*` variables the watch does not run, and the route answers `503 push_not_configured`.

The app also acts on a recurring task through the sidecar, which relays to Hermes and answers with the task as it is now (same shape as above, with its Runs):

- `PATCH /scheduled-tasks/{id}` sends the given fields to `PATCH /api/jobs/{id}`. `schedule` is a string in the grammar Hermes takes when a task is created (`0 9 * * 1-5`, `every 2h`). When Hermes refuses a value (`400`), the sidecar answers `422 scheduled_task_rejected` with Hermes's message as it is.
- `POST /scheduled-tasks/{id}/pause` and `/resume` call Hermes's own `POST /api/jobs/{id}/pause` and `/resume`: changing `enabled` with a `PATCH` would leave Hermes's pause markers inconsistent.
- `DELETE /scheduled-tasks/{id}` deletes the task first (`DELETE /api/jobs/{id}`, so that no new Run starts), then each of its linked Runs with the sessions made by replying to it (its forks, found through `parent_session_id` in `GET /api/sessions`, 40 pages of 50 at most). It answers `{"runs_deleted": 2, "runs_not_deleted": 0}`; a Run Hermes could not delete stays as a conversation of its own. This cannot be undone.
- All of them answer `404 scheduled_task_not_found` for an id that is not a recurring task (a one-off task included), and `503 push_not_configured` without push notifications.

## Database

The sidecar keeps its own data (projects, see `GLOSSARY.md`) in a SQLite file at `DATABASE_PATH`, never in Hermes's database. See `docs/adr/0001-sqlite-for-sidecar-data.md`.

- The file is created if missing, in WAL mode (SQLite also writes `-wal` and `-shm` files next to it, so mount a directory, not the file).
- The migrations in `migrations/` are embedded in the binary and applied at startup. Startup fails if the file cannot be opened or migrated, which includes a file migrated by a newer version: going back to an older binary needs a copy of the file from before.
- The image creates `/data` owned by `10000:10000`, so a new named volume mounted there is writable by the sidecar.

## Projects

A Project groups Conversations (Hermes sessions) and the git Repositories they relate to. Projects only organise: Hermes knows nothing about them. Vocabulary: `GLOSSARY.md`.

A project is returned as:

```json
{
  "id": "0b7e8f5c-3a3e-4f0e-9a8e-3f1c2d4b5a69",
  "name": "Hermes",
  "repositories": [],
  "conversation_ids": []
}
```

- `id` is a UUID generated by the sidecar. Any other value in a URL is a `404 project_not_found`.
- `name` is trimmed, not empty, at most 100 characters, and unique ignoring case (Unicode included). Renaming a project to its own name with another case is allowed. Errors: `422 invalid_name`, `409 project_name_taken`.
- `repositories` lists the attached git repositories as `{id, name, url}`, sorted by name ignoring case. See [Repositories](#repositories).
- `conversation_ids` lists the Hermes session ids in the project, in no guaranteed order. See [Conversations](#conversations).
- Deleting a project removes its links to repositories and conversations. It never touches Hermes: the conversations stay there, without a project.

### Repositories

`POST /projects/{id}/repositories` takes `{"url": "..."}` in one of these forms, and stores it as `https://host/path`:

- `https://host/owner/name`
- `git@host:owner/name`
- `ssh://git@host/owner/name` (the SSH port is dropped)

The host is lowercased and a trailing `.git` or `/` is removed. The path keeps its case, since GitLab and Gitea paths are case-sensitive. `http://`, `file://`, local paths, credentials, queries and paths with fewer than two segments are rejected with `422 invalid_repository_url`.

The name is the whole path after the host, never sent by the client: `https://gitlab.com/org/team/api` gives `org/team/api`.

A project has each URL at most once (`409 repository_already_attached`); the same URL may be attached to several projects, with one id per link. There is no update route: delete the repository and add it again. `DELETE` answers `404 repository_not_found` for an id that is not in this project.

### Conversations

A Conversation is a Hermes session, referenced by its id only: the sidecar stores no title, date or message, so the client sorts `conversation_ids` with what it knows from Hermes. A conversation is in at most one project, or none.

- `PUT /projects/{id}/conversations/{conversation_id}` puts it in the project. If it was in another project, it moves. Calling it again changes nothing.
- `DELETE` takes it out of the project, and answers `204` also when it was not there (a conversation in another project stays there).
- The id is 1 to 255 printable ASCII characters, without spaces or `/` (even percent-encoded). Anything else is `422 invalid_conversation_id`.
- The sidecar does not check that the conversation exists in Hermes (see `docs/adr/0001-sqlite-for-sidecar-data.md`): one deleted in Hermes stays referenced until the client takes it out. Deleting it through `DELETE /sessions/{id}` takes it out automatically (see [Sessions](#sessions)).

## OpenAPI docs

The spec is generated at compile time with [utoipa](https://github.com/juhaku/utoipa) from the `#[utoipa::path]` annotations on the handlers, so a route registered with `routes!(...)` is always documented. The Scalar page embeds the spec and loads Scalar itself from a CDN, so the binary barely grows.

Behind a proxy that strips a path prefix, the spec's server URL is taken from the `X-Forwarded-Prefix` header (set by Traefik's strip-prefix middleware), so "Try it" calls `/sidecar/status` and not `/status`.

## Adding an endpoint

Write the handler in `src/routes.rs` (or in its own module with a `router()` merged into `protected`, like `src/projects.rs`) with a `#[utoipa::path(...)]` annotation (add `security(("bearer" = []))` for protected routes) and `ToSchema` response types, then register it in the `protected` router with `routes!(...)`. Call Hermes through `HermesClient` (`src/hermes.rs`).

## Development

Tools are pinned with [mise](https://mise.jdx.dev).

```sh
mise install          # Rust toolchain
mise run test         # tests
mise run lint         # rustfmt + clippy
cp .env.example .env  # then fill it in (DATABASE_PATH must be absolute)
mise run run          # the sidecar, with the settings of .env
```

## License

Copyright (C) 2026 Maxence Mottard.

This program is free software: you can redistribute it and/or modify it under the terms of the GNU General Public License as published by the Free Software Foundation, either version 3 of the License, or (at your option) any later version. It is distributed without any warranty. See [LICENSE](LICENSE).
