# CLAUDE.md

Instructions for Claude Code in this repository. The README describes the API and the settings; `GLOSSARY.md` holds the vocabulary (Conversation, Turn, Device, Scheduled Task, Run) and `docs/adr/` the decisions.

## Language

Everything in the repository is written in English: code, comments, tests, docs, commit messages, PRs and issues. Use the terms of `GLOSSARY.md`.

## Settings: nothing specific to an installation in the code

Several people run this sidecar with different setups (plain Docker, Dokploy, with or without push notifications). Every value that differs between them comes from the environment and is listed in `.env.example`. Never hard-code a key, a team id, a bundle id, a host name or a path of someone's installation, in code, tests, docs or workflows; tests use neutral values (`dev.example.hermes`, `http://hermes:8642`).

- **A new setting**: read it in `src/config.rs` (optional unless the sidecar cannot run without it), add it to `.env.example` and to the README table. A feature that needs settings is off without them, so that an instance that does not set them keeps behaving as before.
- **Local run**: `cp .env.example .env`, fill it in, `mise run run` (mise loads `.env`; the sidecar itself only reads its environment, there is no dotenv library).
- **Docker**: one `.env` per instance, mode `600`, passed with `--env-file`.
- **Dokploy**: the same variables in the application's Environment tab.

## What changed with push notifications (2026-12), for whoever updates an instance

- **Without the four `APNS_*` variables, nothing changes**: `/devices` answers `503`, no notification is sent, no Scheduled Task is linked and no Run is delivered.
- **Migrations `0002` to `0005` run at startup and cannot be undone**: once applied, an older image refuses to start on that database. Back up the SQLite file (and its `-wal` / `-shm`) before the first start of this version.
- **To turn push on**: an APNs key (`.p8`, Apple Developer portal > Keys, Sandbox & Production) mounted read-only, and `APNS_KEY_PATH`, `APNS_KEY_ID`, `APNS_TEAM_ID`, `APNS_TOPIC` (the app's bundle id, i.e. its `TUIST_BUNDLE_ID_PREFIX`). The key file is a secret: never in an environment variable, an image or a repository. The app must be built with `TUIST_PUSH_NOTIFICATIONS=1`.
- **New outbound calls**: `api.push.apple.com` and `api.sandbox.push.apple.com` on port 443 (TLS roots are built into the binary: the image needs no CA bundle), and on Hermes `GET /api/jobs` before each relayed turn, `GET /api/sessions?source=cron` every 60 s, and `DELETE /api/sessions/{id}` on a Run just delivered into its Conversation.
- **The build needs a C compiler** (`aws-lc-sys`, for TLS), as SQLite already did.

## What changed with the Scheduled Tasks section (2026-12), for whoever updates an instance

- **Without the four `APNS_*` variables, nothing changes**: `/scheduled-tasks` answers `503`, and the sidecar makes no new call to Hermes.
- **Migration `0006` runs at startup and cannot be undone**: back up the SQLite file (and its `-wal` / `-shm`) before the first start of this version.
- **Only new Runs are grouped**: the Runs of a recurring Scheduled Task are linked to it when the sidecar first sees them end. Those that existed before this version stay conversations of their own.
- **The sidecar now changes and deletes Scheduled Tasks**, when the app asks: `PATCH /api/jobs/{id}`, `POST /api/jobs/{id}/pause` and `/resume`, `DELETE /api/jobs/{id}`, and, for a deleted task, `DELETE /api/sessions/{id}` on each of its Runs and of the conversations made by replying to them. Until now it only deleted a Run it had just delivered.
- **New calls to Hermes** (with push on): for each Run that just ended, `GET /api/jobs` (once per poll) and the Run's first messages; on each `GET /scheduled-tasks`, `GET /api/jobs` and, when Runs are linked, `GET /api/sessions?source=cron`.

## What changed with the notification content (2026-12), for whoever updates an instance

- **No new setting and no migration**: with push on, notifications now show the Conversation's title and a preview of the agent's last reply instead of "Hermes" / "New reply" (see `docs/adr/0005-notification-content-in-the-payload.md`). That text now goes through Apple; users can hide previews in iOS settings.
- **New calls to Hermes** (with push on), once each relayed turn completes: `GET /api/sessions/{id}` and `GET /api/sessions/{id}/messages?order=latest&limit=10`, 5 seconds at most each. A scheduled run makes no new call: the watch reuses what it already read.

## Commands

```sh
mise install     # Rust toolchain
mise run test    # tests (one starts the real binary without a system CA bundle)
mise run lint    # rustfmt + clippy -D warnings (CI runs both, with --locked)
mise run run     # the sidecar, with the settings of .env
```

`cargo test -- --ignored` also runs the one test that calls Apple's sandbox.

## Conventions

- A protected route is a handler with `#[utoipa::path]`, registered with `routes!(...)` (see "Adding an endpoint" in the README).
- Every HTTP client starts from `tls::client_builder` (built-in CA roots); `clippy.toml` forbids building one any other way.
- Device tokens, the API key, the APNs key and its tokens, and the text of messages never appear in logs, error bodies or `Debug` output.
- Migrations are append-only: never edit one that was released, add the next number.
