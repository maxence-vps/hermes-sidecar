-- Runs of recurring Scheduled Tasks, linked to their task the first time the sidecar sees them.
-- Hermes does not keep that link in a Run's session: only the task's prompt (first message) and
-- name (title), which both change when the task is modified. See src/task_runs.rs and
-- docs/adr/0004-runs-linked-to-their-task-when-first-seen.md.

CREATE TABLE task_runs (
    -- Hermes session id of the Run.
    session_id TEXT PRIMARY KEY NOT NULL,
    -- Hermes cron job id of the recurring Scheduled Task.
    job_id TEXT NOT NULL,
    -- When the Run ended, Unix time in seconds.
    ended_at REAL NOT NULL,
    -- Hermes's `end_reason` for the Run's session (`cron_complete` when it ended with a reply).
    end_reason TEXT,
    -- UTC, RFC 3339.
    linked_at TEXT NOT NULL
) STRICT;

CREATE INDEX task_runs_job ON task_runs (job_id, ended_at DESC);
