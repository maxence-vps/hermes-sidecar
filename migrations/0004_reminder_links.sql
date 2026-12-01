-- Cron jobs created by a relayed turn, linked to that turn's conversation: their runs are
-- delivered there instead of in a session of their own. See src/reminders.rs.

CREATE TABLE reminder_links (
    -- Hermes cron job id.
    job_id TEXT PRIMARY KEY NOT NULL,
    -- Hermes session id of the conversation the job was created in.
    session_id TEXT NOT NULL,
    -- UTC, RFC 3339.
    linked_at TEXT NOT NULL
) STRICT;
