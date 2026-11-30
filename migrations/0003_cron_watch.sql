-- Scheduled (cron) runs of Hermes the sidecar already looked at, so each one notifies at most once.

CREATE TABLE seen_cron_sessions (
    -- Hermes session id of the run.
    session_id TEXT PRIMARY KEY NOT NULL,
    -- UTC, RFC 3339.
    seen_at TEXT NOT NULL
) STRICT;

-- Small values the sidecar keeps between restarts, by key.
CREATE TABLE sidecar_state (
    key TEXT PRIMARY KEY NOT NULL,
    value TEXT NOT NULL
) STRICT;
