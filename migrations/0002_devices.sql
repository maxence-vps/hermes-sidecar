-- Devices that receive push notifications through APNs. See GLOSSARY.md.

CREATE TABLE devices (
    -- APNs device token, in lowercase hex.
    token TEXT PRIMARY KEY NOT NULL,
    platform TEXT NOT NULL CHECK (platform IN ('ios', 'macos')),
    -- APNs environment the token belongs to: an Xcode build gets sandbox tokens.
    environment TEXT NOT NULL CHECK (environment IN ('sandbox', 'production')),
    -- UTC, RFC 3339 (e.g. 2026-11-29T09:00:00Z).
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
) STRICT;
