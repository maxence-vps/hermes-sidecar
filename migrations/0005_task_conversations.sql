-- The links of 0004, renamed after the domain terms: a one-off Scheduled Task belongs to the
-- Conversation it was created in. See GLOSSARY.md and src/scheduled_tasks.rs.

ALTER TABLE reminder_links RENAME TO task_conversations;
