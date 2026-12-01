//! Which recurring Scheduled Task each Run belongs to.
//!
//! Hermes keeps no such link in a Run's session, only the task's prompt and name as they were
//! when the Run started. The cron watch ([`crate::cron_watch`]) therefore records the link the
//! first time it sees a Run that ended, while both still match the task
//! ([`crate::scheduled_tasks::recognise`]), and the link then holds whatever happens to the task.
//! See `docs/adr/0004-runs-linked-to-their-task-when-first-seen.md`.

use serde_json::Value;
use sqlx::SqlitePool;

use crate::stream::iso8601_now;

/// A Run linked to its task.
#[derive(Clone, Debug, PartialEq, sqlx::FromRow)]
pub struct TaskRun {
    /// Hermes session id of the Run.
    pub session_id: String,
    /// Hermes cron job id of its task.
    pub job_id: String,
    /// Unix time in seconds.
    pub ended_at: f64,
    pub end_reason: Option<String>,
}

/// Links the Run `session_id` to the task `job_id`. A Run already linked keeps its task.
pub async fn link(
    db: &SqlitePool,
    session_id: &str,
    job_id: &str,
    ended_at: f64,
    end_reason: Option<&str>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO task_runs (session_id, job_id, ended_at, end_reason, linked_at) \
         VALUES (?, ?, ?, ?, ?) ON CONFLICT (session_id) DO NOTHING",
    )
    .bind(session_id)
    .bind(job_id)
    .bind(ended_at)
    .bind(end_reason)
    .bind(iso8601_now())
    .execute(db)
    .await?;
    Ok(())
}

/// Every linked Run, most recent first.
pub async fn all(db: &SqlitePool) -> Result<Vec<TaskRun>, sqlx::Error> {
    sqlx::query_as(
        "SELECT session_id, job_id, ended_at, end_reason FROM task_runs ORDER BY ended_at DESC",
    )
    .fetch_all(db)
    .await
}

/// The linked Runs of the task `job_id`, most recent first.
pub async fn of_task(db: &SqlitePool, job_id: &str) -> Result<Vec<TaskRun>, sqlx::Error> {
    sqlx::query_as(
        "SELECT session_id, job_id, ended_at, end_reason FROM task_runs \
         WHERE job_id = ? ORDER BY ended_at DESC",
    )
    .bind(job_id)
    .fetch_all(db)
    .await
}

/// Forgets the links of these Runs (their sessions no longer exist).
pub async fn forget_runs(db: &SqlitePool, session_ids: &[&str]) -> Result<(), sqlx::Error> {
    if session_ids.is_empty() {
        return Ok(());
    }
    sqlx::query("DELETE FROM task_runs WHERE session_id IN (SELECT value FROM json_each(?))")
        .bind(Value::from(session_ids.to_vec()).to_string())
        .execute(db)
        .await?;
    Ok(())
}

/// Forgets the links of the Runs of these tasks (the tasks no longer exist).
pub async fn forget_tasks(db: &SqlitePool, job_ids: &[&str]) -> Result<(), sqlx::Error> {
    if job_ids.is_empty() {
        return Ok(());
    }
    sqlx::query("DELETE FROM task_runs WHERE job_id IN (SELECT value FROM json_each(?))")
        .bind(Value::from(job_ids.to_vec()).to_string())
        .execute(db)
        .await?;
    Ok(())
}
