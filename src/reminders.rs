//! Reminders delivered into the conversation that asked for them.
//!
//! Hermes keeps no origin for a cron job created from an API session, so each run lands in a new
//! session with the source `cron`. The sidecar links a job to the conversation whose relayed turn
//! created it (the job ids Hermes lists before and after that turn). When a run of a linked job
//! ends with a reply, the cron watch ([`crate::cron_watch`]) starts a turn in that conversation
//! with [`delivery_message`], so the agent gives the reminder there, then deletes the run's
//! session. See the "Push notifications" section of `README.md`.

use std::collections::HashSet;

use serde_json::Value;
use sqlx::SqlitePool;

use crate::{
    hermes::{HermesClient, HermesError, encode_path_segment},
    stream::iso8601_now,
};

/// What names the Hermes tools that manage cron jobs (`cronjob`, `cronjob_manage`). A turn whose
/// tool call mentions it may have created a job. Matched anywhere in a `tool.started` event: the
/// agent may call the tool through a generic `tool_call` whose arguments name it. A false match
/// only costs one job listing.
pub const CRON_TOOL: &str = "cronjob";

/// Whether the data of a `tool.started` event (`tool_name`, `args`) is about the cron tools.
pub fn mentions_cron_tool(data: &Value) -> bool {
    let tool = data
        .get("tool_name")
        .and_then(Value::as_str)
        .unwrap_or_default();
    tool.contains(CRON_TOOL)
        || data
            .get("args")
            .is_some_and(|args| args.to_string().contains(CRON_TOOL))
}

/// How a delivered reminder starts. The app recognises it to show a reminder banner instead of a
/// message from the user; keep it in sync with `hermes-client` (`Reminder.deliveryPrefix`).
pub const DELIVERY_PREFIX: &str = "[SCHEDULED REMINDER";

/// The message the sidecar sends in the linked conversation when a run of job `name` replied
/// `text`. It is stored as a user message: it tells the agent it was not written by the user.
pub fn delivery_message(name: &str, text: &str) -> String {
    // A `]` in the name would end the marker line early for the app.
    let name: String = name
        .chars()
        .map(|c| if c == ']' || c == '\n' { ' ' } else { c })
        .collect();
    format!(
        "{DELIVERY_PREFIX}: {name}]\n\
         This note was added automatically when a reminder you scheduled in this conversation \
         fired; the user did not write it. Give the user the reminder below now, as your reply, in \
         the language of this conversation, without mentioning this note.\n\n{}",
        text.trim()
    )
}

/// A cron job of Hermes, as `GET /api/jobs` lists it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Job {
    pub id: String,
    pub name: String,
    pub prompt: String,
}

/// The cron jobs of Hermes, disabled ones included (a one-shot job is disabled once it ran).
pub async fn jobs(hermes: &HermesClient) -> Result<Vec<Job>, HermesError> {
    let answer = hermes.get("/api/jobs?include_disabled=true").await?;
    let jobs = answer
        .body
        .as_ref()
        .and_then(|body| body.get("jobs"))
        .and_then(Value::as_array)
        .map(|jobs| {
            jobs.iter()
                .filter_map(|job| {
                    Some(Job {
                        id: job.get("id")?.as_str()?.to_owned(),
                        name: job
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or("Reminder")
                            .to_owned(),
                        prompt: job
                            .get("prompt")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_owned(),
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    Ok(jobs)
}

/// The ids of the cron jobs of Hermes.
pub async fn job_ids(hermes: &HermesClient) -> Result<HashSet<String>, HermesError> {
    Ok(jobs(hermes).await?.into_iter().map(|job| job.id).collect())
}

/// Links to `session_id` the jobs that exist now and were not in `before`: the ones its turn
/// created. Problems are logged, never returned: the turn itself went fine.
pub async fn link_new_jobs(
    hermes: &HermesClient,
    db: &SqlitePool,
    session_id: &str,
    before: &HashSet<String>,
) {
    let now = match job_ids(hermes).await {
        Ok(ids) => ids,
        Err(error) => {
            tracing::warn!(%error, "cannot list the cron jobs a turn may have created");
            return;
        }
    };
    for job_id in now.difference(before) {
        let linked = sqlx::query(
            "INSERT INTO reminder_links (job_id, session_id, linked_at) VALUES (?, ?, ?) \
             ON CONFLICT (job_id) DO NOTHING",
        )
        .bind(job_id)
        .bind(session_id)
        .bind(iso8601_now())
        .execute(db)
        .await;
        match linked {
            Ok(_) => tracing::info!(%job_id, %session_id, "reminder linked to its conversation"),
            Err(error) => tracing::warn!(%error, "cannot link a cron job to its conversation"),
        }
    }
}

/// Where a run is to be delivered: the conversation linked to its job.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Target {
    pub job: Job,
    pub session_id: String,
}

/// The linked conversation of the job whose prompt `first_message` (the run's first user message,
/// which holds the job's prompt after Hermes's cron instructions) carries, if any. Links to jobs
/// Hermes no longer has are dropped on the way.
pub async fn target_of_run(
    hermes: &HermesClient,
    db: &SqlitePool,
    first_message: &str,
) -> Result<Option<Target>, LookupError> {
    let links: Vec<(String, String)> =
        sqlx::query_as("SELECT job_id, session_id FROM reminder_links ORDER BY linked_at DESC")
            .fetch_all(db)
            .await?;
    if links.is_empty() {
        return Ok(None);
    }
    let jobs = jobs(hermes).await?;
    let mut target = None;
    for (job_id, session_id) in links {
        let Some(job) = jobs.iter().find(|job| job.id == job_id) else {
            sqlx::query("DELETE FROM reminder_links WHERE job_id = ?")
                .bind(&job_id)
                .execute(db)
                .await?;
            continue;
        };
        let prompt = job.prompt.trim();
        if target.is_none() && !prompt.is_empty() && first_message.contains(prompt) {
            target = Some(Target {
                job: job.clone(),
                session_id,
            });
        }
    }
    Ok(target)
}

#[derive(Debug, thiserror::Error)]
pub enum LookupError {
    #[error(transparent)]
    Hermes(#[from] HermesError),
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
}

/// Whether any job is linked to a conversation: without links, runs need no lookup.
pub async fn has_links(db: &SqlitePool) -> Result<bool, sqlx::Error> {
    let found: Option<i64> = sqlx::query_scalar("SELECT 1 FROM reminder_links LIMIT 1")
        .fetch_optional(db)
        .await?;
    Ok(found.is_some())
}

/// Deletes a session in Hermes: the run, once its reminder was delivered elsewhere.
pub async fn delete_session(hermes: &HermesClient, session_id: &str) -> Result<(), HermesError> {
    hermes
        .delete(&format!(
            "/api/sessions/{}",
            encode_path_segment(session_id)
        ))
        .await
        .map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_delivery_message_starts_with_the_marker_and_ends_with_the_reminder() {
        let message = delivery_message("Rappel ORL", "  Pierre, appelle l'ORL.\n");
        assert!(message.starts_with("[SCHEDULED REMINDER: Rappel ORL]\n"));
        assert!(message.ends_with("\n\nPierre, appelle l'ORL."));
        assert!(message.contains("the user did not write it"));
    }

    #[test]
    fn recognises_the_cron_tools_called_directly_or_through_tool_call() {
        use serde_json::json;
        for data in [
            json!({ "tool_name": "cronjob", "args": { "action": "create" } }),
            json!({ "tool_name": "cronjob_manage", "args": {} }),
            json!({ "tool_name": "tool_call", "args": { "name": "cronjob_manage", "arguments": {} } }),
        ] {
            assert!(mentions_cron_tool(&data), "{data}");
        }
        for data in [
            json!({ "tool_name": "web_search", "args": { "query": "weather" } }),
            json!({ "tool_name": "tool_call" }),
            json!({}),
        ] {
            assert!(!mentions_cron_tool(&data), "{data}");
        }
    }

    #[test]
    fn the_name_cannot_break_the_marker_line() {
        let message = delivery_message("a]b\nc", "x");
        assert!(message.starts_with("[SCHEDULED REMINDER: a b c]\n"));
    }
}
