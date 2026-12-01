//! Runs of one-off Scheduled Tasks delivered into the Conversation that asked for them.
//!
//! Hermes keeps no origin for a Scheduled Task (cron job) created from an API session, so each Run
//! lands in a new session with the source `cron`. The sidecar links a one-off task to the
//! Conversation whose relayed turn created it (the task ids Hermes lists before and after that
//! turn). When a Run of a linked task ends with a reply, the cron watch ([`crate::cron_watch`])
//! starts a turn in that Conversation with [`delivery_message`], so the agent gives the result
//! there, then deletes the Run's session. A recurring task is never linked: its Runs would flood
//! the Conversation. See `docs/adr/0003-runs-delivered-into-their-conversation.md`.

use std::collections::HashSet;

use serde_json::Value;
use sqlx::SqlitePool;

use crate::{
    hermes::{HermesClient, HermesError, encode_path_segment},
    stream::iso8601_now,
};

/// What names the Hermes tools that manage cron jobs (`cronjob`, `cronjob_manage`). A turn whose
/// tool call mentions it may have created a task. Matched anywhere in a `tool.started` event: the
/// agent may call the tool through a generic `tool_call` whose arguments name it. A false match
/// only costs one task listing.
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

/// How a delivered Run starts. The app recognises it to show a banner instead of a message from
/// the user; keep it in sync with `hermes-client` (`ScheduledTask.deliveryPrefix`).
pub const DELIVERY_PREFIX: &str = "[SCHEDULED TASK";

/// The message the sidecar sends in the linked Conversation when a Run of task `name` replied
/// `text`. It is stored as a user message: it tells the agent it was not written by the user.
pub fn delivery_message(name: &str, text: &str) -> String {
    // A `]` in the name would end the marker line early for the app.
    let name: String = name
        .chars()
        .map(|c| if c == ']' || c == '\n' { ' ' } else { c })
        .collect();
    format!(
        "{DELIVERY_PREFIX}: {name}]\n\
         This note was added automatically when a task you scheduled in this conversation ran; \
         the user did not write it. Give the user its result below now, as your reply, in the \
         language of this conversation, without mentioning this note.\n\n{}",
        text.trim()
    )
}

/// A Scheduled Task (cron job) of Hermes, as `GET /api/jobs` lists it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Task {
    pub id: String,
    pub name: String,
    pub prompt: String,
    /// Runs once (`schedule.kind` is `once`), as opposed to recurring.
    pub one_off: bool,
}

impl Task {
    fn parse(job: &Value) -> Option<Self> {
        Some(Self {
            id: job.get("id")?.as_str()?.to_owned(),
            name: job
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("Scheduled task")
                .to_owned(),
            prompt: job
                .get("prompt")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            one_off: job
                .get("schedule")
                .and_then(|schedule| schedule.get("kind"))
                .and_then(Value::as_str)
                == Some("once"),
        })
    }
}

/// The cron jobs of Hermes as it lists them, disabled ones included (a one-off task is disabled
/// once it ran, a paused one while it is paused).
pub async fn jobs(hermes: &HermesClient) -> Result<Vec<Value>, HermesError> {
    let answer = hermes.get("/api/jobs?include_disabled=true").await?;
    Ok(answer
        .body
        .as_ref()
        .and_then(|body| body.get("jobs"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default())
}

/// The Scheduled Tasks of Hermes, disabled ones included.
pub async fn tasks(hermes: &HermesClient) -> Result<Vec<Task>, HermesError> {
    Ok(jobs(hermes).await?.iter().filter_map(Task::parse).collect())
}

/// How many characters of a task's name Hermes puts in the title of its Runs
/// (`<name> · <date>`).
const TITLE_NAME_LENGTH: usize = 60;

/// The task a Run belongs to, from the two things its session keeps of it: the task's prompt in
/// its first user message (after Hermes's cron instructions) and the task's name in its title.
/// The prompt decides; when several tasks carry it, the name does. `None` when nothing singles
/// one task out: a Run is better left alone than given to the wrong task.
///
/// Both change when the task is modified, so this is only right for a Run that just ended: the
/// caller records the answer (see [`crate::task_runs`]).
pub fn recognise<'a>(
    tasks: &'a [Task],
    first_message: &str,
    title: Option<&str>,
) -> Option<&'a Task> {
    let by_prompt: Vec<&Task> = tasks
        .iter()
        .filter(|task| {
            let prompt = task.prompt.trim();
            !prompt.is_empty() && first_message.contains(prompt)
        })
        .collect();
    if let [task] = by_prompt[..] {
        return Some(task);
    }
    let title = title?;
    // The date follows the last separator: a name may hold one too.
    let named = title
        .rsplit_once(" · ")
        .map_or(title, |(name, _)| name)
        .trim();
    let by_name: Vec<&Task> = by_prompt
        .into_iter()
        .filter(|task| {
            let name: String = task.name.chars().take(TITLE_NAME_LENGTH).collect();
            name.trim() == named
        })
        .collect();
    match by_name[..] {
        [task] => Some(task),
        _ => None,
    }
}

/// The ids of the Scheduled Tasks of Hermes.
pub async fn task_ids(hermes: &HermesClient) -> Result<HashSet<String>, HermesError> {
    Ok(tasks(hermes)
        .await?
        .into_iter()
        .map(|task| task.id)
        .collect())
}

/// Links to `session_id` the one-off tasks that exist now and were not in `before`: the ones its
/// turn created. Recurring tasks are left alone. Problems are logged, never returned: the turn
/// itself went fine.
pub async fn link_new_tasks(
    hermes: &HermesClient,
    db: &SqlitePool,
    session_id: &str,
    before: &HashSet<String>,
) {
    let now = match tasks(hermes).await {
        Ok(tasks) => tasks,
        Err(error) => {
            tracing::warn!(%error, "cannot list the scheduled tasks a turn may have created");
            return;
        }
    };
    for task in now.iter().filter(|task| !before.contains(&task.id)) {
        if !task.one_off {
            tracing::info!(task_id = %task.id, "recurring scheduled task left in its own runs");
            continue;
        }
        let linked = sqlx::query(
            "INSERT INTO task_conversations (job_id, session_id, linked_at) VALUES (?, ?, ?) \
             ON CONFLICT (job_id) DO NOTHING",
        )
        .bind(&task.id)
        .bind(session_id)
        .bind(iso8601_now())
        .execute(db)
        .await;
        match linked {
            Ok(_) => {
                tracing::info!(task_id = %task.id, %session_id, "scheduled task linked to its conversation")
            }
            Err(error) => {
                tracing::warn!(%error, "cannot link a scheduled task to its conversation")
            }
        }
    }
}

/// Where a Run is to be delivered: the Conversation linked to its task.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Target {
    pub task: Task,
    pub session_id: String,
}

/// The linked Conversation of the task whose prompt `first_message` (the Run's first user
/// message, which holds the task's prompt after Hermes's cron instructions) carries, if any. Links
/// to tasks Hermes no longer has are dropped on the way.
pub async fn target_of_run(
    hermes: &HermesClient,
    db: &SqlitePool,
    first_message: &str,
) -> Result<Option<Target>, LookupError> {
    let links: Vec<(String, String)> =
        sqlx::query_as("SELECT job_id, session_id FROM task_conversations ORDER BY linked_at DESC")
            .fetch_all(db)
            .await?;
    if links.is_empty() {
        return Ok(None);
    }
    let tasks = tasks(hermes).await?;
    let mut target = None;
    for (task_id, session_id) in links {
        let Some(task) = tasks.iter().find(|task| task.id == task_id) else {
            sqlx::query("DELETE FROM task_conversations WHERE job_id = ?")
                .bind(&task_id)
                .execute(db)
                .await?;
            continue;
        };
        let prompt = task.prompt.trim();
        if target.is_none() && !prompt.is_empty() && first_message.contains(prompt) {
            target = Some(Target {
                task: task.clone(),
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

/// Whether any task is linked to a Conversation: without links, Runs need no lookup.
pub async fn has_links(db: &SqlitePool) -> Result<bool, sqlx::Error> {
    let found: Option<i64> = sqlx::query_scalar("SELECT 1 FROM task_conversations LIMIT 1")
        .fetch_optional(db)
        .await?;
    Ok(found.is_some())
}

/// Deletes a session in Hermes: the Run's, once it was delivered into its Conversation.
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
    use serde_json::json;

    use super::*;

    #[test]
    fn the_delivery_message_starts_with_the_marker_and_ends_with_the_result() {
        let message = delivery_message("Rappel ORL", "  Pierre, appelle l'ORL.\n");
        assert!(message.starts_with("[SCHEDULED TASK: Rappel ORL]\n"));
        assert!(message.ends_with("\n\nPierre, appelle l'ORL."));
        assert!(message.contains("the user did not write it"));
    }

    #[test]
    fn recognises_the_cron_tools_called_directly_or_through_tool_call() {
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

    fn task(id: &str, name: &str, prompt: &str) -> Task {
        Task {
            id: id.to_owned(),
            name: name.to_owned(),
            prompt: prompt.to_owned(),
            one_off: false,
        }
    }

    #[test]
    fn a_run_is_recognised_by_its_prompt_then_by_its_name() {
        let tasks = [
            task("mail", "Morning mail", "Summarise my mail."),
            task("am", "Report 8:00", "Write the report."),
            task("pm", "Report 18:00", "Write the report."),
            task("empty", "Empty", "  "),
        ];
        let first =
            |prompt: &str| format!("[IMPORTANT: You are running as a cron job.]\n\n{prompt}");
        let id = |message: &str, title: Option<&str>| {
            recognise(&tasks, message, title).map(|task| task.id.as_str())
        };

        assert_eq!(id(&first("Summarise my mail."), None), Some("mail"));
        // The prompt alone decides when it singles a task out, whatever the title says.
        assert_eq!(
            id(&first("Summarise my mail."), Some("Other · Dec 01 08:00")),
            Some("mail")
        );
        assert_eq!(
            id(
                &first("Write the report."),
                Some("Report 18:00 · Dec 01 18:00")
            ),
            Some("pm")
        );
        assert_eq!(
            id(
                &first("Write the report."),
                Some("Report 8:00 · Dec 01 08:00")
            ),
            Some("am")
        );
        // Same prompt and no name to tell them apart: no task rather than the wrong one.
        assert_eq!(id(&first("Write the report."), None), None);
        assert_eq!(
            id(&first("Write the report."), Some("Renamed · Dec 01 08:00")),
            None
        );
        assert_eq!(
            id(
                &first("Something else."),
                Some("Morning mail · Dec 01 08:00")
            ),
            None
        );
    }

    #[test]
    fn a_long_name_is_matched_on_what_hermes_keeps_of_it() {
        let long = "x".repeat(80);
        let tasks = [task("a", &long, "Same."), task("b", "Short", "Same.")];
        let title = format!("{} · Dec 01 08:00", "x".repeat(60));
        assert_eq!(
            recognise(&tasks, "Same.", Some(&title)).map(|t| t.id.as_str()),
            Some("a")
        );
    }

    #[test]
    fn the_name_cannot_break_the_marker_line() {
        let message = delivery_message("a]b\nc", "x");
        assert!(message.starts_with("[SCHEDULED TASK: a b c]\n"));
    }

    #[test]
    fn a_task_is_one_off_when_hermes_schedules_it_once() {
        let once =
            json!({ "id": "a", "name": "Rappel", "prompt": "p", "schedule": { "kind": "once" } });
        let cron = json!({ "id": "b", "schedule": { "kind": "cron", "expr": "0 8 * * *" } });
        let interval = json!({ "id": "c", "schedule": { "kind": "interval" } });
        assert!(Task::parse(&once).unwrap().one_off);
        assert!(!Task::parse(&cron).unwrap().one_off);
        assert!(!Task::parse(&interval).unwrap().one_off);
        assert!(!Task::parse(&json!({ "id": "d" })).unwrap().one_off);
        assert_eq!(Task::parse(&cron).unwrap().name, "Scheduled task");
    }
}
