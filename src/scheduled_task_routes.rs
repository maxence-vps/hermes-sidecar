//! `/scheduled-tasks` routes: the recurring Scheduled Tasks of Hermes, each with its Runs, and
//! what the app does to one: modify it, pause it, resume it, delete it with its Runs.
//!
//! The tasks are Hermes's (its cron jobs); the sidecar only adds which Runs belong to which task
//! ([`crate::task_runs`]). A one-off task is never listed: its Run is delivered into the
//! Conversation that asked for it ([`crate::scheduled_tasks`]).

use std::collections::{HashMap, HashSet};

use axum::{
    Json,
    extract::{Path, State},
};
use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use utoipa::ToSchema;
use utoipa_axum::{router::OpenApiRouter, routes};

use crate::{
    cron_watch,
    error::{AppError, ErrorBody, JsonBody},
    hermes::{HermesError, HermesJson, encode_path_segment},
    scheduled_tasks,
    state::AppState,
    stream::iso8601,
    task_runs::{self, TaskRun},
};

/// Tag of the scheduled task routes in the OpenAPI spec.
pub const TAG: &str = "scheduled tasks";

/// `end_reason` of a Run's session when it ended with a reply of the agent.
const COMPLETE: &str = "cron_complete";

/// The scheduled task routes, to merge into the protected router.
pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(list_scheduled_tasks))
        .routes(routes!(modify_scheduled_task, delete_scheduled_task))
        .routes(routes!(pause_scheduled_task))
        .routes(routes!(resume_scheduled_task))
}

/// A recurring Scheduled Task (a cron job of Hermes) and its Runs.
#[derive(Debug, Serialize, ToSchema)]
pub struct ScheduledTask {
    /// Hermes cron job id.
    #[schema(example = "a1b2c3d4e5f6")]
    pub id: String,
    #[schema(example = "Morning mail summary")]
    pub name: String,
    /// What the agent is asked to do on each Run, as Hermes stores it.
    pub prompt: String,
    pub schedule: Schedule,
    /// A paused task keeps its Runs and makes no new one until it is resumed.
    pub paused: bool,
    /// RFC 3339, absent for a paused task.
    #[schema(example = "2026-12-02T08:00:00+01:00")]
    pub next_run_at: Option<String>,
    /// Its Runs seen by the sidecar since this version was installed, most recent first.
    pub runs: Vec<Run>,
}

/// When a task runs, as Hermes stores it.
#[derive(Debug, Serialize, ToSchema)]
pub struct Schedule {
    /// `cron` or `interval`.
    #[schema(example = "cron")]
    pub kind: String,
    /// The cron expression, for the kind `cron`.
    #[schema(example = "0 8 * * *")]
    pub expr: Option<String>,
    /// The interval in minutes, for the kind `interval`.
    pub minutes: Option<u64>,
    /// The schedule as Hermes words it.
    pub display: Option<String>,
}

/// One execution of a Scheduled Task. Its messages are in its Conversation, in Hermes.
#[derive(Debug, Serialize, ToSchema)]
pub struct Run {
    /// Hermes session id of the Run.
    pub conversation_id: String,
    /// RFC 3339, UTC.
    #[schema(example = "2026-12-01T07:00:42Z")]
    pub ended_at: String,
    pub outcome: RunOutcome,
}

#[derive(Debug, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum RunOutcome {
    /// The Run ended with a message of the agent.
    Replied,
    /// The Run ended without a message (nothing to say, or it failed).
    NoReply,
}

/// Lists the recurring Scheduled Tasks, sorted by name ignoring case, each with its Runs.
///
/// The Runs are the ones the sidecar saw end since this version was installed. Only with push
/// notifications configured: the sidecar does not watch the Runs without them.
#[utoipa::path(
    get,
    path = "/scheduled-tasks",
    tag = TAG,
    security(("bearer" = [])),
    responses(
        (status = OK, description = "Every recurring Scheduled Task", body = [ScheduledTask]),
        (status = UNAUTHORIZED, description = "Missing or invalid API key", body = ErrorBody),
        (status = BAD_GATEWAY, description = "Hermes is unreachable or failed (`hermes_unavailable`)", body = ErrorBody),
        (status = SERVICE_UNAVAILABLE, description = "The `APNS_*` variables are unset (`push_not_configured`)", body = ErrorBody),
    )
)]
async fn list_scheduled_tasks(
    State(state): State<AppState>,
) -> Result<Json<Vec<ScheduledTask>>, AppError> {
    configured(&state)?;
    let jobs = scheduled_tasks::jobs(&state.hermes).await?;
    let runs = current_runs(&state, &jobs).await?;
    let mut by_task: HashMap<String, Vec<Run>> = HashMap::new();
    for run in runs {
        by_task
            .entry(run.job_id.clone())
            .or_default()
            .push(Run::from(run));
    }
    let mut tasks: Vec<ScheduledTask> = jobs
        .iter()
        .filter_map(|job| recurring_task(job, &mut by_task))
        .collect();
    tasks.sort_by_key(|task| task.name.to_lowercase());
    Ok(Json(tasks))
}

impl From<TaskRun> for Run {
    fn from(run: TaskRun) -> Self {
        Self {
            conversation_id: run.session_id,
            ended_at: iso8601(run.ended_at.max(0.0) as u64),
            outcome: if run.end_reason.as_deref() == Some(COMPLETE) {
                RunOutcome::Replied
            } else {
                RunOutcome::NoReply
            },
        }
    }
}

/// Body of `PATCH /scheduled-tasks/{id}`: what to change. At least one field.
#[derive(Debug, Deserialize, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ScheduledTaskChange {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(example = "Mail digest")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
    /// In the grammar Hermes takes when a task is created: a cron expression, or `every 2h`.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(example = "0 9 * * 1-5")]
    pub schedule: Option<String>,
}

/// Changes the name, the prompt or the schedule of a recurring Scheduled Task.
///
/// Hermes checks the values (`PATCH /api/jobs/{id}`); when it refuses one, its message is passed
/// on as it is and the task is unchanged.
#[utoipa::path(
    patch,
    path = "/scheduled-tasks/{id}",
    tag = TAG,
    security(("bearer" = [])),
    params(("id" = String, Path, description = "Hermes cron job id", example = "a1b2c3d4e5f6")),
    request_body = ScheduledTaskChange,
    responses(
        (status = OK, description = "The task as it is now, with its Runs", body = ScheduledTask),
        (status = BAD_REQUEST, description = "No field to change (`invalid_request`), or the body is not JSON (`invalid_body`)", body = ErrorBody),
        (status = UNAUTHORIZED, description = "Missing or invalid API key", body = ErrorBody),
        (status = NOT_FOUND, description = "No recurring task with this id (`scheduled_task_not_found`)", body = ErrorBody),
        (status = UNPROCESSABLE_ENTITY, description = "Hermes refused the change, with its message (`scheduled_task_rejected`), or a field is mistyped or unknown (`invalid_body`)", body = ErrorBody),
        (status = BAD_GATEWAY, description = "Hermes is unreachable or failed (`hermes_unavailable`)", body = ErrorBody),
        (status = SERVICE_UNAVAILABLE, description = "The `APNS_*` variables are unset (`push_not_configured`)", body = ErrorBody),
    )
)]
async fn modify_scheduled_task(
    State(state): State<AppState>,
    Path(id): Path<String>,
    body: Result<JsonBody<ScheduledTaskChange>, AppError>,
) -> Result<Json<ScheduledTask>, AppError> {
    configured(&state)?;
    let JsonBody(change) = body?;
    if change.name.is_none() && change.prompt.is_none() && change.schedule.is_none() {
        return Err(AppError::InvalidRequest(
            "give at least one of name, prompt, schedule".to_owned(),
        ));
    }
    require_recurring(&state, &id).await?;
    let body = serde_json::to_value(&change).expect("strings serialize to JSON");
    let answer = state
        .hermes
        .request_any(Method::PATCH, &job_path(&id, ""), Some(&body))
        .await?;
    task_of_answer(&state, &id, answer).await
}

/// Pauses a recurring Scheduled Task: it keeps its Runs and makes no new one.
#[utoipa::path(
    post,
    path = "/scheduled-tasks/{id}/pause",
    tag = TAG,
    security(("bearer" = [])),
    params(("id" = String, Path, description = "Hermes cron job id", example = "a1b2c3d4e5f6")),
    responses(
        (status = OK, description = "The task, paused, with its Runs", body = ScheduledTask),
        (status = UNAUTHORIZED, description = "Missing or invalid API key", body = ErrorBody),
        (status = NOT_FOUND, description = "No recurring task with this id (`scheduled_task_not_found`)", body = ErrorBody),
        (status = BAD_GATEWAY, description = "Hermes is unreachable or failed (`hermes_unavailable`)", body = ErrorBody),
        (status = SERVICE_UNAVAILABLE, description = "The `APNS_*` variables are unset (`push_not_configured`)", body = ErrorBody),
    )
)]
async fn pause_scheduled_task(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<ScheduledTask>, AppError> {
    pause_or_resume(&state, &id, "/pause").await
}

/// Resumes a paused Scheduled Task.
#[utoipa::path(
    post,
    path = "/scheduled-tasks/{id}/resume",
    tag = TAG,
    security(("bearer" = [])),
    params(("id" = String, Path, description = "Hermes cron job id", example = "a1b2c3d4e5f6")),
    responses(
        (status = OK, description = "The task, active again, with its Runs", body = ScheduledTask),
        (status = UNAUTHORIZED, description = "Missing or invalid API key", body = ErrorBody),
        (status = NOT_FOUND, description = "No recurring task with this id (`scheduled_task_not_found`)", body = ErrorBody),
        (status = BAD_GATEWAY, description = "Hermes is unreachable or failed (`hermes_unavailable`)", body = ErrorBody),
        (status = SERVICE_UNAVAILABLE, description = "The `APNS_*` variables are unset (`push_not_configured`)", body = ErrorBody),
    )
)]
async fn resume_scheduled_task(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<ScheduledTask>, AppError> {
    pause_or_resume(&state, &id, "/resume").await
}

/// Hermes's own pause and resume routes: changing `enabled` with a `PATCH` would leave its pause
/// markers inconsistent.
async fn pause_or_resume(
    state: &AppState,
    id: &str,
    action: &str,
) -> Result<Json<ScheduledTask>, AppError> {
    configured(state)?;
    require_recurring(state, id).await?;
    let answer = state
        .hermes
        .request_any(Method::POST, &job_path(id, action), None)
        .await?;
    task_of_answer(state, id, answer).await
}

/// What `DELETE /scheduled-tasks/{id}` did to the Runs of the task.
#[derive(Debug, Serialize, ToSchema)]
pub struct ScheduledTaskDeletion {
    /// Runs deleted with the task (the conversations made by replying to them included).
    pub runs_deleted: usize,
    /// Runs Hermes could not delete: they stay, as conversations of their own.
    pub runs_not_deleted: usize,
}

/// Deletes a recurring Scheduled Task and its Runs. This cannot be undone.
///
/// The task goes first, so that no new Run starts; then each of its Runs, with the conversations
/// made by replying to it (its forks). A Run that cannot be deleted stays as a conversation of
/// its own, and is counted in the answer.
#[utoipa::path(
    delete,
    path = "/scheduled-tasks/{id}",
    tag = TAG,
    security(("bearer" = [])),
    params(("id" = String, Path, description = "Hermes cron job id", example = "a1b2c3d4e5f6")),
    responses(
        (status = OK, description = "The task is deleted", body = ScheduledTaskDeletion),
        (status = UNAUTHORIZED, description = "Missing or invalid API key", body = ErrorBody),
        (status = NOT_FOUND, description = "No recurring task with this id (`scheduled_task_not_found`)", body = ErrorBody),
        (status = BAD_GATEWAY, description = "Hermes is unreachable or failed (`hermes_unavailable`)", body = ErrorBody),
        (status = SERVICE_UNAVAILABLE, description = "The `APNS_*` variables are unset (`push_not_configured`)", body = ErrorBody),
    )
)]
async fn delete_scheduled_task(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<ScheduledTaskDeletion>, AppError> {
    configured(&state)?;
    require_recurring(&state, &id).await?;
    let answer = state
        .hermes
        .request_any(Method::DELETE, &job_path(&id, ""), None)
        .await?;
    match answer.status {
        200..300 => {}
        404 => return Err(AppError::ScheduledTaskNotFound),
        status => return Err(HermesError::Status(status).into()),
    }

    let runs = task_runs::of_task(&state.db, &id).await?;
    let run_ids: Vec<&str> = runs.iter().map(|run| run.session_id.as_str()).collect();
    let forks = forks_of(&state, &run_ids).await;
    let mut deleted = Vec::new();
    for run in &runs {
        // The forks first: a Run that stays must not lose the reply made to it.
        let mut gone = true;
        for fork in forks.get(run.session_id.as_str()).into_iter().flatten() {
            gone &= delete_session(&state, fork).await;
        }
        if gone && delete_session(&state, &run.session_id).await {
            deleted.push(run.session_id.as_str());
        }
    }
    // The links of the Runs that stay go too: their task no longer exists.
    task_runs::forget_tasks(&state.db, &[id.as_str()]).await?;
    tracing::info!(task_id = %id, runs = deleted.len(), "scheduled task deleted with its runs");
    Ok(Json(ScheduledTaskDeletion {
        runs_deleted: deleted.len(),
        runs_not_deleted: runs.len() - deleted.len(),
    }))
}

/// How many sessions a listing asks Hermes for, and how many pages are read to find the forks
/// of the Runs of a task being deleted. The page is the size the cron watch and the app use: a
/// larger one that Hermes cut short would make the next offset skip sessions.
const SESSIONS_PAGE: usize = 50;
const SESSIONS_MAX_PAGES: usize = 40;

/// The sessions made by replying to these Runs (forks, and forks of forks), by Run. Best
/// effort: when Hermes cannot be read, the Runs are deleted without them.
async fn forks_of<'a>(state: &AppState, run_ids: &[&'a str]) -> HashMap<&'a str, Vec<String>> {
    let mut forks: HashMap<&str, Vec<String>> = HashMap::new();
    if run_ids.is_empty() {
        return forks;
    }
    let mut parents: Vec<(String, String)> = Vec::new();
    for page in 0..SESSIONS_MAX_PAGES {
        let path = format!(
            "/api/sessions?limit={SESSIONS_PAGE}&offset={}",
            page * SESSIONS_PAGE
        );
        let body = match state.hermes.get(&path).await {
            Ok(answer) => answer.body.unwrap_or_default(),
            Err(error) => {
                tracing::warn!(%error, "cannot list the sessions to find the forks of runs");
                break;
            }
        };
        for session in body
            .get("data")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let id = session.get("id").and_then(Value::as_str);
            let parent = session.get("parent_session_id").and_then(Value::as_str);
            if let (Some(id), Some(parent)) = (id, parent) {
                parents.push((id.to_owned(), parent.to_owned()));
            }
        }
        if body.get("has_more").and_then(Value::as_bool) != Some(true) {
            break;
        }
    }
    for &run in run_ids {
        // Children first is not needed: Hermes deletes a session whatever its forks.
        let mut found: Vec<String> = Vec::new();
        let mut frontier = vec![run.to_owned()];
        while let Some(parent) = frontier.pop() {
            for (id, _) in parents.iter().filter(|(id, of)| *of == parent && id != run) {
                if !found.contains(id) {
                    found.push(id.clone());
                    frontier.push(id.clone());
                }
            }
        }
        if !found.is_empty() {
            forks.insert(run, found);
        }
    }
    forks
}

/// Deletes a session in Hermes. True when it is gone, also when it already was.
async fn delete_session(state: &AppState, session_id: &str) -> bool {
    let path = format!("/api/sessions/{}", encode_path_segment(session_id));
    match state.hermes.request_any(Method::DELETE, &path, None).await {
        Ok(HermesJson {
            status: 200..300 | 404,
            ..
        }) => true,
        Ok(answer) => {
            tracing::warn!(status = answer.status, "cannot delete the session of a run");
            false
        }
        Err(error) => {
            tracing::warn!(%error, "cannot delete the session of a run");
            false
        }
    }
}

/// `/api/jobs/{id}{suffix}` in Hermes.
fn job_path(id: &str, suffix: &str) -> String {
    format!("/api/jobs/{}{suffix}", encode_path_segment(id))
}

/// Errors unless Hermes has a recurring task `id`: these routes are not for one-off tasks.
async fn require_recurring(state: &AppState, id: &str) -> Result<(), AppError> {
    let jobs = scheduled_tasks::jobs(&state.hermes).await?;
    jobs.iter()
        .filter(|job| job.get("id").and_then(Value::as_str) == Some(id))
        .find_map(|job| recurring_task(job, &mut HashMap::new()))
        .map(|_| ())
        .ok_or(AppError::ScheduledTaskNotFound)
}

/// The task in Hermes's answer to a change (`{"job": …}`), with its Runs; or the error Hermes's
/// refusal stands for.
async fn task_of_answer(
    state: &AppState,
    id: &str,
    answer: HermesJson,
) -> Result<Json<ScheduledTask>, AppError> {
    match answer.status {
        200..300 => {}
        404 => return Err(AppError::ScheduledTaskNotFound),
        400 | 422 => return Err(AppError::ScheduledTaskRejected(refusal(&answer))),
        status => return Err(HermesError::Status(status).into()),
    }
    let job = match answer.body.as_ref().and_then(|body| body.get("job")) {
        Some(job) => job.clone(),
        // The change is made; an answer without the job only means it must be read again.
        None => scheduled_tasks::jobs(&state.hermes)
            .await?
            .into_iter()
            .find(|job| job.get("id").and_then(Value::as_str) == Some(id))
            .unwrap_or(json!(null)),
    };
    let runs = task_runs::of_task(&state.db, id).await?;
    let mut by_task = HashMap::from([(id.to_owned(), runs.into_iter().map(Run::from).collect())]);
    recurring_task(&job, &mut by_task)
        .map(Json)
        // The change made the task one-off or finished it: it is no longer one of the list.
        .ok_or(AppError::ScheduledTaskNotFound)
}

/// Hermes's message for a refusal (`{"error": "…"}`, or `{"error": {"message": "…"}}`).
fn refusal(answer: &HermesJson) -> String {
    let error = answer.body.as_ref().and_then(|body| body.get("error"));
    error
        .and_then(Value::as_str)
        .or_else(|| error?.get("message")?.as_str())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("Hermes refused the change (HTTP {})", answer.status))
}

/// The scheduled task routes need the cron watch, which only runs with push configured.
pub(crate) fn configured(state: &AppState) -> Result<(), AppError> {
    state
        .push
        .as_ref()
        .map(|_| ())
        .ok_or(AppError::PushNotConfigured)
}

/// The linked Runs that still exist, most recent first. The links of the Runs and of the tasks
/// Hermes no longer has are forgotten on the way.
async fn current_runs(state: &AppState, jobs: &[Value]) -> Result<Vec<TaskRun>, AppError> {
    let mut runs = task_runs::all(&state.db).await?;
    if runs.is_empty() {
        return Ok(runs);
    }
    let job_ids: HashSet<&str> = jobs
        .iter()
        .filter_map(|job| job.get("id").and_then(Value::as_str))
        .collect();
    let gone_tasks: HashSet<String> = runs
        .iter()
        .filter(|run| !job_ids.contains(run.job_id.as_str()))
        .map(|run| run.job_id.clone())
        .collect();
    let gone_tasks: Vec<&str> = gone_tasks.iter().map(String::as_str).collect();
    task_runs::forget_tasks(&state.db, &gone_tasks).await?;
    runs.retain(|run| job_ids.contains(run.job_id.as_str()));

    // A Run whose session was deleted (by the user, from the app) no longer exists. When Hermes
    // has more cron sessions than the sidecar reads, a missing one proves nothing.
    match cron_watch::cron_session_ids(&state.hermes).await {
        Ok((sessions, true)) => {
            let gone: Vec<&str> = runs
                .iter()
                .filter(|run| !sessions.contains(&run.session_id))
                .map(|run| run.session_id.as_str())
                .collect();
            task_runs::forget_runs(&state.db, &gone).await?;
            runs.retain(|run| sessions.contains(&run.session_id));
        }
        Ok((_, false)) => {}
        Err(error) => {
            tracing::warn!(%error, "cannot check which scheduled runs still exist");
        }
    }
    Ok(runs)
}

/// The task of a cron job of Hermes, with its Runs taken out of `runs`. `None` for a one-off
/// job, and for a recurring one that ran its last time (Hermes keeps it as `completed`).
fn recurring_task(job: &Value, runs: &mut HashMap<String, Vec<Run>>) -> Option<ScheduledTask> {
    let text = |value: &Value, key: &str| value.get(key).and_then(Value::as_str).map(str::to_owned);
    let id = text(job, "id")?;
    let schedule = job.get("schedule")?;
    let kind = text(schedule, "kind")?;
    let state = job.get("state").and_then(Value::as_str);
    if kind == "once" || state == Some("completed") {
        return None;
    }
    let paused =
        state == Some("paused") || job.get("enabled").and_then(Value::as_bool) == Some(false);
    Some(ScheduledTask {
        name: text(job, "name").unwrap_or_else(|| "Scheduled task".to_owned()),
        prompt: text(job, "prompt").unwrap_or_default(),
        schedule: Schedule {
            expr: text(schedule, "expr"),
            minutes: schedule.get("minutes").and_then(Value::as_u64),
            display: text(job, "schedule_display").or_else(|| text(schedule, "display")),
            kind,
        },
        paused,
        next_run_at: if paused {
            None
        } else {
            timestamp(job.get("next_run_at"))
        },
        runs: runs.remove(&id).unwrap_or_default(),
        id,
    })
}

/// A time of Hermes as RFC 3339: its own text, or a Unix time in seconds.
fn timestamp(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::String(text) if !text.is_empty() => Some(text.clone()),
        Value::Number(seconds) => seconds
            .as_f64()
            .map(|seconds| iso8601(seconds.max(0.0) as u64)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn one_off_and_finished_jobs_are_not_tasks_of_the_list() {
        let mut runs = HashMap::new();
        let once = json!({ "id": "a", "schedule": { "kind": "once" } });
        let done = json!({ "id": "b", "state": "completed", "schedule": { "kind": "cron", "expr": "0 8 * * *" } });
        assert!(recurring_task(&once, &mut runs).is_none());
        assert!(recurring_task(&done, &mut runs).is_none());
        assert!(recurring_task(&json!({ "id": "c" }), &mut runs).is_none());
    }

    #[test]
    fn a_job_becomes_a_task_with_its_schedule_and_its_runs() {
        let mut runs = HashMap::from([(
            "mail".to_owned(),
            vec![Run {
                conversation_id: "run_1".to_owned(),
                ended_at: "2026-12-01T07:00:42Z".to_owned(),
                outcome: RunOutcome::Replied,
            }],
        )]);
        let job = json!({
            "id": "mail", "name": "Morning mail", "prompt": "Summarise my mail.",
            "schedule": { "kind": "cron", "expr": "0 8 * * *", "display": "0 8 * * *" },
            "schedule_display": "every day at 08:00", "enabled": true, "state": "scheduled",
            "next_run_at": "2026-12-02T08:00:00+01:00",
        });
        let task = recurring_task(&job, &mut runs).unwrap();
        assert_eq!(task.name, "Morning mail");
        assert_eq!(task.schedule.kind, "cron");
        assert_eq!(task.schedule.expr.as_deref(), Some("0 8 * * *"));
        assert_eq!(task.schedule.display.as_deref(), Some("every day at 08:00"));
        assert!(!task.paused);
        assert_eq!(
            task.next_run_at.as_deref(),
            Some("2026-12-02T08:00:00+01:00")
        );
        assert_eq!(task.runs.len(), 1);
        assert!(runs.is_empty());
    }

    #[test]
    fn a_paused_job_is_a_paused_task_without_a_next_run() {
        let job = json!({
            "id": "weekly", "schedule": { "kind": "interval", "minutes": 120 },
            "enabled": false, "state": "paused", "next_run_at": 1_796_000_000,
        });
        let task = recurring_task(&job, &mut HashMap::new()).unwrap();
        assert!(task.paused);
        assert_eq!(task.next_run_at, None);
        assert_eq!(task.schedule.minutes, Some(120));
        assert_eq!(task.name, "Scheduled task");
    }

    #[test]
    fn a_time_of_hermes_is_text_or_seconds() {
        assert_eq!(
            timestamp(Some(&json!("2026-12-02T08:00:00Z"))).as_deref(),
            Some("2026-12-02T08:00:00Z")
        );
        assert_eq!(
            timestamp(Some(&json!(0))).as_deref(),
            Some("1970-01-01T00:00:00Z")
        );
        assert_eq!(timestamp(Some(&json!(null))), None);
        assert_eq!(timestamp(None), None);
    }
}
