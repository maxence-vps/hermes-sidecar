//! Runs delivered into the Conversation that asked for them: a one-off Scheduled Task created
//! during a relayed turn is linked to that Conversation, and its Run is delivered there by the cron
//! watch. A recurring task is never linked.

use std::{
    collections::HashMap,
    convert::Infallible,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{
    Json, Router,
    body::{Body, Bytes},
    extract::{Path, State},
    http::{Request, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{delete, get, patch, post},
};
use futures_util::stream;
use hermes_sidecar::{
    AppState, Config,
    cron_watch::CronWatch,
    db,
    hermes::HermesClient,
    push::{Device, Environment, Notification, NotificationKind, Platform, Push, PushSender},
    router,
    stream::StreamRelay,
};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use sqlx::SqlitePool;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tower::ServiceExt;

mod common;

use common::FakeSender;

const KEY: &str = "test-key";
const CONVERSATION: &str = "api_1795000000_conv";
const PROMPT: &str = "Envoie à Pierre ce rappel : appeler l'ORL.";

/// A fake Hermes: cron jobs, sessions with their messages, chat turns (which may create a job, as
/// the `cronjob` tool does) and session deletions.
#[derive(Default)]
struct FakeHermes {
    jobs: Mutex<Vec<Value>>,
    sessions: Mutex<Vec<Value>>,
    messages: Mutex<HashMap<String, Vec<Value>>>,
    /// The next chat turn calls the `cronjob` tool and creates this job.
    job_to_create: Mutex<Option<Value>>,
    /// Sessions whose chat answers 404.
    missing: Mutex<Vec<String>>,
    chats: Mutex<Vec<(String, String)>>,
    deleted: Mutex<Vec<String>>,
    /// Sessions whose deletion fails.
    undeletable: Mutex<Vec<String>>,
    /// Answers a change with `{"ok": true}` instead of the job.
    terse: Mutex<bool>,
}

impl FakeHermes {
    fn add_job(&self, id: &str, name: &str, prompt: &str) {
        self.jobs.lock().unwrap().push(json!({
            "id": id, "name": name, "prompt": prompt, "state": "scheduled",
            "schedule": { "kind": "once" },
        }));
    }

    /// A cron run of `prompt` that just ended with `reply`.
    fn add_run(&self, id: &str, prompt: &str, reply: &str) {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs_f64();
        self.sessions.lock().unwrap().insert(
            0,
            json!({ "id": id, "source": "cron", "ended_at": now, "end_reason": "cron_complete" }),
        );
        let instructions = format!(
            "[IMPORTANT: You are running as a scheduled cron job. DELIVERY: …]\n\n{prompt}"
        );
        self.messages.lock().unwrap().insert(
            id.to_owned(),
            vec![
                json!({ "id": "1", "role": "user", "content": instructions }),
                json!({ "id": "2", "role": "assistant", "content": reply }),
            ],
        );
    }
}

async fn list_jobs(State(fake): State<Arc<FakeHermes>>) -> Json<Value> {
    Json(json!({ "jobs": fake.jobs.lock().unwrap().clone() }))
}

/// Like Hermes: applies the fields it knows, refuses a schedule it cannot read.
async fn patch_job(
    State(fake): State<Arc<FakeHermes>>,
    Path(id): Path<String>,
    Json(change): Json<Value>,
) -> Response {
    if change["schedule"] == "nonsense" {
        let error = json!({ "error": "Invalid schedule 'nonsense'" });
        return (StatusCode::BAD_REQUEST, Json(error)).into_response();
    }
    let mut jobs = fake.jobs.lock().unwrap();
    let Some(job) = jobs.iter_mut().find(|job| job["id"] == id.as_str()) else {
        return job_not_found();
    };
    for field in ["name", "prompt"] {
        if let Some(value) = change.get(field) {
            job[field] = value.clone();
        }
    }
    if let Some(schedule) = change["schedule"].as_str() {
        job["schedule"] = json!({ "kind": "cron", "expr": schedule, "display": schedule });
        job["schedule_display"] = json!(schedule);
    }
    Json(json!({ "job": job.clone() })).into_response()
}

fn job_not_found() -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(json!({ "error": "Job not found" })),
    )
        .into_response()
}

fn set_paused(fake: &FakeHermes, id: &str, paused: bool) -> Response {
    let mut jobs = fake.jobs.lock().unwrap();
    let Some(job) = jobs.iter_mut().find(|job| job["id"] == id) else {
        return job_not_found();
    };
    job["enabled"] = json!(!paused);
    job["state"] = json!(if paused { "paused" } else { "scheduled" });
    if *fake.terse.lock().unwrap() {
        return Json(json!({ "ok": true })).into_response();
    }
    Json(json!({ "job": job.clone() })).into_response()
}

async fn pause_job(State(fake): State<Arc<FakeHermes>>, Path(id): Path<String>) -> Response {
    set_paused(&fake, &id, true)
}

async fn resume_job(State(fake): State<Arc<FakeHermes>>, Path(id): Path<String>) -> Response {
    set_paused(&fake, &id, false)
}

async fn delete_job(State(fake): State<Arc<FakeHermes>>, Path(id): Path<String>) -> Response {
    let mut jobs = fake.jobs.lock().unwrap();
    let before = jobs.len();
    jobs.retain(|job| job["id"] != id.as_str());
    if jobs.len() == before {
        return job_not_found();
    }
    Json(json!({ "ok": true })).into_response()
}

async fn list_sessions(State(fake): State<Arc<FakeHermes>>) -> Json<Value> {
    let data = fake.sessions.lock().unwrap().clone();
    Json(json!({ "object": "list", "data": data, "has_more": false }))
}

async fn session_messages(
    State(fake): State<Arc<FakeHermes>>,
    Path(id): Path<String>,
) -> Json<Value> {
    let data = fake
        .messages
        .lock()
        .unwrap()
        .get(&id)
        .cloned()
        .unwrap_or_default();
    Json(json!({ "object": "list", "data": data }))
}

async fn delete_session(State(fake): State<Arc<FakeHermes>>, Path(id): Path<String>) -> StatusCode {
    if fake.undeletable.lock().unwrap().contains(&id) {
        return StatusCode::INTERNAL_SERVER_ERROR;
    }
    fake.deleted.lock().unwrap().push(id.clone());
    fake.sessions
        .lock()
        .unwrap()
        .retain(|s| s["id"] != id.as_str());
    StatusCode::NO_CONTENT
}

async fn chat_stream(
    State(fake): State<Arc<FakeHermes>>,
    Path(id): Path<String>,
    body: Bytes,
) -> Response {
    if fake.missing.lock().unwrap().contains(&id) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let request: Value = serde_json::from_slice(&body).unwrap();
    fake.chats.lock().unwrap().push((
        id,
        request["message"].as_str().unwrap_or_default().to_owned(),
    ));
    let mut events = vec!["event: run.started\ndata: {}\n\n".to_owned()];
    if let Some(job) = fake.job_to_create.lock().unwrap().take() {
        events.push(
            "event: tool.started\ndata: {\"tool_name\":\"tool_call\",\"args\":{\"name\":\"cronjob_manage\"}}\n\n"
                .to_owned(),
        );
        fake.jobs.lock().unwrap().push(job);
        events.push("event: tool.completed\ndata: {\"tool_name\":\"cronjob\"}\n\n".to_owned());
    }
    events.push("event: assistant.completed\ndata: {\"content\":\"OK\"}\n\n".to_owned());
    events.push("event: done\ndata: {}\n\n".to_owned());
    Response::builder()
        .header(header::CONTENT_TYPE, "text/event-stream")
        .body(Body::from_stream(stream::iter(
            events.into_iter().map(Ok::<_, Infallible>),
        )))
        .unwrap()
}

struct Setup {
    hermes: Arc<FakeHermes>,
    config: Config,
    pool: SqlitePool,
    sender: Arc<FakeSender>,
    push: Push,
    _dir: TempDir,
}

impl Setup {
    fn app(&self) -> Router {
        router(AppState::with_push(
            self.config.clone(),
            self.pool.clone(),
            Arc::clone(&self.sender) as Arc<dyn PushSender>,
        ))
    }

    fn watch(&self) -> CronWatch {
        CronWatch::new(
            HermesClient::new(&self.config),
            self.push.clone(),
            self.pool.clone(),
            StreamRelay::default(),
        )
    }

    async fn links(&self) -> Vec<(String, String)> {
        sqlx::query_as("SELECT job_id, session_id FROM task_conversations ORDER BY job_id")
            .fetch_all(&self.pool)
            .await
            .unwrap()
    }

    async fn link(&self, job_id: &str, session_id: &str) {
        sqlx::query(
            "INSERT INTO task_conversations (job_id, session_id, linked_at) \
             VALUES (?, ?, '2026-12-01T09:00:00Z')",
        )
        .bind(job_id)
        .bind(session_id)
        .execute(&self.pool)
        .await
        .unwrap();
    }

    /// The notifications sent, once `count` arrived (or after a while).
    async fn notifications(&self, count: usize) -> Vec<Notification> {
        for _ in 0..100 {
            if self.sender.sent().len() >= count {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        self.sender.sent().into_iter().map(|(_, n)| n).collect()
    }
}

async fn setup() -> Setup {
    let hermes = Arc::new(FakeHermes::default());
    let app = Router::new()
        .route("/api/jobs", get(list_jobs))
        .route("/api/jobs/{id}", patch(patch_job).delete(delete_job))
        .route("/api/jobs/{id}/pause", post(pause_job))
        .route("/api/jobs/{id}/resume", post(resume_job))
        .route("/api/sessions", get(list_sessions))
        .route("/api/sessions/{id}", delete(delete_session))
        .route("/api/sessions/{id}/messages", get(session_messages))
        .route("/api/sessions/{id}/chat/stream", post(chat_stream))
        .with_state(Arc::clone(&hermes));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sidecar.db");
    let config = Config::from_lookup(|name| match name {
        "API_SERVER_KEY" => Some(KEY.to_owned()),
        "HERMES_URL" => Some(format!("http://{addr}")),
        "DATABASE_PATH" => Some(path.to_str().unwrap().to_owned()),
        _ => None,
    })
    .unwrap();
    let pool = db::open(&config.database_path).await.unwrap();
    let sender = Arc::new(FakeSender::default());
    let push = Push::new(Arc::clone(&sender) as Arc<dyn PushSender>, pool.clone());
    push.register(&Device {
        token: "ab".repeat(32),
        platform: Platform::Ios,
        environment: Environment::Production,
    })
    .await
    .unwrap();
    Setup {
        hermes,
        config,
        pool,
        sender,
        push,
        _dir: dir,
    }
}

/// The notification of Run `id`, which has no title and ended with `reply`.
fn run_notification(id: &str, reply: &str) -> Notification {
    Notification::scheduled(id).with_content(None, Some(reply))
}

/// Sends a message in `session_id` through the sidecar and reads the whole turn.
async fn send(app: &Router, session_id: &str, message: &str) {
    let request = Request::post(format!("/sessions/{session_id}/chat/stream"))
        .header(header::AUTHORIZATION, format!("Bearer {KEY}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(json!({ "message": message }).to_string()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    response.into_body().collect().await.unwrap();
}

/// Waits until the links table holds `count` rows (the link is written after the turn ends).
async fn wait_for_links(setup: &Setup, count: usize) -> Vec<(String, String)> {
    for _ in 0..100 {
        if setup.links().await.len() >= count {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    setup.links().await
}

#[tokio::test]
async fn a_job_created_during_a_turn_is_linked_to_its_conversation() {
    let setup = setup().await;
    setup.hermes.add_job("old_job", "Old", "Something else");
    *setup.hermes.job_to_create.lock().unwrap() = Some(json!({
        "id": "job_orl", "name": "Rappel ORL", "prompt": PROMPT, "schedule": { "kind": "once" },
    }));

    send(
        &setup.app(),
        CONVERSATION,
        "Rappelle-moi d'appeler l'ORL à 14h",
    )
    .await;

    assert_eq!(
        wait_for_links(&setup, 1).await,
        [("job_orl".to_owned(), CONVERSATION.to_owned())]
    );
}

#[tokio::test]
async fn a_recurring_task_is_not_linked() {
    let setup = setup().await;
    *setup.hermes.job_to_create.lock().unwrap() = Some(json!({
        "id": "job_daily", "name": "Résumé du matin", "prompt": "Résume les issues ouvertes.",
        "schedule": { "kind": "cron", "expr": "0 8 * * *" },
    }));

    send(
        &setup.app(),
        CONVERSATION,
        "Tous les matins à 8h, résume-moi les issues",
    )
    .await;

    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(setup.links().await.is_empty());
}

#[tokio::test]
async fn a_turn_without_the_cron_tool_links_nothing() {
    let setup = setup().await;
    send(&setup.app(), CONVERSATION, "Hello").await;
    // A job created meanwhile elsewhere (dashboard, another client) is not this turn's.
    setup.hermes.add_job("job_elsewhere", "Elsewhere", "x");
    send(&setup.app(), CONVERSATION, "Hello again").await;

    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(setup.links().await.is_empty());
}

#[tokio::test]
async fn a_linked_run_is_delivered_into_its_conversation() {
    let setup = setup().await;
    setup.hermes.add_job("job_orl", "Rappel ORL", PROMPT);
    setup.link("job_orl", CONVERSATION).await;
    let watch = setup.watch();
    watch.poll().await.unwrap();

    setup.hermes.add_run(
        "local-run1",
        PROMPT,
        "Pierre, c'est l'heure d'appeler l'ORL.",
    );
    watch.poll().await.unwrap();

    let chats = setup.hermes.chats.lock().unwrap().clone();
    assert_eq!(chats.len(), 1);
    let (session, message) = &chats[0];
    assert_eq!(session, CONVERSATION);
    assert!(
        message.starts_with("[SCHEDULED TASK: Rappel ORL]\n"),
        "{message}"
    );
    assert!(message.ends_with("Pierre, c'est l'heure d'appeler l'ORL."));
    assert_eq!(*setup.hermes.deleted.lock().unwrap(), ["local-run1"]);

    // The delivery turn notifies a reply in the conversation, not a message in the run.
    let notifications = setup.notifications(1).await;
    assert_eq!(notifications, [Notification::reply(CONVERSATION)]);
    assert_eq!(notifications[0].kind, NotificationKind::Reply);
}

#[tokio::test]
async fn a_run_whose_conversation_is_gone_is_notified_as_before() {
    let setup = setup().await;
    setup.hermes.add_job("job_orl", "Rappel ORL", PROMPT);
    setup.link("job_orl", CONVERSATION).await;
    setup
        .hermes
        .missing
        .lock()
        .unwrap()
        .push(CONVERSATION.to_owned());
    let watch = setup.watch();
    watch.poll().await.unwrap();

    setup.hermes.add_run("local-run1", PROMPT, "Appelle l'ORL.");
    watch.poll().await.unwrap();

    assert!(setup.hermes.deleted.lock().unwrap().is_empty());
    assert_eq!(
        setup.notifications(1).await,
        [run_notification("local-run1", "Appelle l'ORL.")]
    );
}

#[tokio::test]
async fn a_link_to_a_job_hermes_no_longer_has_is_dropped() {
    let setup = setup().await;
    setup.link("job_gone", CONVERSATION).await;
    let watch = setup.watch();
    watch.poll().await.unwrap();

    setup.hermes.add_run("local-run1", PROMPT, "Appelle l'ORL.");
    watch.poll().await.unwrap();

    assert!(setup.links().await.is_empty());
    assert!(setup.hermes.chats.lock().unwrap().is_empty());
    assert_eq!(
        setup.notifications(1).await,
        [run_notification("local-run1", "Appelle l'ORL.")]
    );
}

#[tokio::test]
async fn an_unlinked_run_stays_in_its_own_session() {
    let setup = setup().await;
    setup.hermes.add_job("job_orl", "Rappel ORL", PROMPT);
    setup.link("job_orl", CONVERSATION).await;
    setup
        .hermes
        .add_job("job_other", "Other", "Résume les issues ouvertes.");
    let watch = setup.watch();
    watch.poll().await.unwrap();

    setup
        .hermes
        .add_run("local-run2", "Résume les issues ouvertes.", "3 issues.");
    watch.poll().await.unwrap();

    assert!(setup.hermes.chats.lock().unwrap().is_empty());
    assert!(setup.hermes.deleted.lock().unwrap().is_empty());
    assert_eq!(
        setup.notifications(1).await,
        [run_notification("local-run2", "3 issues.")]
    );
}

#[tokio::test]
async fn a_silent_linked_run_delivers_nothing() {
    let setup = setup().await;
    setup.hermes.add_job("job_orl", "Rappel ORL", PROMPT);
    setup.link("job_orl", CONVERSATION).await;
    let watch = setup.watch();
    watch.poll().await.unwrap();

    setup.hermes.add_run("local-run1", PROMPT, "[SILENT]");
    watch.poll().await.unwrap();

    assert!(setup.hermes.chats.lock().unwrap().is_empty());
    assert!(setup.notifications(0).await.is_empty());
}

// Runs of recurring Scheduled Tasks, linked to their task and listed by `GET /scheduled-tasks`.

const MAIL_PROMPT: &str = "Summarise the unread mail in five points.";

impl FakeHermes {
    fn add_recurring_job(&self, id: &str, name: &str, prompt: &str) {
        self.jobs.lock().unwrap().push(json!({
            "id": id, "name": name, "prompt": prompt, "state": "scheduled", "enabled": true,
            "schedule": { "kind": "cron", "expr": "0 8 * * *", "display": "0 8 * * *" },
            "schedule_display": "0 8 * * *", "next_run_at": "2026-12-02T08:00:00+00:00",
        }));
    }

    /// A Run of the task `name` (its title, as Hermes sets it) with `prompt`, that just ended.
    fn add_titled_run(&self, id: &str, name: &str, prompt: &str) {
        self.add_run(id, prompt, "Here is the result.");
        let mut sessions = self.sessions.lock().unwrap();
        sessions[0]["title"] = json!(format!("{name} · Dec 01 08:00"));
    }

    fn change_job(&self, id: &str, name: &str, prompt: &str) {
        for job in self.jobs.lock().unwrap().iter_mut() {
            if job["id"] == id {
                job["name"] = json!(name);
                job["prompt"] = json!(prompt);
            }
        }
    }
}

/// `GET path` on the sidecar, with the key.
async fn get_json(app: &Router, path: &str) -> (StatusCode, Value) {
    let request = Request::get(path)
        .header(header::AUTHORIZATION, format!("Bearer {KEY}"))
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

/// The ids of the Runs of each task in the answer of `GET /scheduled-tasks`, by task id.
fn runs_by_task(tasks: &Value) -> Vec<(String, Vec<String>)> {
    tasks
        .as_array()
        .unwrap()
        .iter()
        .map(|task| {
            let runs = task["runs"]
                .as_array()
                .unwrap()
                .iter()
                .map(|run| run["conversation_id"].as_str().unwrap().to_owned())
                .collect();
            (task["id"].as_str().unwrap().to_owned(), runs)
        })
        .collect()
}

#[tokio::test]
async fn the_runs_of_a_recurring_task_are_listed_under_it() {
    let setup = setup().await;
    setup.hermes.add_job("job_orl", "Rappel ORL", PROMPT);
    setup
        .hermes
        .add_recurring_job("job_mail", "Morning mail", MAIL_PROMPT);
    let watch = setup.watch();
    watch.poll().await.unwrap();

    setup
        .hermes
        .add_titled_run("run_1", "Morning mail", MAIL_PROMPT);
    watch.poll().await.unwrap();
    setup
        .hermes
        .add_titled_run("run_2", "Morning mail", MAIL_PROMPT);
    watch.poll().await.unwrap();

    let (status, tasks) = get_json(&setup.app(), "/scheduled-tasks").await;
    assert_eq!(status, StatusCode::OK);
    // The one-off task is not listed.
    assert_eq!(tasks.as_array().unwrap().len(), 1);
    let task = &tasks[0];
    assert_eq!(task["id"], "job_mail");
    assert_eq!(task["name"], "Morning mail");
    assert_eq!(task["prompt"], MAIL_PROMPT);
    assert_eq!(task["schedule"]["kind"], "cron");
    assert_eq!(task["schedule"]["expr"], "0 8 * * *");
    assert_eq!(task["paused"], false);
    assert_eq!(task["next_run_at"], "2026-12-02T08:00:00+00:00");
    let runs = task["runs"].as_array().unwrap();
    assert_eq!(runs.len(), 2);
    assert_eq!(runs[0]["outcome"], "replied");
    assert!(runs[0]["ended_at"].as_str().unwrap().ends_with('Z'));
    let mut ids: Vec<&str> = runs
        .iter()
        .map(|r| r["conversation_id"].as_str().unwrap())
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, ["run_1", "run_2"]);
    // No text of a message in the answer.
    assert!(!tasks.to_string().contains("Here is the result."));
}

#[tokio::test]
async fn runs_stay_under_their_task_when_it_is_renamed_and_its_prompt_changes() {
    let setup = setup().await;
    setup
        .hermes
        .add_recurring_job("job_mail", "Morning mail", MAIL_PROMPT);
    let watch = setup.watch();
    watch.poll().await.unwrap();
    setup
        .hermes
        .add_titled_run("run_1", "Morning mail", MAIL_PROMPT);
    watch.poll().await.unwrap();

    setup.hermes.change_job(
        "job_mail",
        "Mail digest",
        "Summarise the mail in three points.",
    );
    setup.hermes.add_titled_run(
        "run_2",
        "Mail digest",
        "Summarise the mail in three points.",
    );
    watch.poll().await.unwrap();

    let (_, tasks) = get_json(&setup.app(), "/scheduled-tasks").await;
    assert_eq!(tasks[0]["name"], "Mail digest");
    let mut runs = runs_by_task(&tasks).remove(0).1;
    runs.sort_unstable();
    assert_eq!(runs, ["run_1", "run_2"]);
}

#[tokio::test]
async fn two_tasks_with_the_same_prompt_are_told_apart_by_their_name() {
    let setup = setup().await;
    setup
        .hermes
        .add_recurring_job("job_am", "Report 8:00", "Write the report.");
    setup
        .hermes
        .add_recurring_job("job_pm", "Report 18:00", "Write the report.");
    let watch = setup.watch();
    watch.poll().await.unwrap();
    setup
        .hermes
        .add_titled_run("run_am", "Report 8:00", "Write the report.");
    setup
        .hermes
        .add_titled_run("run_pm", "Report 18:00", "Write the report.");
    // A Run without a title cannot be told apart: it belongs to no task.
    setup
        .hermes
        .add_run("run_unknown", "Write the report.", "Done.");
    watch.poll().await.unwrap();

    let (_, tasks) = get_json(&setup.app(), "/scheduled-tasks").await;
    assert_eq!(
        runs_by_task(&tasks),
        [
            ("job_pm".to_owned(), vec!["run_pm".to_owned()]),
            ("job_am".to_owned(), vec!["run_am".to_owned()]),
        ]
    );
}

#[tokio::test]
async fn a_run_made_before_the_watch_started_is_under_no_task() {
    let setup = setup().await;
    setup
        .hermes
        .add_recurring_job("job_mail", "Morning mail", MAIL_PROMPT);
    setup
        .hermes
        .add_titled_run("run_old", "Morning mail", MAIL_PROMPT);
    let watch = setup.watch();
    watch.poll().await.unwrap();
    watch.poll().await.unwrap();

    let (_, tasks) = get_json(&setup.app(), "/scheduled-tasks").await;
    assert_eq!(runs_by_task(&tasks), [("job_mail".to_owned(), vec![])]);
}

#[tokio::test]
async fn runs_and_tasks_that_no_longer_exist_are_forgotten() {
    let setup = setup().await;
    setup
        .hermes
        .add_recurring_job("job_mail", "Morning mail", MAIL_PROMPT);
    setup
        .hermes
        .add_recurring_job("job_gone", "Gone", "Do something else.");
    let watch = setup.watch();
    watch.poll().await.unwrap();
    setup
        .hermes
        .add_titled_run("run_1", "Morning mail", MAIL_PROMPT);
    setup
        .hermes
        .add_titled_run("run_2", "Morning mail", MAIL_PROMPT);
    setup
        .hermes
        .add_titled_run("run_gone", "Gone", "Do something else.");
    watch.poll().await.unwrap();

    // The user deleted a Run from the app, and a task from the chat.
    setup
        .hermes
        .sessions
        .lock()
        .unwrap()
        .retain(|s| s["id"] != "run_1");
    setup
        .hermes
        .jobs
        .lock()
        .unwrap()
        .retain(|job| job["id"] != "job_gone");

    let (_, tasks) = get_json(&setup.app(), "/scheduled-tasks").await;
    assert_eq!(
        runs_by_task(&tasks),
        [("job_mail".to_owned(), vec!["run_2".to_owned()])]
    );
    let left: Vec<String> = sqlx::query_scalar("SELECT session_id FROM task_runs")
        .fetch_all(&setup.pool)
        .await
        .unwrap();
    assert_eq!(left, ["run_2"]);
}

#[tokio::test]
async fn a_paused_task_is_listed_as_paused() {
    let setup = setup().await;
    setup
        .hermes
        .add_recurring_job("job_mail", "Morning mail", MAIL_PROMPT);
    {
        let mut jobs = setup.hermes.jobs.lock().unwrap();
        jobs[0]["state"] = json!("paused");
        jobs[0]["enabled"] = json!(false);
    }
    let (_, tasks) = get_json(&setup.app(), "/scheduled-tasks").await;
    assert_eq!(tasks[0]["paused"], true);
    assert_eq!(tasks[0]["next_run_at"], Value::Null);
}

#[tokio::test]
async fn the_scheduled_tasks_need_push_to_be_configured() {
    let setup = setup().await;
    let app = router(AppState::new(setup.config.clone(), setup.pool.clone()));
    let (status, body) = get_json(&app, "/scheduled-tasks").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["error"]["code"], "push_not_configured");
}

// Modifying, pausing, resuming and deleting a recurring Scheduled Task.

/// A request with the key and, when given, a JSON body.
async fn call(app: &Router, method: &str, path: &str, body: Option<Value>) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Bearer {KEY}"));
    let body = match body {
        Some(body) => {
            request = request.header(header::CONTENT_TYPE, "application/json");
            Body::from(body.to_string())
        }
        None => Body::empty(),
    };
    let response = app
        .clone()
        .oneshot(request.body(body).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

/// A recurring task with two Runs linked to it.
async fn setup_with_runs() -> Setup {
    let setup = setup().await;
    setup
        .hermes
        .add_recurring_job("job_mail", "Morning mail", MAIL_PROMPT);
    let watch = setup.watch();
    watch.poll().await.unwrap();
    setup
        .hermes
        .add_titled_run("run_1", "Morning mail", MAIL_PROMPT);
    setup
        .hermes
        .add_titled_run("run_2", "Morning mail", MAIL_PROMPT);
    watch.poll().await.unwrap();
    setup
}

#[tokio::test]
async fn a_task_is_renamed_and_keeps_its_runs() {
    let setup = setup_with_runs().await;
    let app = setup.app();
    let change = json!({ "name": "Mail digest", "schedule": "0 9 * * 1-5" });
    let (status, task) = call(&app, "PATCH", "/scheduled-tasks/job_mail", Some(change)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(task["name"], "Mail digest");
    assert_eq!(task["prompt"], MAIL_PROMPT);
    assert_eq!(task["schedule"]["expr"], "0 9 * * 1-5");
    assert_eq!(task["runs"].as_array().unwrap().len(), 2);

    let (_, tasks) = get_json(&app, "/scheduled-tasks").await;
    assert_eq!(tasks[0]["name"], "Mail digest");
    assert_eq!(tasks[0]["runs"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn a_change_hermes_refuses_is_answered_with_its_message() {
    let setup = setup_with_runs().await;
    let app = setup.app();
    let change = json!({ "schedule": "nonsense" });
    let (status, body) = call(&app, "PATCH", "/scheduled-tasks/job_mail", Some(change)).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["error"]["code"], "scheduled_task_rejected");
    assert_eq!(body["error"]["message"], "Invalid schedule 'nonsense'");

    let (_, tasks) = get_json(&app, "/scheduled-tasks").await;
    assert_eq!(tasks[0]["schedule"]["expr"], "0 8 * * *");
}

#[tokio::test]
async fn a_change_needs_a_known_field() {
    let setup = setup_with_runs().await;
    let app = setup.app();
    let (status, body) = call(&app, "PATCH", "/scheduled-tasks/job_mail", Some(json!({}))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "invalid_request");
    let unknown = json!({ "enabled": false });
    let (status, body) = call(&app, "PATCH", "/scheduled-tasks/job_mail", Some(unknown)).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["error"]["code"], "invalid_body");
}

#[tokio::test]
async fn a_task_is_paused_and_resumed_with_its_runs() {
    let setup = setup_with_runs().await;
    let app = setup.app();
    let (status, task) = call(&app, "POST", "/scheduled-tasks/job_mail/pause", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(task["paused"], true);
    assert_eq!(task["next_run_at"], Value::Null);
    assert_eq!(task["runs"].as_array().unwrap().len(), 2);

    let (status, task) = call(&app, "POST", "/scheduled-tasks/job_mail/resume", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(task["paused"], false);
    assert_eq!(task["runs"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn a_change_is_answered_with_the_task_even_when_hermes_does_not_send_it_back() {
    let setup = setup_with_runs().await;
    *setup.hermes.terse.lock().unwrap() = true;
    let app = setup.app();
    let (status, task) = call(&app, "POST", "/scheduled-tasks/job_mail/pause", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(task["id"], "job_mail");
    assert_eq!(task["paused"], true);
    assert_eq!(task["runs"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn deleting_a_task_deletes_its_runs_and_their_forks() {
    let setup = setup_with_runs().await;
    // The user replied to the first Run, then to that reply's conversation: two forks.
    {
        let mut sessions = setup.hermes.sessions.lock().unwrap();
        sessions
            .push(json!({ "id": "fork_a", "source": "api_server", "parent_session_id": "run_1" }));
        sessions
            .push(json!({ "id": "fork_b", "source": "api_server", "parent_session_id": "fork_a" }));
        sessions.push(json!({ "id": "other", "source": "api_server", "parent_session_id": null }));
    }
    let app = setup.app();
    let (status, body) = call(&app, "DELETE", "/scheduled-tasks/job_mail", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!({ "runs_deleted": 2, "runs_not_deleted": 0 }));

    let mut deleted = setup.hermes.deleted.lock().unwrap().clone();
    deleted.sort_unstable();
    assert_eq!(deleted, ["fork_a", "fork_b", "run_1", "run_2"]);
    assert!(setup.hermes.jobs.lock().unwrap().is_empty());
    let (_, tasks) = get_json(&app, "/scheduled-tasks").await;
    assert_eq!(tasks, json!([]));
    let links: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM task_runs")
        .fetch_one(&setup.pool)
        .await
        .unwrap();
    assert_eq!(links, 0);
}

#[tokio::test]
async fn a_run_that_cannot_be_deleted_is_counted_and_left_alone() {
    let setup = setup_with_runs().await;
    setup
        .hermes
        .undeletable
        .lock()
        .unwrap()
        .push("run_1".to_owned());
    let (status, body) = call(&setup.app(), "DELETE", "/scheduled-tasks/job_mail", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!({ "runs_deleted": 1, "runs_not_deleted": 1 }));
    assert_eq!(*setup.hermes.deleted.lock().unwrap(), ["run_2"]);
    // The task is gone all the same, and the Run that stays belongs to no task.
    assert!(setup.hermes.jobs.lock().unwrap().is_empty());
    let links: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM task_runs")
        .fetch_one(&setup.pool)
        .await
        .unwrap();
    assert_eq!(links, 0);
}

#[tokio::test]
async fn the_write_routes_only_know_recurring_tasks() {
    let setup = setup().await;
    setup.hermes.add_job("job_orl", "Rappel ORL", PROMPT);
    let app = setup.app();
    let rename = || Some(json!({ "name": "x" }));
    for (method, path, body) in [
        ("PATCH", "/scheduled-tasks/job_orl", rename()),
        ("PATCH", "/scheduled-tasks/unknown", rename()),
        ("POST", "/scheduled-tasks/job_orl/pause", None),
        ("POST", "/scheduled-tasks/unknown/resume", None),
        ("DELETE", "/scheduled-tasks/job_orl", None),
        ("DELETE", "/scheduled-tasks/unknown", None),
    ] {
        let (status, answer) = call(&app, method, path, body).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method} {path}");
        assert_eq!(
            answer["error"]["code"], "scheduled_task_not_found",
            "{method} {path}"
        );
    }
    // The one-off task is untouched.
    assert_eq!(setup.hermes.jobs.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn the_write_routes_need_push_to_be_configured() {
    let setup = setup().await;
    let app = router(AppState::new(setup.config.clone(), setup.pool.clone()));
    for (method, path) in [
        ("PATCH", "/scheduled-tasks/job_mail"),
        ("POST", "/scheduled-tasks/job_mail/pause"),
        ("POST", "/scheduled-tasks/job_mail/resume"),
        ("DELETE", "/scheduled-tasks/job_mail"),
    ] {
        let body = (method == "PATCH").then(|| json!({ "name": "x" }));
        let (status, answer) = call(&app, method, path, body).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{method} {path}");
        assert_eq!(answer["error"]["code"], "push_not_configured");
    }
}
