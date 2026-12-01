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
    routing::{delete, get, post},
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
        [Notification::scheduled("local-run1")]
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
        [Notification::scheduled("local-run1")]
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
        [Notification::scheduled("local-run2")]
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
