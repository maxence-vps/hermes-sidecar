//! Tests of the watch over Hermes's scheduled (cron) runs, against a fake Hermes and a fake sender.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};

use axum::{
    Json, Router,
    extract::{Path, RawQuery, State},
    routing::get,
};
use hermes_sidecar::{
    Config,
    cron_watch::CronWatch,
    db,
    hermes::HermesClient,
    push::{Device, Environment, Notification, NotificationKind, Platform, Push, PushSender},
    stream::StreamRelay,
};
use serde_json::{Value, json};
use sqlx::SqlitePool;
use tempfile::TempDir;
use tokio::net::TcpListener;

mod common;

use common::FakeSender;

/// What the fake Hermes serves: its sessions, the messages of each, and the queries it got.
#[derive(Default)]
struct FakeHermes {
    sessions: Mutex<Vec<Value>>,
    messages: Mutex<HashMap<String, Vec<Value>>>,
    queries: Mutex<Vec<String>>,
}

impl FakeHermes {
    fn add(&self, session: Value) {
        self.sessions.lock().unwrap().insert(0, session);
    }

    fn reply(&self, session_id: &str, text: &str) {
        self.messages.lock().unwrap().insert(
            session_id.to_owned(),
            vec![
                json!({ "id": "1", "role": "user", "content": "Remind Pierre" }),
                json!({ "id": "2", "role": "assistant", "content": text }),
            ],
        );
    }
}

/// Like Hermes: a page of `limit` sessions from `offset`, then the pinned ones it missed, and
/// `has_more` when the page is full without counting those.
async fn list_sessions(
    State(fake): State<Arc<FakeHermes>>,
    RawQuery(query): RawQuery,
) -> Json<Value> {
    let query = query.unwrap_or_default();
    let param = |name: &str| {
        query
            .split('&')
            .find_map(|pair| pair.strip_prefix(name)?.strip_prefix('=')?.parse().ok())
    };
    let (limit, offset): (usize, usize) =
        (param("limit").unwrap_or(50), param("offset").unwrap_or(0));
    fake.queries.lock().unwrap().push(query);
    let sessions = fake.sessions.lock().unwrap().clone();
    let mut data: Vec<Value> = sessions.iter().skip(offset).take(limit).cloned().collect();
    let windowed = data.iter().filter(|s| s["pinned"] != true).count();
    for session in sessions {
        if session["pinned"] == true && !data.iter().any(|s| s["id"] == session["id"]) {
            data.push(session);
        }
    }
    Json(json!({ "object": "list", "data": data, "has_more": windowed >= limit }))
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
    Json(json!({ "object": "list", "session_id": id, "data": data }))
}

struct Setup {
    hermes: Arc<FakeHermes>,
    hermes_client: HermesClient,
    push: Push,
    pool: SqlitePool,
    sender: Arc<FakeSender>,
    _dir: TempDir,
}

impl Setup {
    /// A new watch over the same database, as after a restart of the sidecar.
    fn watch(&self) -> CronWatch {
        CronWatch::new(
            self.hermes_client.clone(),
            self.push.clone(),
            self.pool.clone(),
            StreamRelay::default(),
        )
    }

    fn notified(&self) -> Vec<String> {
        self.notifications()
            .into_iter()
            .map(|notification| {
                assert_eq!(notification.kind, NotificationKind::Scheduled);
                notification.session_id
            })
            .collect()
    }

    fn notifications(&self) -> Vec<Notification> {
        self.sender.sent().into_iter().map(|(_, n)| n).collect()
    }
}

async fn setup() -> Setup {
    let hermes = Arc::new(FakeHermes::default());
    let app = Router::new()
        .route("/api/sessions", get(list_sessions))
        .route("/api/sessions/{id}/messages", get(session_messages))
        .with_state(Arc::clone(&hermes));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sidecar.db");
    let config = Config::from_lookup(|name| match name {
        "API_SERVER_KEY" => Some("test-key".to_owned()),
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
        hermes_client: HermesClient::new(&config),
        push,
        pool,
        sender,
        _dir: dir,
    }
}

fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs_f64()
}

fn cron_session(id: &str, ended_at: Option<f64>, end_reason: Option<&str>) -> Value {
    json!({
        "id": id,
        "source": "cron",
        "started_at": now() - 30.0,
        "ended_at": ended_at,
        "end_reason": end_reason,
    })
}

#[tokio::test]
async fn the_first_poll_only_records_the_existing_runs() {
    let setup = setup().await;
    setup.hermes.add(cron_session(
        "old_run",
        Some(now() - 60.0),
        Some("cron_complete"),
    ));
    setup
        .hermes
        .reply("old_run", "Time to book the appointment.");

    let watch = setup.watch();
    watch.poll().await.unwrap();
    assert!(setup.notified().is_empty());

    setup
        .hermes
        .add(cron_session("new_run", Some(now()), Some("cron_complete")));
    setup
        .hermes
        .reply("new_run", "Pierre, it is time to call the doctor.");
    watch.poll().await.unwrap();
    watch.poll().await.unwrap();
    assert_eq!(setup.notified(), ["new_run"]);

    let queries = setup.hermes.queries.lock().unwrap().clone();
    assert!(
        queries.iter().all(|q| q.contains("source=cron")),
        "{queries:?}"
    );
}

#[tokio::test]
async fn a_run_is_notified_once_it_ends() {
    let setup = setup().await;
    let watch = setup.watch();
    watch.poll().await.unwrap();

    setup.hermes.add(cron_session("running", None, None));
    watch.poll().await.unwrap();
    assert!(setup.notified().is_empty());

    *setup.hermes.sessions.lock().unwrap() =
        vec![cron_session("running", Some(now()), Some("cron_complete"))];
    setup.hermes.reply("running", "Done: 3 new issues.");
    watch.poll().await.unwrap();
    assert_eq!(setup.notified(), ["running"]);
}

#[tokio::test]
async fn silent_failed_and_old_runs_notify_nobody() {
    let setup = setup().await;
    let watch = setup.watch();
    watch.poll().await.unwrap();

    setup
        .hermes
        .add(cron_session("silent", Some(now()), Some("cron_complete")));
    setup.hermes.reply("silent", "[SILENT] Nothing changed.");
    setup.hermes.add(cron_session(
        "failed",
        Some(now()),
        Some("cron_incomplete_no_output"),
    ));
    setup.hermes.add(cron_session(
        "while_down",
        Some(now() - 2.0 * 3600.0),
        Some("cron_complete"),
    ));
    setup.hermes.reply("while_down", "Yesterday's report.");
    setup.hermes.add(json!({
        "id": "from_the_app", "source": "api_server", "ended_at": now(), "end_reason": "cron_complete",
    }));
    watch.poll().await.unwrap();
    assert!(setup.notified().is_empty());
}

#[tokio::test]
async fn a_run_without_readable_messages_still_notifies() {
    let setup = setup().await;
    let watch = setup.watch();
    watch.poll().await.unwrap();

    setup.hermes.add(cron_session(
        "no_messages",
        Some(now()),
        Some("cron_complete"),
    ));
    watch.poll().await.unwrap();
    assert_eq!(setup.notified(), ["no_messages"]);
    // Nothing to preview: the generic text.
    assert_eq!(
        setup.notifications(),
        [Notification::scheduled("no_messages")]
    );
}

#[tokio::test]
async fn a_run_shows_its_title_and_a_preview_of_its_reply() {
    let setup = setup().await;
    let watch = setup.watch();
    watch.poll().await.unwrap();

    let mut run = cron_session("titled", Some(now()), Some("cron_complete"));
    run["title"] = json!("Report · Dec 01 08:00");
    setup.hermes.add(run);
    setup
        .hermes
        .reply("titled", "## Summary\n\n- **3** new issues");
    setup
        .hermes
        .add(cron_session("untitled", Some(now()), Some("cron_complete")));
    setup.hermes.reply("untitled", "Time to call the doctor.");
    watch.poll().await.unwrap();

    let notifications = setup.notifications();
    let shown: Vec<(&str, &str, &str)> = notifications
        .iter()
        .map(|n| (n.session_id.as_str(), n.title(), n.body()))
        .collect();
    assert_eq!(
        shown,
        [
            ("untitled", "Hermes", "Time to call the doctor."),
            ("titled", "Report · Dec 01 08:00", "Summary 3 new issues"),
        ]
    );
    let payload = notifications[1].payload();
    assert_eq!(payload["aps"]["thread-id"], "titled");
    assert_eq!(payload["session_id"], "titled");
}

#[tokio::test]
async fn the_baseline_and_seen_runs_survive_a_restart() {
    let setup = setup().await;
    setup
        .hermes
        .add(cron_session("before", Some(now()), Some("cron_complete")));
    setup.watch().poll().await.unwrap();

    setup.hermes.add(cron_session(
        "during_restart",
        Some(now()),
        Some("cron_complete"),
    ));
    setup
        .hermes
        .reply("during_restart", "Reminder: dentist at 3 pm.");
    let restarted = setup.watch();
    restarted.poll().await.unwrap();
    assert_eq!(setup.notified(), ["during_restart"]);
}

#[tokio::test]
async fn an_unreachable_hermes_does_not_count_as_the_first_poll() {
    let setup = setup().await;
    let dead = {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let config = Config::from_lookup(|name| match name {
            "API_SERVER_KEY" => Some("test-key".to_owned()),
            "HERMES_URL" => Some(format!("http://{addr}")),
            "DATABASE_PATH" => Some("/unused/sidecar.db".to_owned()),
            _ => None,
        })
        .unwrap();
        CronWatch::new(
            HermesClient::new(&config),
            setup.push.clone(),
            setup.pool.clone(),
            StreamRelay::default(),
        )
    };
    assert!(dead.poll().await.is_err());

    // Still the first poll: an existing run is recorded, not notified.
    setup
        .hermes
        .add(cron_session("existing", Some(now()), Some("cron_complete")));
    setup.watch().poll().await.unwrap();
    assert!(setup.notified().is_empty());
}

/// A cron run that ended `age` seconds ago with a reply.
fn finished(setup: &Setup, id: &str, age: f64) {
    setup
        .hermes
        .add(cron_session(id, Some(now() - age), Some("cron_complete")));
    setup.hermes.reply(id, "Here is the report.");
}

async fn seen_count(pool: &SqlitePool) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM seen_cron_sessions")
        .fetch_one(pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn more_runs_than_a_page_are_all_notified_once() {
    let setup = setup().await;
    let watch = setup.watch();
    watch.poll().await.unwrap();

    for index in 0..120 {
        finished(&setup, &format!("run_{index:03}"), 5.0);
    }
    watch.poll().await.unwrap();
    let mut notified = setup.notified();
    notified.sort();
    let expected: Vec<String> = (0..120).map(|index| format!("run_{index:03}")).collect();
    assert_eq!(notified, expected);

    // Nothing new: one request, and nobody is notified again.
    setup.hermes.queries.lock().unwrap().clear();
    watch.poll().await.unwrap();
    let queries = setup.hermes.queries.lock().unwrap().clone();
    assert_eq!(queries, ["source=cron&limit=50&offset=0"]);
    assert_eq!(setup.notified().len(), 120);
}

#[tokio::test]
async fn the_first_poll_records_the_older_pages_too() {
    let setup = setup().await;
    for index in 0..70 {
        finished(&setup, &format!("old_{index:02}"), 5.0);
    }
    let watch = setup.watch();
    watch.poll().await.unwrap();
    assert_eq!(seen_count(&setup.pool).await, 70);

    // A new run pushes old ones to the second page: they stay quiet.
    finished(&setup, "new_run", 1.0);
    watch.poll().await.unwrap();
    assert_eq!(setup.notified(), ["new_run"]);
}

#[tokio::test]
async fn a_pinned_old_run_beyond_the_page_notifies_nobody() {
    let setup = setup().await;
    let watch = setup.watch();
    watch.poll().await.unwrap();

    // Pinned after the first poll, and older than the page: Hermes adds it to every page.
    let mut pinned = cron_session("pinned_old", Some(now() - 86_400.0), Some("cron_complete"));
    pinned["pinned"] = json!(true);
    setup.hermes.sessions.lock().unwrap().push(pinned);
    setup.hermes.reply("pinned_old", "Last week's report.");
    for index in 0..60 {
        finished(&setup, &format!("run_{index:02}"), 5.0);
    }
    watch.poll().await.unwrap();
    watch.poll().await.unwrap();
    let notified = setup.notified();
    assert_eq!(notified.len(), 60);
    assert!(!notified.contains(&"pinned_old".to_owned()));
}

#[tokio::test]
async fn the_last_reply_decides_whether_a_run_is_silent() {
    let setup = setup().await;
    let watch = setup.watch();
    watch.poll().await.unwrap();

    setup.hermes.add(cron_session(
        "then_silent",
        Some(now()),
        Some("cron_complete"),
    ));
    setup.hermes.messages.lock().unwrap().insert(
        "then_silent".to_owned(),
        vec![
            json!({ "id": "1", "role": "user", "content": "Check the inbox" }),
            json!({ "id": "2", "role": "assistant", "content": "Let me look.", "tool_calls": [{}] }),
            json!({ "id": "3", "role": "tool", "content": "[]" }),
            json!({ "id": "4", "role": "assistant", "content": [
                { "type": "text", "text": "Nothing new.\n\n`[ SILENT ]`" },
            ]}),
        ],
    );
    setup.hermes.add(cron_session(
        "then_spoke",
        Some(now()),
        Some("cron_complete"),
    ));
    setup.hermes.messages.lock().unwrap().insert(
        "then_spoke".to_owned(),
        vec![
            json!({ "id": "1", "role": "assistant", "content": "[SILENT]" }),
            json!({ "id": "2", "role": "user", "content": "Check again" }),
            json!({ "id": "3", "role": "assistant", "content": "Two new emails." }),
        ],
    );
    watch.poll().await.unwrap();
    assert_eq!(setup.notified(), ["then_spoke"]);
}

#[tokio::test]
async fn two_watches_at_once_notify_once() {
    let setup = setup().await;
    setup.watch().poll().await.unwrap();

    for index in 0..20 {
        finished(&setup, &format!("run_{index:02}"), 5.0);
    }
    let (first, second) = (setup.watch(), setup.watch());
    let (a, b) = tokio::join!(first.poll(), second.poll());
    a.unwrap();
    b.unwrap();
    assert_eq!(setup.notified().len(), 20);
}

#[tokio::test]
async fn old_seen_runs_are_forgotten_and_stay_quiet() {
    let setup = setup().await;
    finished(&setup, "last_year", 3.0 * 3600.0);
    finished(&setup, "recent", 3.0 * 3600.0);
    setup.watch().poll().await.unwrap();
    sqlx::query("UPDATE seen_cron_sessions SET seen_at = '2025-11-30T13:00:00Z' WHERE session_id = 'last_year'")
        .execute(&setup.pool)
        .await
        .unwrap();
    *setup.hermes.sessions.lock().unwrap() = Vec::new();

    // A restarted watch prunes on its first poll.
    let watch = setup.watch();
    watch.poll().await.unwrap();
    let left: Vec<String> = sqlx::query_scalar("SELECT session_id FROM seen_cron_sessions")
        .fetch_all(&setup.pool)
        .await
        .unwrap();
    assert_eq!(left, ["recent"]);

    // Hermes lists the forgotten run again: recorded again, too old to notify.
    finished(&setup, "last_year", 3.0 * 3600.0);
    watch.poll().await.unwrap();
    assert!(setup.notified().is_empty());
    assert_eq!(seen_count(&setup.pool).await, 2);
}

#[tokio::test]
async fn a_run_id_cannot_change_the_hermes_route() {
    let setup = setup().await;
    let watch = setup.watch();
    watch.poll().await.unwrap();

    // Valid ids, but `?`, `#` and `%2e%2e` would leave `/api/sessions/{id}/messages` unencoded.
    for (id, reply) in [
        ("silent?source=api_server", "[SILENT]"),
        ("%2e%2e", "[SILENT]"),
        ("spoke#fragment", "Two new emails."),
    ] {
        setup
            .hermes
            .add(cron_session(id, Some(now()), Some("cron_complete")));
        setup.hermes.reply(id, reply);
    }
    watch.poll().await.unwrap();
    assert_eq!(setup.notified(), ["spoke#fragment"]);
    let queries = setup.hermes.queries.lock().unwrap().clone();
    assert!(
        queries.iter().all(|q| q.starts_with("source=cron&")),
        "{queries:?}"
    );
}
