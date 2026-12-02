//! End-to-end tests of push notifications: the `/devices` routes, and the notification sent when a
//! relayed turn finishes. Apple is replaced by a fake `PushSender`.

use std::{convert::Infallible, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    body::Body,
    http::{Method, Request, StatusCode, header},
    response::Response,
    routing::{get, post},
};
use futures_util::stream;
use hermes_sidecar::{
    AppState, Config, db,
    push::{Device, Environment, Notification, Platform, PushSender, SendFuture, SendOutcome},
    router,
};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use sqlx::SqlitePool;
use tempfile::TempDir;
use tokio::{net::TcpListener, sync::Notify};
use tower::ServiceExt;

mod common;

use common::FakeSender;

const KEY: &str = "test-key";
const SESSION: &str = "20261129_090000_ab12cd";

struct TestApp {
    router: Router,
    pool: SqlitePool,
    sender: Arc<FakeSender>,
    _dir: TempDir,
}

fn config(hermes_url: &str, database_path: &str, docs: bool) -> Config {
    Config::from_lookup(|name| match name {
        "API_SERVER_KEY" => Some(KEY.to_owned()),
        "HERMES_URL" => Some(hermes_url.to_owned()),
        "DATABASE_PATH" => Some(database_path.to_owned()),
        "API_DOCS_ENABLED" => Some(docs.to_string()),
        _ => None,
    })
    .unwrap()
}

/// An app with push notifications on, over a fresh database.
async fn app_with_push(hermes_url: &str) -> TestApp {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sidecar.db");
    let config = config(hermes_url, path.to_str().unwrap(), false);
    let pool = db::open(&config.database_path).await.unwrap();
    let sender = Arc::new(FakeSender::default());
    let router = router(AppState::with_push(
        config,
        pool.clone(),
        Arc::clone(&sender) as Arc<dyn PushSender>,
    ));
    TestApp {
        router,
        pool,
        sender,
        _dir: dir,
    }
}

/// An app without push notifications, over a pool without migrations: no query may touch it.
fn app_without_push(hermes_url: &str, docs: bool) -> Router {
    let db = sqlx::sqlite::SqlitePoolOptions::new()
        .connect_lazy("sqlite::memory:")
        .unwrap();
    router(AppState::new(
        config(hermes_url, "/unused/sidecar.db", docs),
        db,
    ))
}

/// Sends an authenticated request with `body` as JSON. Returns the status and the JSON body.
async fn call(
    app: &Router,
    method: Method,
    path: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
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
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, body)
}

fn token(n: u8) -> String {
    format!("{n:02x}").repeat(32)
}

async fn register(app: &Router, token: &str, platform: &str, environment: &str) -> StatusCode {
    let body = json!({ "platform": platform, "environment": environment });
    call(app, Method::PUT, &format!("/devices/{token}"), Some(body))
        .await
        .0
}

async fn devices(pool: &SqlitePool) -> Vec<(String, String, String)> {
    sqlx::query_as("SELECT token, platform, environment FROM devices ORDER BY token")
        .fetch_all(pool)
        .await
        .unwrap()
}

/// A fake Hermes whose chat stream sends `events`, one chunk each.
async fn fake_hermes(events: &'static [&'static str]) -> String {
    let app = Router::new().route(
        "/api/sessions/{session_id}/chat/stream",
        post(move || async move {
            let body = stream::iter(events.iter().map(|event| Ok::<_, Infallible>(*event)));
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "text/event-stream")
                .body(Body::from_stream(body))
                .unwrap()
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

/// Starts a turn and reads its whole stream, as a client that stays attached.
async fn run_turn(app: &Router) {
    let request = Request::post(format!("/sessions/{SESSION}/chat/stream"))
        .header(header::AUTHORIZATION, format!("Bearer {KEY}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"message": "Hi"}"#))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    response.into_body().collect().await.unwrap();
}

/// Waits until `sender` was asked for `count` notifications, then a little more to catch extras.
async fn wait_for_sends(sender: &FakeSender, count: usize) -> Vec<(Device, Notification)> {
    for _ in 0..100 {
        if sender.sent().len() >= count {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    sender.sent()
}

const COMPLETED_TURN: &[&str] = &[
    "event: run.started\ndata: {}\n\n",
    "event: assistant.completed\ndata: {\"content\":\"Hello\"}\n\n",
    "event: run.completed\ndata: {}\n\n",
    "event: done\ndata: {}\n\n",
];

#[tokio::test]
async fn devices_routes_answer_503_without_apns_config() {
    let app = app_without_push("http://127.0.0.1:9", false);
    let (status, body) = call(
        &app,
        Method::PUT,
        &format!("/devices/{}", token(1)),
        Some(json!({ "platform": "ios", "environment": "sandbox" })),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["error"]["code"], "push_not_configured");

    // Checked before the token and the body.
    let (status, _) = call(&app, Method::PUT, "/devices/nope", None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let (status, body) = call(&app, Method::DELETE, "/devices/nope", None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["error"]["code"], "push_not_configured");
}

#[tokio::test]
async fn devices_routes_require_the_key() {
    let app = app_with_push("http://127.0.0.1:9").await;
    for method in [Method::PUT, Method::DELETE] {
        let request = Request::builder()
            .method(method.clone())
            .uri(format!("/devices/{}", token(1)))
            .body(Body::empty())
            .unwrap();
        let response = app.router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{method}");
    }
}

#[tokio::test]
async fn registers_updates_and_unregisters_a_device() {
    let app = app_with_push("http://127.0.0.1:9").await;

    assert_eq!(
        register(&app.router, &token(1), "ios", "sandbox").await,
        StatusCode::NO_CONTENT
    );
    // Stored lowercase, so the same token in uppercase updates the same row.
    let upper = token(0xab).to_ascii_uppercase();
    assert_eq!(
        register(&app.router, &upper, "macos", "sandbox").await,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        register(&app.router, &token(0xab), "macos", "production").await,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        devices(&app.pool).await,
        [
            (token(1), "ios".to_owned(), "sandbox".to_owned()),
            (token(0xab), "macos".to_owned(), "production".to_owned()),
        ]
    );

    let (status, _) = call(
        &app.router,
        Method::DELETE,
        &format!("/devices/{}", token(1)),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    // Unknown token: same answer.
    let (status, _) = call(
        &app.router,
        Method::DELETE,
        &format!("/devices/{}", token(1)),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(devices(&app.pool).await.len(), 1);
}

#[tokio::test]
async fn rejects_invalid_tokens_and_bodies() {
    let app = app_with_push("http://127.0.0.1:9").await;

    for bad in ["not-hex-at-all-zz", "abc", &"a".repeat(401)] {
        let (status, body) = call(
            &app.router,
            Method::PUT,
            &format!("/devices/{bad}"),
            Some(json!({ "platform": "ios", "environment": "sandbox" })),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{bad}");
        assert_eq!(body["error"]["code"], "invalid_device_token");

        let (status, body) = call(
            &app.router,
            Method::DELETE,
            &format!("/devices/{bad}"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{bad}");
        assert_eq!(body["error"]["code"], "invalid_device_token");
    }

    for bad in [
        json!({ "platform": "android", "environment": "sandbox" }),
        json!({ "platform": "ios", "environment": "development" }),
        json!({ "platform": "ios" }),
    ] {
        let (status, body) = call(
            &app.router,
            Method::PUT,
            &format!("/devices/{}", token(1)),
            Some(bad.clone()),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{bad}");
        assert_eq!(body["error"]["code"], "invalid_body");
    }
    assert!(devices(&app.pool).await.is_empty());
}

#[tokio::test]
async fn registering_again_keeps_created_at_and_moves_updated_at() {
    let app = app_with_push("http://127.0.0.1:9").await;
    sqlx::query(
        "INSERT INTO devices (token, platform, environment, created_at, updated_at) \
         VALUES (?, 'ios', 'sandbox', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
    )
    .bind(token(1))
    .execute(&app.pool)
    .await
    .unwrap();

    assert_eq!(
        register(&app.router, &token(1), "macos", "production").await,
        StatusCode::NO_CONTENT
    );

    let rows: Vec<(String, String, String, String)> =
        sqlx::query_as("SELECT platform, environment, created_at, updated_at FROM devices")
            .fetch_all(&app.pool)
            .await
            .unwrap();
    assert_eq!(rows.len(), 1);
    let (platform, environment, created_at, updated_at) = &rows[0];
    assert_eq!(
        (platform.as_str(), environment.as_str()),
        ("macos", "production")
    );
    assert_eq!(created_at, "2026-01-01T00:00:00Z");
    // RFC 3339 in UTC, so later sorts after.
    assert!(updated_at.as_str() > "2026-11-01T00:00:00Z", "{updated_at}");
    assert_eq!(updated_at.len(), "2026-01-01T00:00:00Z".len());
}

#[tokio::test]
async fn the_token_is_checked_before_the_body() {
    let app = app_with_push("http://127.0.0.1:9").await;
    let (status, body) = call(
        &app.router,
        Method::PUT,
        "/devices/nope",
        Some(json!({ "platform": "android" })),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["error"]["code"], "invalid_device_token");

    // No body at all, then a body that is not JSON: `invalid_body` with the rejection's status.
    let (status, body) = call(
        &app.router,
        Method::PUT,
        &format!("/devices/{}", token(1)),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    assert_eq!(body["error"]["code"], "invalid_body");
    let request = Request::put(format!("/devices/{}", token(1)))
        .header(header::AUTHORIZATION, format!("Bearer {KEY}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from("{"))
        .unwrap();
    let response = app.router.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert!(devices(&app.pool).await.is_empty());
}

#[tokio::test]
async fn accepts_the_shortest_and_longest_tokens() {
    let app = app_with_push("http://127.0.0.1:9").await;
    for length in [16, 400] {
        let token = "a".repeat(length);
        assert_eq!(
            register(&app.router, &token, "ios", "sandbox").await,
            StatusCode::NO_CONTENT,
            "{length}"
        );
    }
    assert_eq!(
        register(&app.router, &"a".repeat(15), "ios", "sandbox").await,
        StatusCode::UNPROCESSABLE_ENTITY
    );
    assert_eq!(devices(&app.pool).await.len(), 2);
}

#[tokio::test]
async fn a_token_that_is_not_utf8_is_an_invalid_token() {
    let app = app_with_push("http://127.0.0.1:9").await;
    for method in [Method::PUT, Method::DELETE] {
        let (status, body) = call(&app.router, method.clone(), "/devices/%ff%fe", None).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{method}");
        assert_eq!(body["error"]["code"], "invalid_device_token", "{method}");
    }

    // Push off is still checked first.
    let app = app_without_push("http://127.0.0.1:9", false);
    for method in [Method::PUT, Method::DELETE] {
        let (status, body) = call(&app, method.clone(), "/devices/%ff%fe", None).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{method}");
        assert_eq!(body["error"]["code"], "push_not_configured", "{method}");
    }
}

#[tokio::test]
async fn a_completed_turn_notifies_every_device() {
    let app = app_with_push(&fake_hermes(COMPLETED_TURN).await).await;
    register(&app.router, &token(1), "ios", "production").await;
    register(&app.router, &token(2), "macos", "sandbox").await;

    run_turn(&app.router).await;

    // This Hermes cannot give the title nor the messages: the notification is generic.
    let sent = wait_for_sends(&app.sender, 2).await;
    assert_eq!(
        sent,
        [
            (
                Device {
                    token: token(1),
                    platform: Platform::Ios,
                    environment: Environment::Production,
                },
                Notification::reply(SESSION),
            ),
            (
                Device {
                    token: token(2),
                    platform: Platform::Macos,
                    environment: Environment::Sandbox,
                },
                Notification::reply(SESSION),
            ),
        ]
    );
}

#[tokio::test]
async fn a_turn_notifies_also_when_the_client_left() {
    let app = app_with_push(&fake_hermes(COMPLETED_TURN).await).await;
    register(&app.router, &token(1), "ios", "production").await;

    let request = Request::post(format!("/sessions/{SESSION}/chat/stream"))
        .header(header::AUTHORIZATION, format!("Bearer {KEY}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"message": "Hi"}"#))
        .unwrap();
    let response = app.router.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    drop(response);

    assert_eq!(wait_for_sends(&app.sender, 1).await.len(), 1);
}

#[tokio::test]
async fn a_last_done_without_its_blank_line_still_notifies() {
    let app = app_with_push(
        &fake_hermes(&["event: run.started\ndata: {}\n\n", "event: done\ndata: {}"]).await,
    )
    .await;
    register(&app.router, &token(1), "ios", "production").await;

    run_turn(&app.router).await;

    assert_eq!(wait_for_sends(&app.sender, 1).await.len(), 1);
}

#[tokio::test]
async fn a_failed_or_unfinished_turn_notifies_nobody() {
    let turns: [&'static [&'static str]; 3] = [
        &[
            "event: run.started\ndata: {}\n\n",
            "event: run.failed\ndata: {\"error\":\"boom\"}\n\n",
            "event: done\ndata: {}\n\n",
        ],
        &[
            "event: error\ndata: {\"message\":\"boom\"}\n\n",
            "event: done\ndata: {}\n\n",
        ],
        &["event: run.started\ndata: {}\n\n"],
    ];
    for events in turns {
        let app = app_with_push(&fake_hermes(events).await).await;
        register(&app.router, &token(1), "ios", "production").await;

        run_turn(&app.router).await;

        // The stream has ended: a notification would follow within moments.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(app.sender.sent().is_empty(), "{events:?}");
    }
}

#[tokio::test]
async fn an_error_after_done_does_not_cancel_the_notification() {
    let app = app_with_push(
        &fake_hermes(&["event: done\ndata: {}\n\n", "event: error\ndata: {}\n\n"]).await,
    )
    .await;
    register(&app.router, &token(1), "ios", "production").await;

    run_turn(&app.router).await;

    assert_eq!(wait_for_sends(&app.sender, 1).await.len(), 1);
}

#[tokio::test]
async fn each_turn_notifies_once() {
    let app = app_with_push(&fake_hermes(COMPLETED_TURN).await).await;
    register(&app.router, &token(1), "ios", "production").await;

    run_turn(&app.router).await;
    run_turn(&app.router).await;

    assert_eq!(wait_for_sends(&app.sender, 2).await.len(), 2);
}

/// A fake Hermes whose chat stream completes, with a titled session whose last reply is `reply`.
async fn fake_hermes_with_content(reply: &'static str) -> String {
    let session = json!({ "id": SESSION, "title": "Release checklist" });
    let messages = json!({ "object": "list", "data": [
        { "id": "1", "role": "user", "content": "Hi" },
        { "id": "2", "role": "assistant", "content": reply },
        { "id": "3", "role": "tool", "content": "{\"ok\": true}" },
    ]});
    let app = Router::new()
        .route(
            "/api/sessions/{session_id}/chat/stream",
            post(move || async move {
                let events = COMPLETED_TURN.iter();
                let body = stream::iter(events.map(|event| Ok::<_, Infallible>(*event)));
                Response::builder()
                    .header(header::CONTENT_TYPE, "text/event-stream")
                    .body(Body::from_stream(body))
                    .unwrap()
            }),
        )
        .route(
            "/api/sessions/{session_id}",
            get(move || async move { Json(session) }),
        )
        .route(
            "/api/sessions/{session_id}/messages",
            get(move || async move { Json(messages) }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

#[tokio::test]
async fn a_completed_turn_shows_the_title_and_the_last_reply() {
    let reply = "# Done\n\nThe **release** checklist is complete: all `12` items are checked, \
                 the changelog is written, the tag is pushed and the build is green on every \
                 platform we support.";
    let app = app_with_push(&fake_hermes_with_content(reply).await).await;
    register(&app.router, &token(1), "ios", "production").await;

    run_turn(&app.router).await;

    let sent = wait_for_sends(&app.sender, 1).await;
    assert_eq!(sent.len(), 1);
    let payload = sent[0].1.payload();
    assert_eq!(payload["aps"]["alert"]["title"], "Release checklist");
    let body = payload["aps"]["alert"]["body"].as_str().unwrap();
    assert!(
        body.starts_with("Done The release checklist is complete: all 12 items"),
        "{body}"
    );
    assert!(body.ends_with('…'), "{body}");
    assert_eq!(body.chars().count(), 150);
    assert_eq!(payload["aps"]["thread-id"], SESSION);
    assert_eq!(payload["session_id"], SESSION);
}

#[tokio::test]
async fn a_completed_turn_without_devices_sends_nothing() {
    let app = app_with_push(&fake_hermes(COMPLETED_TURN).await).await;
    run_turn(&app.router).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(app.sender.sent().is_empty());
}

/// A sender that waits in `send` until it is released.
#[derive(Default)]
struct BlockedSender {
    started: Notify,
    release: Notify,
}

impl PushSender for BlockedSender {
    fn send<'a>(&'a self, _: &'a Device, _: &'a Notification) -> SendFuture<'a> {
        Box::pin(async {
            self.started.notify_one();
            self.release.notified().await;
            SendOutcome::Delivered
        })
    }
}

#[tokio::test]
async fn the_session_is_free_while_the_notification_is_sent() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sidecar.db");
    let config = config(
        &fake_hermes(COMPLETED_TURN).await,
        path.to_str().unwrap(),
        false,
    );
    let pool = db::open(&config.database_path).await.unwrap();
    let sender = Arc::new(BlockedSender::default());
    let app = router(AppState::with_push(
        config,
        pool,
        Arc::clone(&sender) as Arc<dyn PushSender>,
    ));
    register(&app, &token(1), "ios", "production").await;

    // The client gets the whole stream although the sender is stuck.
    tokio::time::timeout(Duration::from_secs(5), run_turn(&app))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), sender.started.notified())
        .await
        .unwrap();
    let (status, body) = call(
        &app,
        Method::GET,
        &format!("/sessions/{SESSION}/stream/status"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["is_active"], false);
    sender.release.notify_one();
}

#[tokio::test]
async fn a_device_apple_rejects_is_forgotten() {
    let app = app_with_push(&fake_hermes(COMPLETED_TURN).await).await;
    register(&app.router, &token(1), "ios", "production").await;
    register(&app.router, &token(2), "ios", "sandbox").await;
    register(&app.router, &token(3), "ios", "production").await;
    *app.sender.outcomes.lock().unwrap() = vec![
        (token(1), SendOutcome::DeviceGone("Unregistered".to_owned())),
        (
            token(2),
            SendOutcome::Failed("APNs answered HTTP 429".to_owned()),
        ),
    ];

    run_turn(&app.router).await;

    assert_eq!(wait_for_sends(&app.sender, 3).await.len(), 3);
    let left: Vec<String> = devices(&app.pool)
        .await
        .into_iter()
        .map(|(token, _, _)| token)
        .collect();
    assert_eq!(left, [token(2), token(3)]);
}

#[tokio::test]
async fn turns_still_work_without_push() {
    let app = app_without_push(&fake_hermes(COMPLETED_TURN).await, false);
    run_turn(&app).await;
}

#[tokio::test]
async fn openapi_spec_documents_the_device_routes() {
    let app = app_without_push("http://127.0.0.1:9", true);
    let request = Request::get("/openapi.json").body(Body::empty()).unwrap();
    let response = app.oneshot(request).await.unwrap();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let spec: Value = serde_json::from_slice(&bytes).unwrap();

    for (method, codes) in [
        ("put", &["204", "400", "401", "415", "422", "503"][..]),
        ("delete", &["204", "401", "422", "503"]),
    ] {
        let operation = &spec["paths"]["/devices/{token}"][method];
        assert_eq!(operation["tags"], json!(["devices"]), "{method}");
        assert_eq!(operation["security"], json!([{ "bearer": [] }]), "{method}");
        let mut documented: Vec<&str> = operation["responses"]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        documented.sort_unstable();
        assert_eq!(documented, codes, "{method}");
    }
}
