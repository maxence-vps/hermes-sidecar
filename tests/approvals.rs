//! End-to-end tests of the approval routes and of the approval events of a relayed turn, against
//! a fake Hermes that parks a turn on an approval.

use std::{
    convert::Infallible,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    Json, Router,
    body::Body,
    extract::{Path, State},
    http::{Request, StatusCode, header},
    response::Response,
    routing::{get, post},
};
use futures_util::stream;
use hermes_sidecar::{
    AppState, Config,
    approvals::{ApprovalSupport, check_capabilities},
    hermes::HermesClient,
    router,
};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::mpsc};
use tower::ServiceExt;

const KEY: &str = "test-key";
const SESSION: &str = "20261203_090000_ab12cd";
const RUN: &str = "run_abc";

fn config(hermes_url: &str) -> Config {
    Config::from_lookup(|name| match name {
        "API_SERVER_KEY" => Some(KEY.to_owned()),
        "HERMES_URL" => Some(hermes_url.to_owned()),
        "DATABASE_PATH" => Some("/unused/sidecar.db".to_owned()),
        _ => None,
    })
    .unwrap()
}

fn app_for(fake: &FakeHermes) -> Router {
    let db = sqlx::sqlite::SqlitePoolOptions::new()
        .connect_lazy("sqlite::memory:")
        .unwrap();
    router(AppState::new(config(&fake.url), db))
}

/// What the fake Hermes holds, and what it was asked.
#[derive(Default)]
struct FakeState {
    /// Feeds the body of the turn: the SSE chunks the test sends.
    events: Mutex<Option<mpsc::UnboundedSender<String>>>,
    /// The answer of `GET /v1/runs/{id}`.
    run: Mutex<(u16, Value)>,
    /// The answer of `POST /v1/runs/{id}/approval`.
    approval_answer: Mutex<(u16, Value)>,
    /// The bodies of the `POST /v1/runs/{id}/approval` calls.
    approval_posts: Mutex<Vec<Value>>,
    /// The `GET /v1/runs/{id}` calls.
    run_gets: AtomicUsize,
    /// The answer of `GET /v1/capabilities`.
    capabilities: Mutex<Value>,
}

struct FakeHermes {
    url: String,
    state: Arc<FakeState>,
}

impl FakeHermes {
    async fn start() -> Self {
        let state = Arc::new(FakeState::default());
        *state.run.lock().unwrap() = (200, run_body(&[]));
        *state.approval_answer.lock().unwrap() = (
            200,
            json!({"run_id": RUN, "status": "resolved", "prompt_id": "req_1"}),
        );
        *state.capabilities.lock().unwrap() = json!({"features": {"run_unknown_resolution": true}});
        let fake = Router::new()
            .route("/api/sessions/{id}/chat/stream", post(chat_stream))
            .route("/v1/runs/{run_id}", get(get_run))
            .route("/v1/runs/{run_id}/approval", post(post_approval))
            .route("/v1/capabilities", get(capabilities))
            .with_state(state.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, fake).await.unwrap() });
        Self {
            url: format!("http://{addr}"),
            state,
        }
    }

    /// Sends raw SSE text on the turn.
    fn send(&self, chunk: &str) {
        let events = self.state.events.lock().unwrap();
        events.as_ref().unwrap().send(chunk.to_owned()).unwrap();
    }

    /// Ends the turn with `done`.
    fn finish(&self) {
        self.send("event: done\ndata: {}\n\n");
        self.state.events.lock().unwrap().take();
    }

    /// The run waits for these approvals (`[]` for none).
    fn set_pending(&self, requests: &[&str]) {
        *self.state.run.lock().unwrap() = (200, run_body(requests));
    }

    fn set_run_answer(&self, status: u16, body: Value) {
        *self.state.run.lock().unwrap() = (status, body);
    }
}

fn run_body(requests: &[&str]) -> Value {
    let controls: Vec<Value> = requests
        .iter()
        .map(|id| {
            json!({
                "kind": "approval", "prompt_id": id, "execution_generation": 7,
                "command": "rm -rf secret-dir", "description": "recursive delete",
                "choices": ["once", "session", "always", "deny"], "timeout_s": 300,
            })
        })
        .collect();
    let status = if requests.is_empty() {
        "running"
    } else {
        "waiting_for_approval"
    };
    json!({"run_id": RUN, "status": status, "pending_controls": controls})
}

async fn chat_stream(State(state): State<Arc<FakeState>>) -> Response {
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    tx.send(format!(
        "event: run.started\ndata: {{\"run_id\":\"{RUN}\"}}\n\n"
    ))
    .unwrap();
    *state.events.lock().unwrap() = Some(tx);
    let body = Body::from_stream(stream::poll_fn(move |cx| {
        rx.poll_recv(cx).map(|chunk| chunk.map(Ok::<_, Infallible>))
    }));
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/event-stream")
        .body(body)
        .unwrap()
}

async fn get_run(
    State(state): State<Arc<FakeState>>,
    Path(run_id): Path<String>,
) -> (StatusCode, Json<Value>) {
    state.run_gets.fetch_add(1, Ordering::SeqCst);
    let (status, body) = state.run.lock().unwrap().clone();
    if run_id != RUN {
        return (StatusCode::NOT_FOUND, Json(json!({})));
    }
    (StatusCode::from_u16(status).unwrap(), Json(body))
}

async fn post_approval(
    State(state): State<Arc<FakeState>>,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    state.approval_posts.lock().unwrap().push(body);
    let (status, body) = state.approval_answer.lock().unwrap().clone();
    (StatusCode::from_u16(status).unwrap(), Json(body))
}

async fn capabilities(State(state): State<Arc<FakeState>>) -> Json<Value> {
    Json(state.capabilities.lock().unwrap().clone())
}

fn approval_request_event(request_id: &str) -> String {
    format!(
        "event: approval.request\ndata: {{\"event\":\"approval.request\",\"run_id\":\"{RUN}\",\
         \"request_id\":\"{request_id}\",\"command\":\"rm -rf secret-dir\",\
         \"description\":\"recursive delete\",\"choices\":[\"once\",\"session\",\"always\",\"deny\"],\
         \"execution_generation\":7,\"timeout_s\":300}}\n\n"
    )
}

/// Starts a turn through the sidecar. The response is kept: dropping it is harmless, but the
/// tests read the stream through `attach` and `status`.
async fn start_turn(app: &Router, session: &str) -> Response {
    let request = Request::post(format!("/sessions/{session}/chat/stream"))
        .header(header::AUTHORIZATION, format!("Bearer {KEY}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"message": "delete it"}"#))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    response
}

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

async fn stream_status(app: &Router, session: &str) -> Value {
    get_json(app, &format!("/sessions/{session}/stream/status"))
        .await
        .1
}

/// Polls `stream/status` until `check` accepts it (the relay task reads Hermes asynchronously).
async fn status_where(app: &Router, session: &str, check: impl Fn(&Value) -> bool) -> Value {
    for _ in 0..100 {
        let status = stream_status(app, session).await;
        if check(&status) {
            return status;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!(
        "the status never matched: {}",
        stream_status(app, session).await
    );
}

#[tokio::test]
async fn the_status_shows_the_pending_approval() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = start_turn(&app, SESSION).await;

    // A turn that never waits for an approval costs no call to the run.
    let status = status_where(&app, SESSION, |s| s["is_active"] == true).await;
    assert!(status["pending_approval"].is_null());
    assert_eq!(fake.state.run_gets.load(Ordering::SeqCst), 0);

    fake.set_pending(&["req_1"]);
    fake.send(&approval_request_event("req_1"));
    let status = status_where(&app, SESSION, |s| !s["pending_approval"].is_null()).await;
    let approval = &status["pending_approval"];
    assert_eq!(approval["request_id"], "req_1");
    assert_eq!(approval["command"], "rm -rf secret-dir");
    assert_eq!(approval["description"], "recursive delete");
    assert_eq!(
        approval["choices"],
        json!(["once", "session", "always", "deny"])
    );
    assert_eq!(approval["timeout_s"], 300.0);
    // The run and its generation stay on the sidecar's side.
    assert!(approval.get("execution_generation").is_none());
    assert!(status.get("run_id").is_none());
    // The fields clients already read are unchanged.
    assert_eq!(status["is_active"], true);
    assert!(status["started_at"].is_string());

    // Answered elsewhere: the run no longer waits.
    fake.set_pending(&[]);
    let status = stream_status(&app, SESSION).await;
    assert_eq!(status["is_active"], true);
    assert!(status["pending_approval"].is_null());

    // The turn ended.
    fake.finish();
    let status = status_where(&app, SESSION, |s| s["is_active"] == false).await;
    assert!(status["pending_approval"].is_null());
}

#[tokio::test]
async fn the_status_ignores_prompts_that_are_not_approvals() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = start_turn(&app, SESSION).await;
    fake.send(&approval_request_event("req_1"));
    fake.set_run_answer(
        200,
        json!({"pending_controls": [{"kind": "clarify", "prompt_id": "c1", "execution_generation": 7}]}),
    );
    status_where(&app, SESSION, |s| s["is_active"] == true).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(stream_status(&app, SESSION).await["pending_approval"].is_null());
    fake.finish();
}

#[tokio::test]
async fn the_status_survives_a_hermes_that_cannot_tell() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = start_turn(&app, SESSION).await;
    fake.send(&approval_request_event("req_1"));
    fake.set_run_answer(500, json!({}));
    tokio::time::sleep(Duration::from_millis(50)).await;
    let (status, body) = get_json(&app, &format!("/sessions/{SESSION}/stream/status")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["is_active"], true);
    assert!(body["pending_approval"].is_null());
    fake.finish();
}

#[tokio::test]
async fn a_turn_that_never_waits_has_no_pending_approval() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = start_turn(&app, SESSION).await;
    // Hermes would show an approval for the run, but this turn never relayed a request.
    fake.set_pending(&["req_1"]);
    let status = status_where(&app, SESSION, |s| s["is_active"] == true).await;
    assert!(status["pending_approval"].is_null());
    assert_eq!(fake.state.run_gets.load(Ordering::SeqCst), 0);
    fake.finish();
}

fn client(fake: &FakeHermes) -> HermesClient {
    HermesClient::new(&config(&fake.url))
}

#[tokio::test]
async fn startup_check_accepts_the_canonical_mode() {
    let fake = FakeHermes::start().await;
    assert_eq!(
        check_capabilities(&client(&fake)).await,
        Some(ApprovalSupport::Canonical)
    );
}

#[tokio::test]
async fn startup_check_flags_other_modes() {
    let fake = FakeHermes::start().await;
    for capabilities in [
        json!({"features": {"run_unknown_resolution": false}}),
        json!({"features": {}}),
        json!({}),
    ] {
        *fake.state.capabilities.lock().unwrap() = capabilities;
        assert_eq!(
            check_capabilities(&client(&fake)).await,
            Some(ApprovalSupport::NotCanonical)
        );
    }
}

#[tokio::test]
async fn startup_check_does_not_fail_when_hermes_is_down() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    assert_eq!(
        check_capabilities(&HermesClient::new(&config(&url))).await,
        None
    );
}
