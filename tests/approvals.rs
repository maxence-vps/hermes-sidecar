//! End-to-end tests of the approval routes and of the approval events of a relayed turn, against
//! a fake Hermes that parks a turn on an approval.

use std::{
    convert::Infallible,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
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
    stream::StreamRelay,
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
    // A short poll, so that the tests do not wait seconds for the watcher.
    let streams = StreamRelay::default().with_approval_poll_interval(Duration::from_millis(20));
    let mut state = AppState::new(config(&fake.url), db);
    state.streams = streams;
    router(state)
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
    /// How long `POST /v1/runs/{id}/approval` takes to answer.
    approval_delay: Mutex<Duration>,
    /// Whether an answer to `POST /v1/runs/{id}/approval` ends the wait, as in Hermes.
    resolve_on_post: AtomicBool,
    /// The answer of `GET /v1/capabilities`.
    capabilities: Mutex<Value>,
    /// The answer of `POST /v1/runs/{id}/stop`.
    stop_answer: Mutex<(u16, Value)>,
    /// The `POST /v1/runs/{id}/stop` calls.
    stop_posts: AtomicUsize,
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
        *state.stop_answer.lock().unwrap() = (200, json!({"run_id": RUN, "status": "stopping"}));
        let fake = Router::new()
            .route("/v1/runs/{run_id}/stop", post(post_stop))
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

    fn set_approval_answer(&self, status: u16, body: Value) {
        *self.state.approval_answer.lock().unwrap() = (status, body);
    }

    /// Hermes refuses with `status` and the error code `code`.
    fn refuse_approval(&self, status: u16, code: &str) {
        self.set_approval_answer(
            status,
            json!({"error": {"message": code, "type": "invalid_request_error", "code": code}}),
        );
    }

    fn approval_posts(&self) -> Vec<Value> {
        self.state.approval_posts.lock().unwrap().clone()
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
    let delay = *state.approval_delay.lock().unwrap();
    tokio::time::sleep(delay).await;
    let (status, body) = state.approval_answer.lock().unwrap().clone();
    if status == 200 && state.resolve_on_post.load(Ordering::SeqCst) {
        *state.run.lock().unwrap() = (200, run_body(&[]));
    }
    (StatusCode::from_u16(status).unwrap(), Json(body))
}

async fn capabilities(State(state): State<Arc<FakeState>>) -> Json<Value> {
    Json(state.capabilities.lock().unwrap().clone())
}

/// Like Hermes, a stop ends the turn: the run stops waiting and the stream finishes.
async fn post_stop(
    State(state): State<Arc<FakeState>>,
    Path(run_id): Path<String>,
) -> (StatusCode, Json<Value>) {
    state.stop_posts.fetch_add(1, Ordering::SeqCst);
    let (status, body) = state.stop_answer.lock().unwrap().clone();
    if run_id != RUN {
        return (StatusCode::NOT_FOUND, Json(json!({})));
    }
    if status == 200 {
        *state.run.lock().unwrap() = (200, run_body(&[]));
        let events = state.events.lock().unwrap().take();
        if let Some(events) = events {
            let _ = events.send("event: done\ndata: {}\n\n".to_owned());
            // The relay reads `done` before the sidecar gets this answer.
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    (StatusCode::from_u16(status).unwrap(), Json(body))
}

fn approval_request_event(request_id: &str) -> String {
    approval_request_event_waiting(request_id, 300.0)
}

/// The `approval.request` Hermes sends on the session stream, giving `timeout_s` to answer.
fn approval_request_event_waiting(request_id: &str, timeout_s: f64) -> String {
    format!(
        "event: approval.request\ndata: {{\"event\":\"approval.request\",\"run_id\":\"{RUN}\",\
         \"message_id\":\"msg_1\",\
         \"request_id\":\"{request_id}\",\"command\":\"rm -rf secret-dir\",\
         \"description\":\"recursive delete\",\"choices\":[\"once\",\"session\",\"always\",\"deny\"],\
         \"execution_generation\":7,\"timeout_s\":{timeout_s}}}\n\n"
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

async fn post_answer(app: &Router, session: &str, body: Value) -> (StatusCode, Value) {
    let request = Request::post(format!("/sessions/{session}/approval"))
        .header(header::AUTHORIZATION, format!("Bearer {KEY}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn answer(request_id: &str, choice: &str) -> Value {
    json!({"request_id": request_id, "choice": choice})
}

/// A turn parked on the approval `req_1`, as Hermes shows it.
async fn parked_turn(fake: &FakeHermes, app: &Router) -> Response {
    let turn = start_turn(app, SESSION).await;
    fake.set_pending(&["req_1"]);
    fake.send(&approval_request_event("req_1"));
    status_where(app, SESSION, |s| !s["pending_approval"].is_null()).await;
    turn
}

fn code_of(body: &Value) -> &str {
    body["error"]["code"].as_str().unwrap()
}

#[tokio::test]
async fn answers_an_approval_through_hermes() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = parked_turn(&fake, &app).await;

    let (status, body) = post_answer(&app, SESSION, answer("req_1", "once")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!({"request_id": "req_1", "status": "resolved"}));
    // Hermes gets the generation the sidecar read from the run, not one from the client.
    assert_eq!(
        fake.approval_posts(),
        [json!({"request_id": "req_1", "execution_generation": 7, "choice": "once"})]
    );
}

#[tokio::test]
async fn already_resolved_is_a_success() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = parked_turn(&fake, &app).await;
    fake.set_approval_answer(
        200,
        json!({"run_id": RUN, "status": "already_resolved", "prompt_id": "req_1"}),
    );

    let (status, body) = post_answer(&app, SESSION, answer("req_1", "deny")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body,
        json!({"request_id": "req_1", "status": "already_resolved"})
    );
}

#[tokio::test]
async fn hermes_refusals_keep_their_codes() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = parked_turn(&fake, &app).await;

    for (hermes_status, hermes_code, status, code) in [
        (
            409,
            "approval_not_pending",
            StatusCode::CONFLICT,
            "approval_not_pending",
        ),
        (
            409,
            "stale_generation",
            StatusCode::CONFLICT,
            "stale_generation",
        ),
        (404, "run_not_found", StatusCode::NOT_FOUND, "run_not_found"),
        (409, "not_found", StatusCode::NOT_FOUND, "run_not_found"),
        (
            400,
            "invalid_params",
            StatusCode::UNPROCESSABLE_ENTITY,
            "approval_rejected",
        ),
    ] {
        fake.refuse_approval(hermes_status, hermes_code);
        let (got, body) = post_answer(&app, SESSION, answer("req_1", "once")).await;
        assert_eq!((got, code_of(&body)), (status, code), "{hermes_code}");
    }
}

#[tokio::test]
async fn an_approval_that_is_not_pending_never_reaches_hermes() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = parked_turn(&fake, &app).await;

    // Another request id, then none at all.
    for request_id in ["req_other"] {
        let (status, body) = post_answer(&app, SESSION, answer(request_id, "once")).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(code_of(&body), "approval_not_pending");
    }
    fake.set_pending(&[]);
    let (status, body) = post_answer(&app, SESSION, answer("req_1", "once")).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(code_of(&body), "approval_not_pending");
    assert!(fake.approval_posts().is_empty());
}

#[tokio::test]
async fn a_run_hermes_forgot_is_not_found() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = parked_turn(&fake, &app).await;
    fake.set_run_answer(404, json!({}));

    let (status, body) = post_answer(&app, SESSION, answer("req_1", "once")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(code_of(&body), "run_not_found");
}

#[tokio::test]
async fn without_an_active_turn_there_is_nothing_to_answer() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);

    let (status, body) = post_answer(&app, SESSION, answer("req_1", "once")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(code_of(&body), "stream_not_active");

    // Nor after the turn ended.
    let _turn = parked_turn(&fake, &app).await;
    fake.finish();
    status_where(&app, SESSION, |s| s["is_active"] == false).await;
    let (status, body) = post_answer(&app, SESSION, answer("req_1", "once")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(code_of(&body), "stream_not_active");
    assert!(fake.approval_posts().is_empty());
}

#[tokio::test]
async fn a_turn_without_a_known_run_has_no_approval() {
    // Hermes sent no event yet, so the sidecar knows no run.
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = start_turn(&app, SESSION).await;
    let (status, body) = post_answer(&app, SESSION, answer("req_1", "once")).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(code_of(&body), "approval_not_pending");
}

#[tokio::test]
async fn hermes_failing_is_hermes_unavailable() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = parked_turn(&fake, &app).await;

    // On the answer.
    fake.refuse_approval(503, "storage_unavailable");
    let (status, body) = post_answer(&app, SESSION, answer("req_1", "once")).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(code_of(&body), "hermes_unavailable");

    // On the read of the run.
    fake.set_run_answer(500, json!({}));
    let (status, body) = post_answer(&app, SESSION, answer("req_1", "once")).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(code_of(&body), "hermes_unavailable");
}

#[tokio::test]
async fn an_invalid_choice_goes_to_hermes_and_its_refusal_comes_back() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = parked_turn(&fake, &app).await;
    fake.refuse_approval(400, "invalid_params");

    let (status, body) = post_answer(&app, SESSION, answer("req_1", "sometimes")).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(code_of(&body), "approval_rejected");
    assert_eq!(fake.approval_posts()[0]["choice"], "sometimes");
    // Neither the choice nor the text of the request is echoed back.
    let text = body.to_string();
    assert!(!text.contains("sometimes"), "{text}");
    assert!(!text.contains("rm -rf"), "{text}");
}

#[tokio::test]
async fn two_answers_at_once_call_hermes_once() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = parked_turn(&fake, &app).await;
    *fake.state.approval_delay.lock().unwrap() = Duration::from_millis(150);
    fake.state.resolve_on_post.store(true, Ordering::SeqCst);

    let (first, second) = tokio::join!(
        post_answer(&app, SESSION, answer("req_1", "once")),
        post_answer(&app, SESSION, answer("req_1", "deny")),
    );
    let mut outcomes = [
        (first.0.as_u16(), code_of_or_status(&first.1)),
        (second.0.as_u16(), code_of_or_status(&second.1)),
    ];
    outcomes.sort();
    assert_eq!(
        outcomes,
        [
            (200, "resolved".to_owned()),
            (409, "approval_not_pending".to_owned()),
        ]
    );
    assert_eq!(fake.approval_posts().len(), 1);
}

/// The error code of a refusal, or the `status` of a success.
fn code_of_or_status(body: &Value) -> String {
    body["error"]["code"]
        .as_str()
        .or_else(|| body["status"].as_str())
        .unwrap()
        .to_owned()
}

#[tokio::test]
async fn the_answer_route_validates_its_input() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);

    let (status, body) = post_answer(&app, "a%2Fb", answer("req_1", "once")).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(code_of(&body), "invalid_conversation_id");

    for bad in [
        json!({}),
        json!({"request_id": "req_1"}),
        json!({"choice": "once"}),
    ] {
        let (status, body) = post_answer(&app, SESSION, bad).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(code_of(&body), "invalid_body");
    }

    let request = Request::post(format!("/sessions/{SESSION}/approval"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(answer("req_1", "once").to_string()))
        .unwrap();
    let response = app.oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn the_spec_describes_the_answer_route() {
    let fake = FakeHermes::start().await;
    let db = sqlx::sqlite::SqlitePoolOptions::new()
        .connect_lazy("sqlite::memory:")
        .unwrap();
    let mut config = config(&fake.url);
    config.docs_enabled = true;
    let app = router(AppState::new(config, db));
    let (status, spec) = get_json(&app, "/openapi.json").await;
    assert_eq!(status, StatusCode::OK);

    let operation = &spec["paths"]["/sessions/{id}/approval"]["post"];
    assert_eq!(operation["security"], json!([{ "bearer": [] }]));
    for code in ["200", "400", "401", "404", "409", "422", "502"] {
        assert!(operation["responses"][code].is_object(), "{code}");
    }
    assert!(spec["components"]["schemas"]["ApprovalAnswer"].is_object());
    assert!(spec["components"]["schemas"]["ApprovalAnswered"].is_object());
    let status_schema = &spec["components"]["schemas"]["StreamStatusResponse"];
    assert!(status_schema["properties"]["pending_approval"].is_object());
}

/// Attaches to the active turn of `session`: its events so far, then the live ones.
async fn attach(app: &Router, session: &str) -> Body {
    let request = Request::get(format!("/sessions/{session}/stream"))
        .header(header::AUTHORIZATION, format!("Bearer {KEY}"))
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    response.into_body()
}

/// Reads `body` until the text received so far contains `needle`. Fails after five seconds.
async fn read_until(body: &mut Body, needle: &str) -> String {
    let mut text = String::new();
    let read = async {
        while !text.contains(needle) {
            let frame = body.frame().await.expect("the stream ended").unwrap();
            if let Ok(data) = frame.into_data() {
                text.push_str(std::str::from_utf8(&data).unwrap());
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(5), read)
        .await
        .unwrap_or_else(|_| panic!("{needle:?} never came, got: {text}"));
    text
}

/// The data of every `approval.resolved` event in `text`.
fn resolved_events(text: &str) -> Vec<Value> {
    text.split("\n\n")
        .filter(|event| event.contains("event: approval.resolved"))
        .map(|event| {
            let data = event
                .lines()
                .find_map(|l| l.strip_prefix("data: "))
                .unwrap();
            serde_json::from_str(data).unwrap()
        })
        .collect()
}

/// The one `approval.resolved` the stream carries, once `read_until` has seen it.
async fn the_resolution(body: &mut Body) -> Value {
    let text = read_until(body, "event: approval.resolved").await;
    // The frame may end after the event name: read to its end.
    let text = if text.ends_with("\n\n") {
        text
    } else {
        text + &read_until(body, "\n\n").await
    };
    let mut events = resolved_events(&text);
    assert_eq!(events.len(), 1, "{text}");
    events.remove(0)
}

#[tokio::test]
async fn an_answer_through_the_sidecar_is_announced_as_allowed() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = parked_turn(&fake, &app).await;
    fake.state.resolve_on_post.store(true, Ordering::SeqCst);
    let mut events = attach(&app, SESSION).await;

    let (status, _) = post_answer(&app, SESSION, answer("req_1", "session")).await;
    assert_eq!(status, StatusCode::OK);

    let text = read_until(&mut events, "approval.resolved").await;
    // The request comes first, then its resolution.
    assert!(text.find("approval.request").unwrap() < text.find("approval.resolved").unwrap());
    let resolved = the_resolution(&mut attach(&app, SESSION).await).await;
    assert_eq!(resolved["event"], "approval.resolved");
    assert_eq!(resolved["request_id"], "req_1");
    assert_eq!(resolved["resolution"], "allowed");
    assert_eq!(resolved["choice"], "session");
    assert_eq!(resolved["run_id"], RUN);
    assert_eq!(resolved["message_id"], "msg_1");
    fake.finish();
}

#[tokio::test]
async fn a_deny_through_the_sidecar_is_announced_as_denied() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = parked_turn(&fake, &app).await;
    fake.state.resolve_on_post.store(true, Ordering::SeqCst);

    let (status, _) = post_answer(&app, SESSION, answer("req_1", "deny")).await;
    assert_eq!(status, StatusCode::OK);

    let resolved = the_resolution(&mut attach(&app, SESSION).await).await;
    assert_eq!(resolved["resolution"], "denied");
    assert_eq!(resolved["choice"], "deny");
    fake.finish();
}

#[tokio::test]
async fn an_approval_nobody_answered_in_time_is_announced_as_expired() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = start_turn(&app, SESSION).await;
    fake.set_pending(&["req_1"]);
    fake.send(&approval_request_event_waiting("req_1", 0.1));
    status_where(&app, SESSION, |s| !s["pending_approval"].is_null()).await;

    // Hermes refuses the command when its wait is over: the run stops showing the Approval.
    tokio::time::sleep(Duration::from_millis(150)).await;
    fake.set_pending(&[]);

    let resolved = the_resolution(&mut attach(&app, SESSION).await).await;
    assert_eq!(resolved["resolution"], "expired");
    assert!(resolved.get("choice").is_none());
    fake.finish();
}

#[tokio::test]
async fn an_approval_answered_elsewhere_is_announced_as_elsewhere() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = parked_turn(&fake, &app).await;

    // Another Device or the dashboard answered: Hermes shows nothing pending, long before the
    // wait of 300 seconds is over.
    fake.set_pending(&[]);

    let resolved = the_resolution(&mut attach(&app, SESSION).await).await;
    assert_eq!(resolved["request_id"], "req_1");
    assert_eq!(resolved["resolution"], "elsewhere");
    assert!(resolved.get("choice").is_none());
    fake.finish();
}

#[tokio::test]
async fn an_answer_that_lost_the_race_is_announced_as_elsewhere() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = parked_turn(&fake, &app).await;
    fake.state.resolve_on_post.store(true, Ordering::SeqCst);
    fake.set_approval_answer(
        200,
        json!({"run_id": RUN, "status": "already_resolved", "prompt_id": "req_1"}),
    );

    let (status, body) = post_answer(&app, SESSION, answer("req_1", "once")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "already_resolved");

    // Someone else's answer won, so the choice of this one means nothing.
    let resolved = the_resolution(&mut attach(&app, SESSION).await).await;
    assert_eq!(resolved["resolution"], "elsewhere");
    assert!(resolved.get("choice").is_none());
    fake.finish();
}

#[tokio::test]
async fn an_attach_replays_the_request_then_its_resolution() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = parked_turn(&fake, &app).await;
    fake.set_pending(&[]);
    // The first attach waits for the resolution; a later one, from a second Device, finds both
    // events already in the buffer.
    read_until(&mut attach(&app, SESSION).await, "approval.resolved").await;

    let mut late = attach(&app, SESSION).await;
    let text = read_until(&mut late, "approval.resolved").await;
    let request = text.find("event: approval.request").unwrap();
    let resolved = text.find("event: approval.resolved").unwrap();
    assert!(request < resolved, "{text}");
    // Both carry the ids that let a client resume.
    assert!(text[request.saturating_sub(12)..request].contains("id: "));
    assert!(text[resolved.saturating_sub(12)..resolved].contains("id: "));

    // The status says the same: nothing pending any more.
    assert!(stream_status(&app, SESSION).await["pending_approval"].is_null());
    fake.finish();
}

/// Everything the stream carries until it ends (the turn is over).
async fn read_all(body: &mut Body) -> String {
    let mut text = String::new();
    let read = async {
        while let Some(frame) = body.frame().await {
            if let Ok(data) = frame.unwrap().into_data() {
                text.push_str(std::str::from_utf8(&data).unwrap());
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(5), read)
        .await
        .unwrap_or_else(|_| panic!("the stream never ended, got: {text}"));
    text
}

#[tokio::test]
async fn each_approval_is_announced_once() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = start_turn(&app, SESSION).await;
    let mut events = attach(&app, SESSION).await;
    fake.set_pending(&["req_1", "req_2"]);
    // A request Hermes repeats is the same Approval.
    for id in ["req_1", "req_1", "req_2"] {
        fake.send(&approval_request_event(id));
    }
    status_where(&app, SESSION, |s| !s["pending_approval"].is_null()).await;

    fake.set_pending(&["req_2"]);
    let mut text = read_until(&mut events, "approval.resolved").await;
    fake.set_pending(&[]);
    // Let more polls go by: nothing is announced twice.
    tokio::time::sleep(Duration::from_millis(200)).await;
    fake.finish();

    text += &read_all(&mut events).await;
    let mut ids: Vec<String> = resolved_events(&text)
        .iter()
        .map(|event| event["request_id"].as_str().unwrap().to_owned())
        .collect();
    ids.sort();
    assert_eq!(ids, ["req_1", "req_2"]);
}

#[tokio::test]
async fn the_watcher_stops_with_the_turn() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = parked_turn(&fake, &app).await;
    // The watcher is reading the run while the Approval waits.
    for _ in 0..100 {
        if fake.state.run_gets.load(Ordering::SeqCst) > 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // The turn ends with the Approval still shown by Hermes.
    fake.finish();
    status_where(&app, SESSION, |s| s["is_active"] == false).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let reads = fake.state.run_gets.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(fake.state.run_gets.load(Ordering::SeqCst), reads);
}

#[tokio::test]
async fn a_failed_poll_is_retried_and_does_not_end_the_turn() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = parked_turn(&fake, &app).await;
    let mut events = attach(&app, SESSION).await;

    // Hermes fails to answer for a while.
    fake.set_run_answer(500, json!({}));
    let reads = fake.state.run_gets.load(Ordering::SeqCst);
    for _ in 0..100 {
        if fake.state.run_gets.load(Ordering::SeqCst) >= reads + 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(fake.state.run_gets.load(Ordering::SeqCst) >= reads + 3);
    assert_eq!(stream_status(&app, SESSION).await["is_active"], true);

    // It recovers and shows the Approval gone: the watcher announces it.
    fake.set_pending(&[]);
    let text = read_until(&mut events, "approval.resolved").await;
    assert!(!text.contains("event: error"), "{text}");
    assert_eq!(stream_status(&app, SESSION).await["is_active"], true);
    fake.finish();
}

#[tokio::test]
async fn nothing_is_read_for_a_turn_that_never_waits() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = start_turn(&app, SESSION).await;
    fake.send("event: assistant.delta\ndata: {\"delta\":\"Hi\"}\n\n");
    tokio::time::sleep(Duration::from_millis(150)).await;
    fake.finish();
    status_where(&app, SESSION, |s| s["is_active"] == false).await;
    assert_eq!(fake.state.run_gets.load(Ordering::SeqCst), 0);
}

async fn stop_request(app: &Router, session: &str) -> (StatusCode, Value) {
    let request = Request::post(format!("/sessions/{session}/stop"))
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

#[tokio::test]
async fn stopping_a_turn_that_waits_interrupts_its_approval() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = parked_turn(&fake, &app).await;
    let mut events = attach(&app, SESSION).await;

    let (status, body) = stop_request(&app, SESSION).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!({"status": "stopping"}));
    assert_eq!(fake.state.stop_posts.load(Ordering::SeqCst), 1);

    // The stream ends, and the resolution is in it before `done`.
    let text = read_all(&mut events).await;
    let resolved = resolved_events(&text);
    assert_eq!(resolved.len(), 1, "{text}");
    assert_eq!(resolved[0]["request_id"], "req_1");
    assert_eq!(resolved[0]["resolution"], "interrupted");
    assert_eq!(resolved[0]["run_id"], RUN);
    assert_eq!(resolved[0]["message_id"], "msg_1");
    assert!(resolved[0].get("choice").is_none());
    assert!(text.find("approval.resolved").unwrap() < text.find("event: done").unwrap());
    status_where(&app, SESSION, |s| s["is_active"] == false).await;
}

#[tokio::test]
async fn the_watcher_does_not_say_expired_or_elsewhere_after_a_stop() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = start_turn(&app, SESSION).await;
    fake.set_pending(&["req_1"]);
    // An already elapsed wait: without the stop the watcher would say `expired`.
    fake.send(&approval_request_event_waiting("req_1", 0.0));
    status_where(&app, SESSION, |s| !s["pending_approval"].is_null()).await;
    let mut events = attach(&app, SESSION).await;

    let (status, _) = stop_request(&app, SESSION).await;
    assert_eq!(status, StatusCode::OK);
    tokio::time::sleep(Duration::from_millis(100)).await;

    let text = read_all(&mut events).await;
    let resolutions: Vec<_> = resolved_events(&text)
        .iter()
        .map(|event| event["resolution"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(resolutions, ["interrupted"], "{text}");
}

#[tokio::test]
async fn a_turn_that_ends_before_hermes_answers_the_stop_still_interrupts() {
    // Hermes ends the stream while it answers the stop: `done` can come first.
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = parked_turn(&fake, &app).await;
    let mut events = attach(&app, SESSION).await;
    let (status, _) = stop_request(&app, SESSION).await;
    assert_eq!(status, StatusCode::OK);
    let text = read_all(&mut events).await;
    assert_eq!(resolved_events(&text).len(), 1, "{text}");
    assert!(text.find("approval.resolved").unwrap() < text.find("event: done").unwrap());
}

#[tokio::test]
async fn stopping_a_turn_without_approval_just_stops_it() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = start_turn(&app, SESSION).await;
    let mut events = attach(&app, SESSION).await;
    let (status, body) = stop_request(&app, SESSION).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "stopping");
    let text = read_all(&mut events).await;
    assert!(resolved_events(&text).is_empty());
    assert_eq!(fake.state.run_gets.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn without_an_active_turn_there_is_nothing_to_stop() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let (status, body) = stop_request(&app, SESSION).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(code_of(&body), "stream_not_active");

    // Nor after the turn ended.
    let _turn = start_turn(&app, SESSION).await;
    fake.finish();
    status_where(&app, SESSION, |s| s["is_active"] == false).await;
    let (status, body) = stop_request(&app, SESSION).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(code_of(&body), "stream_not_active");
    assert_eq!(fake.state.stop_posts.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_run_hermes_does_not_know_is_not_found() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = parked_turn(&fake, &app).await;
    *fake.state.stop_answer.lock().unwrap() = (
        404,
        json!({"error": {"code": "run_not_found", "message": "Run not found"}}),
    );
    let (status, body) = stop_request(&app, SESSION).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(code_of(&body), "run_not_found");
    // The turn goes on, and its Approval is not announced as interrupted.
    assert_eq!(stream_status(&app, SESSION).await["is_active"], true);
    assert!(!stream_status(&app, SESSION).await["pending_approval"].is_null());
    fake.finish();
}

#[tokio::test]
async fn a_run_that_is_not_active_in_hermes_is_not_an_active_stream() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = start_turn(&app, SESSION).await;
    *fake.state.stop_answer.lock().unwrap() = (
        409,
        json!({"error": {"code": "run_not_active", "message": "not active"}}),
    );
    let (status, body) = stop_request(&app, SESSION).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(code_of(&body), "stream_not_active");
    fake.finish();
}

#[tokio::test]
async fn hermes_down_on_a_stop_is_hermes_unavailable_and_the_turn_goes_on() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let _turn = parked_turn(&fake, &app).await;
    *fake.state.stop_answer.lock().unwrap() = (503, json!({}));
    let (status, body) = stop_request(&app, SESSION).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(code_of(&body), "hermes_unavailable");

    // The turn was not stopped: when it ends later, nothing says it was interrupted.
    let mut events = attach(&app, SESSION).await;
    fake.finish();
    let text = read_all(&mut events).await;
    assert!(!text.contains("interrupted"), "{text}");
}

#[tokio::test]
async fn the_stop_route_validates_the_session_id() {
    let fake = FakeHermes::start().await;
    let app = app_for(&fake);
    let (status, body) = stop_request(&app, "a%2Fb").await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(code_of(&body), "invalid_conversation_id");

    let request = Request::post(format!("/sessions/{SESSION}/stop"))
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn the_spec_describes_the_stop_route() {
    let fake = FakeHermes::start().await;
    let db = sqlx::sqlite::SqlitePoolOptions::new()
        .connect_lazy("sqlite::memory:")
        .unwrap();
    let mut config = config(&fake.url);
    config.docs_enabled = true;
    let app = router(AppState::new(config, db));
    let (status, spec) = get_json(&app, "/openapi.json").await;
    assert_eq!(status, StatusCode::OK);

    let operation = &spec["paths"]["/sessions/{id}/stop"]["post"];
    assert_eq!(operation["security"], json!([{ "bearer": [] }]));
    for code in ["200", "401", "404", "422", "502"] {
        assert!(operation["responses"][code].is_object(), "{code}");
    }
    assert!(spec["components"]["schemas"]["StopAccepted"].is_object());
}
