//! Stream relay: starts agent turns in Hermes and relays their events, decoupled from the client.
//!
//! Hermes interrupts a turn as soon as the client of `POST /api/sessions/{id}/chat/stream`
//! disconnects, which happens whenever iOS backgrounds the app or switches networks. The sidecar
//! makes that request itself, from a task that outlives the client request: it reads every event
//! until `done`, keeps them in memory while the turn runs, and forwards them to the client for as
//! long as the client stays connected. See the "Chat streams" section of `README.md`.

use std::{
    collections::{HashMap, hash_map::Entry},
    convert::Infallible,
    pin::pin,
    sync::{
        Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use axum::{
    Json,
    body::{Body, Bytes},
    extract::{Path, State, rejection::BytesRejection},
    http::{HeaderMap, HeaderName, header},
    response::{IntoResponse, Response},
};
use futures_util::stream::{self, Stream, StreamExt};
use serde::Serialize;
use serde_json::Value;
use tokio::sync::{oneshot, watch};
use utoipa::ToSchema;
use utoipa_axum::{router::OpenApiRouter, routes};

use crate::{
    approval_watch::{self, Approvals},
    approvals::{self, PendingApproval},
    error::{AppError, ErrorBody},
    hermes::{HermesClient, HermesError},
    projects::validate_conversation_id,
    push::{Notification, Push},
    scheduled_tasks,
    state::AppState,
};

/// Tag of the stream routes in the OpenAPI spec.
const TAG: &str = "streams";

/// Longest wait for the next bytes from Hermes before the sidecar gives up on a turn, so that a
/// stuck connection cannot keep a conversation busy forever. Generous: tool calls can be silent.
const IDLE_TIMEOUT: Duration = Duration::from_secs(30 * 60);

/// The stream routes, to merge into the protected router.
pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(chat_stream))
        .routes(routes!(stream_status))
        .routes(routes!(attach_stream))
}

/// Body of `POST /sessions/{id}/chat/stream`, the same as for Hermes. Only documents it: the
/// sidecar checks that `message` is there and forwards the whole object, other fields included.
#[derive(ToSchema)]
pub struct ChatStreamRequest {
    /// The user message.
    #[schema(example = "Summarise the open issues")]
    pub message: String,
}

/// Starts a turn in a Hermes conversation and streams its events. The turn survives the client.
///
/// The body is forwarded to Hermes `POST /api/sessions/{id}/chat/stream` as is, and the response
/// is its Server-Sent Events stream, byte for byte (`run.started`, `assistant.delta`, `tool.*`,
/// `assistant.completed`, `run.*`, `done`). If the client disconnects, the sidecar keeps reading
/// the turn until `done`, so Hermes runs it to the end and saves it in the session. If the Hermes
/// stream fails, it ends with an `error` event whose data is an error body (`hermes_unavailable`).
#[utoipa::path(
    post,
    path = "/sessions/{id}/chat/stream",
    tag = TAG,
    security(("bearer" = [])),
    params(
        ("id" = String, Path, description = "Hermes session id", example = "20260412_101500_ab12cd"),
    ),
    request_body = ChatStreamRequest,
    responses(
        (status = OK, description = "The events of the turn, as Server-Sent Events", body = String, content_type = "text/event-stream"),
        (status = BAD_REQUEST, description = "The body is not a JSON object with a `message` (`invalid_request`)", body = ErrorBody),
        (status = UNAUTHORIZED, description = "Missing or invalid API key", body = ErrorBody),
        (status = NOT_FOUND, description = "Hermes has no session with this id (`session_not_found`)", body = ErrorBody),
        (status = UNPROCESSABLE_ENTITY, description = "Invalid session id (`invalid_conversation_id`)", body = ErrorBody),
        (status = BAD_GATEWAY, description = "Hermes is unreachable or failed (`hermes_unavailable`)", body = ErrorBody),
    )
)]
async fn chat_stream(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    body: Result<Bytes, BytesRejection>,
) -> Result<Response, AppError> {
    validate_session_id(&session_id)?;
    let request = parse_request(body)?;
    let events = start_turn(
        &state.hermes,
        state.push.clone(),
        &state.streams,
        &session_id,
        request,
    )
    .await?;
    Ok(sse_response(events))
}

/// Starts a relayed turn in `session_id` with `request` (the body for Hermes) and returns its
/// events once Hermes accepted it. The turn runs in its own task, so it goes on if the caller
/// drops the events, even before Hermes answers. Also used by the cron watch to deliver a Run.
pub(crate) async fn start_turn(
    hermes: &HermesClient,
    push: Option<Push>,
    streams: &StreamRelay,
    session_id: &str,
    request: Value,
) -> Result<impl Stream<Item = Bytes> + Send + use<>, AppError> {
    let handle = streams.begin(session_id)?;
    let events = handle.turn.events();
    let (ready_tx, ready_rx) = oneshot::channel();
    tokio::spawn(run_turn(hermes.clone(), push, handle, request, ready_tx));
    match ready_rx.await {
        Ok(Ok(())) => Ok(events),
        Ok(Err(error)) => Err(hermes_error(error)),
        Err(_) => Err(AppError::RelayFailed),
    }
}

/// Status of the active stream for a session.
#[derive(Debug, Serialize, ToSchema)]
pub struct StreamStatusResponse {
    /// Whether an agent turn is currently streaming for this session.
    #[schema(example = true)]
    pub is_active: bool,
    /// Message id of the active turn, if known.
    #[schema(example = "msg_01UrVhedgopyjZZmYfBHSF4c")]
    pub message_id: Option<String>,
    /// UTC timestamp when the turn started, in ISO 8601 / RFC 3339 format.
    #[schema(example = "2026-11-28T09:00:00Z")]
    pub started_at: Option<String>,
    /// The Approval the turn waits for, `null` when it waits for none. Lets a reopened
    /// Conversation or a second Device show the card. Clients that ignore it are not affected.
    pub pending_approval: Option<PendingApproval>,
}

/// Checks if an agent turn is currently streaming for this conversation.
#[utoipa::path(
    get,
    path = "/sessions/{id}/stream/status",
    tag = TAG,
    security(("bearer" = [])),
    params(
        ("id" = String, Path, description = "Hermes session id", example = "20260412_101500_ab12cd"),
    ),
    responses(
        (status = OK, description = "Stream status for this session", body = StreamStatusResponse),
        (status = UNAUTHORIZED, description = "Missing or invalid API key", body = ErrorBody),
        (status = UNPROCESSABLE_ENTITY, description = "Invalid session id (`invalid_conversation_id`)", body = ErrorBody),
    )
)]
async fn stream_status(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
) -> Result<Json<StreamStatusResponse>, AppError> {
    validate_session_id(&session_id)?;
    if let Some(turn) = state.streams.get_turn(&session_id) {
        let pending_approval = pending_approval_of(&state.hermes, &turn).await;
        Ok(Json(StreamStatusResponse {
            is_active: true,
            message_id: turn.message_id(),
            started_at: Some(turn.started_at().to_owned()),
            pending_approval,
        }))
    } else {
        Ok(Json(StreamStatusResponse {
            is_active: false,
            message_id: None,
            started_at: None,
            pending_approval: None,
        }))
    }
}

/// The Approval `turn` waits for. Only a turn that relayed an `approval.request` asks Hermes, so
/// that a turn that never waits costs no call. A Hermes that cannot answer shows no Approval: the
/// status stays usable, and the card comes with the next one.
async fn pending_approval_of(hermes: &HermesClient, turn: &Turn) -> Option<PendingApproval> {
    if !turn.approval_requested() {
        return None;
    }
    let run_id = turn.run_id()?;
    match approvals::pending_approvals(hermes, &run_id).await {
        Ok(pending) => pending.into_iter().next().map(|control| control.approval),
        Err(error) => {
            tracing::warn!(%error, "cannot read the pending approval of the run");
            None
        }
    }
}

/// Attaches to an active stream for a session, replaying buffered events then streaming live.
#[utoipa::path(
    get,
    path = "/sessions/{id}/stream",
    tag = TAG,
    security(("bearer" = [])),
    params(
        ("id" = String, Path, description = "Hermes session id", example = "20260412_101500_ab12cd"),
        ("Last-Event-ID" = Option<String>, Header, description = "ID of the last received event, to resume the stream"),
    ),
    responses(
        (status = OK, description = "The events of the active turn, as Server-Sent Events", body = String, content_type = "text/event-stream"),
        (status = UNAUTHORIZED, description = "Missing or invalid API key", body = ErrorBody),
        (status = NOT_FOUND, description = "No stream is currently active for this conversation (`stream_not_active`)", body = ErrorBody),
        (status = UNPROCESSABLE_ENTITY, description = "Invalid session id (`invalid_conversation_id`)", body = ErrorBody),
    )
)]
async fn attach_stream(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, AppError> {
    validate_session_id(&session_id)?;
    let turn = state
        .streams
        .get_turn(&session_id)
        .ok_or(AppError::StreamNotActive)?;

    let last_event_id = headers
        .get("last-event-id")
        .and_then(|val| val.to_str().ok())
        .and_then(|s| s.parse::<usize>().ok());
    let start_index = last_event_id.unwrap_or(0);

    let events = turn.events_from(start_index);
    Ok(sse_response(events))
}

/// A conversation id that is also safe as a URL path segment: `.` and `..` would be resolved as
/// dot segments, even percent-encoded.
pub(crate) fn validate_session_id(id: &str) -> Result<(), AppError> {
    validate_conversation_id(id)?;
    if matches!(id, "." | "..") {
        return Err(AppError::InvalidConversationId);
    }
    Ok(())
}

/// The JSON object to forward to Hermes. Only `message` is checked: Hermes validates the rest.
fn parse_request(body: Result<Bytes, BytesRejection>) -> Result<Value, AppError> {
    let body = body.map_err(|rejection| AppError::InvalidRequest(rejection.body_text()))?;
    let request: Value = serde_json::from_slice(&body)
        .map_err(|error| AppError::InvalidRequest(format!("the body is not JSON: {error}")))?;
    match request.get("message") {
        None | Some(Value::Null) => Err(AppError::InvalidRequest(
            "the body must be a JSON object with a `message`".to_owned(),
        )),
        Some(_) => Ok(request),
    }
}

/// Hermes answers 404 for an unknown session and 409 for a turn it already runs.
fn hermes_error(error: HermesError) -> AppError {
    match error {
        HermesError::Status(404) => AppError::SessionNotFound,
        HermesError::Status(409) => AppError::TurnAlreadyRunning,
        error => AppError::Hermes(error),
    }
}

fn sse_response(events: impl Stream<Item = Bytes> + Send + 'static) -> Response {
    let headers = [
        (header::CONTENT_TYPE, "text/event-stream"),
        (header::CACHE_CONTROL, "no-cache"),
        // Asks proxies such as nginx not to hold events back.
        (HeaderName::from_static("x-accel-buffering"), "no"),
    ];
    let body = Body::from_stream(events.map(Ok::<_, Infallible>));
    (headers, body).into_response()
}

/// Runs a turn to its end, whatever happens to the client: calls Hermes, tells the handler how it
/// answered, then reads the events into the log of the turn. Dropping `handle` frees the session.
/// A turn that completed then notifies the registered Devices, once the session is free.
async fn run_turn(
    hermes: HermesClient,
    push: Option<Push>,
    handle: TurnHandle,
    request: Value,
    ready: oneshot::Sender<Result<(), HermesError>>,
) {
    // With push on, the jobs that exist before the turn tell which ones it created (see
    // `scheduled_tasks`). Without the list, the turn just links nothing.
    let jobs_before = match &push {
        Some(_) => scheduled_tasks::task_ids(&hermes).await.ok(),
        None => None,
    };
    let response = match hermes.chat_stream(&handle.session_id, &request).await {
        Ok(response) => response,
        Err(error) => {
            // Free the session first, so that a client retrying at once is not told a turn runs.
            drop(handle);
            let _ = ready.send(Err(error));
            return;
        }
    };
    // The client may be gone already: the turn goes on anyway.
    let _ = ready.send(Ok(()));
    let mut tracker = OutcomeTracker::default();
    let outcome = {
        // Reads the run while the turn waits for an Approval; stops with the turn.
        let _watcher = StopOnDrop(tokio::spawn(approval_watch::watch(
            hermes.clone(),
            Arc::clone(&handle.turn),
            handle.relay.approval_poll_interval,
        )));
        read_events_into(&handle.turn, response, &mut tracker).await
    };
    let session_id = handle.session_id.clone();
    drop(handle);
    tracing::debug!(%session_id, ?outcome, "turn finished");
    let Some(push) = push else { return };
    if tracker.used_cron_tool
        && let Some(before) = jobs_before
    {
        scheduled_tasks::link_new_tasks(&hermes, push.db(), &session_id, &before).await;
    }
    if outcome == TurnOutcome::Completed {
        // Read now that the session is free: a slow Hermes only delays the notification.
        let (title, reply) = crate::push::reply_content(&hermes, &session_id).await;
        let notification =
            Notification::reply(&session_id).with_content(title.as_deref(), reply.as_deref());
        push.notify(&notification).await;
    }
}

/// Aborts the task when dropped: the task cannot outlive what it serves, also if that panics.
struct StopOnDrop(tokio::task::JoinHandle<()>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// How a turn ended, as read from the Hermes stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TurnOutcome {
    /// `done`, with no `error` or `run.failed` before it.
    Completed,
    /// `done` after an `error` or `run.failed`, or a stream the sidecar gave up on.
    Failed,
    /// The body ended without `done`.
    Incomplete,
}

/// Follows the events of a turn to tell how it ended.
#[derive(Default)]
struct OutcomeTracker {
    failed: bool,
    /// The agent called a tool that manages cron jobs (`scheduled_tasks::mentions_cron_tool`).
    used_cron_tool: bool,
    /// Hermes asked for an Approval (`approval.request`).
    approval_requested: bool,
    /// The `request_id` and wait of an `approval.request` that `relay_event` has not taken yet.
    new_approval: Option<(String, Option<f64>)>,
}

impl OutcomeTracker {
    /// Records `event`; returns the outcome once it is `done`.
    fn record(&mut self, event: &[u8]) -> Option<TurnOutcome> {
        match event_name(event).as_deref() {
            Some("error" | "run.failed") => {
                self.failed = true;
                None
            }
            Some("tool.started") => {
                if event_data(event).is_some_and(|data| scheduled_tasks::mentions_cron_tool(&data))
                {
                    self.used_cron_tool = true;
                }
                None
            }
            Some("approval.request") => {
                self.approval_requested = true;
                self.new_approval = event_data(event).and_then(|data| {
                    let request_id = data.get("request_id")?.as_str()?.to_owned();
                    Some((request_id, data.get("timeout_s").and_then(Value::as_f64)))
                });
                None
            }
            Some("done") if self.failed => Some(TurnOutcome::Failed),
            Some("done") => Some(TurnOutcome::Completed),
            _ => None,
        }
    }
}

/// Reads the SSE body of Hermes into `turn`, one event at a time, until `done`, the end of the
/// body, or a failure (logged as a last `error` event).
#[cfg(test)]
async fn read_events(turn: &Turn, response: reqwest::Response) -> TurnOutcome {
    read_events_into(turn, response, &mut OutcomeTracker::default()).await
}

/// [`read_events`], recording what the turn did in `tracker`.
async fn read_events_into(
    turn: &Turn,
    response: reqwest::Response,
    tracker: &mut OutcomeTracker,
) -> TurnOutcome {
    let mut body = pin!(response.bytes_stream());
    let mut framer = Framer::default();
    loop {
        let chunk = match tokio::time::timeout(IDLE_TIMEOUT, body.next()).await {
            Ok(Some(Ok(chunk))) => chunk,
            Ok(Some(Err(error))) => {
                let error = HermesError::InvalidResponse(error);
                tracing::warn!(%error, "the Hermes stream failed");
                turn.push(error_event(&error.to_string()));
                return TurnOutcome::Failed;
            }
            Ok(None) => break,
            Err(_) => {
                tracing::warn!("Hermes sent nothing for 30 minutes, giving up on the turn");
                turn.push(error_event("Hermes sent nothing for 30 minutes"));
                return TurnOutcome::Failed;
            }
        };
        for event in framer.push(&chunk) {
            if let Some(outcome) = relay_event(turn, tracker, event) {
                return outcome;
            }
        }
    }
    if let Some(event) = framer.finish()
        && let Some(outcome) = relay_event(turn, tracker, event)
    {
        return outcome;
    }
    TurnOutcome::Incomplete
}

/// Learns what `event` says about the turn, then logs it for the clients. Returns the outcome
/// once the event is `done`.
fn relay_event(turn: &Turn, tracker: &mut OutcomeTracker, event: Bytes) -> Option<TurnOutcome> {
    if let Some(msg_id) = extract_message_id(&event) {
        turn.set_message_id(msg_id);
    }
    if turn.run_id().is_none()
        && let Some(run_id) = extract_run_id(&event)
    {
        turn.set_run_id(run_id);
    }
    let outcome = tracker.record(&event);
    if tracker.approval_requested {
        turn.mark_approval_requested();
    }
    if let Some((request_id, timeout_s)) = tracker.new_approval.take() {
        turn.approvals().opened(request_id, timeout_s);
    }
    if outcome.is_some() && turn.approvals().is_stopping() {
        // The stop is being answered while the turn already ends: the resolutions come before
        // `done`, which closes the stream.
        turn.announce_interrupted();
    }
    turn.push(event);
    outcome
}

/// The `error` event the sidecar adds when the Hermes stream fails.
fn error_event(message: &str) -> Bytes {
    let data = serde_json::json!({ "error": { "code": "hermes_unavailable", "message": message } });
    Bytes::from(format!("event: error\ndata: {data}\n\n"))
}

/// Cuts an SSE body into events, each kept byte for byte with the blank line that ends it.
#[derive(Default)]
struct Framer {
    pending: Vec<u8>,
}

impl Framer {
    /// The events completed by `chunk`.
    fn push(&mut self, chunk: &[u8]) -> Vec<Bytes> {
        self.pending.extend_from_slice(chunk);
        let mut events = Vec::new();
        while let Some(end) = event_end(&self.pending) {
            let rest = self.pending.split_off(end);
            events.push(Bytes::from(std::mem::replace(&mut self.pending, rest)));
        }
        events
    }

    /// What is left when the body ends: a last event without its blank line, completed with one.
    fn finish(self) -> Option<Bytes> {
        if self.pending.iter().all(u8::is_ascii_whitespace) {
            return None;
        }
        let mut event = self.pending;
        event.extend_from_slice(b"\n\n");
        Some(Bytes::from(event))
    }
}

/// Index just past the first blank line (`\n\n` or `\r\n\r\n`) in `bytes`.
fn event_end(bytes: &[u8]) -> Option<usize> {
    (0..bytes.len()).find_map(|i| {
        let rest = &bytes[i..];
        if rest.starts_with(b"\r\n\r\n") {
            Some(i + 4)
        } else if rest.starts_with(b"\n\n") {
            Some(i + 2)
        } else {
            None
        }
    })
}

/// The type of an event: its `event:` field, or else the `type` of its JSON data.
fn event_name(event: &[u8]) -> Option<String> {
    let text = std::str::from_utf8(event).ok()?;
    let mut data = Vec::new();
    for line in text.lines() {
        if let Some(name) = field(line, "event") {
            return Some(name.to_owned());
        }
        if let Some(value) = field(line, "data") {
            data.push(value);
        }
    }
    let data: Value = serde_json::from_str(&data.join("\n")).ok()?;
    data.get("type")?.as_str().map(str::to_owned)
}

/// The value of `line` if it is the field `name` (`name: value` or `name:value`).
fn field<'a>(line: &'a str, name: &str) -> Option<&'a str> {
    let value = line.strip_prefix(name)?.strip_prefix(':')?;
    Some(value.strip_prefix(' ').unwrap_or(value))
}

/// The JSON of an SSE event's `data` lines, if any.
fn event_data(event: &[u8]) -> Option<Value> {
    let text = std::str::from_utf8(event).ok()?;
    let data: Vec<&str> = text
        .lines()
        .filter_map(|line| field(line, "data"))
        .collect();
    if data.is_empty() {
        return None;
    }
    serde_json::from_str(&data.join("\n")).ok()
}

/// Extracts a message ID from an SSE event data payload, if present.
fn extract_message_id(event: &[u8]) -> Option<String> {
    let text = std::str::from_utf8(event).ok()?;
    let mut data_lines = Vec::new();
    for line in text.lines() {
        if let Some(val) = field(line, "data") {
            data_lines.push(val);
        }
    }
    if data_lines.is_empty() {
        return None;
    }
    let data: Value = serde_json::from_str(&data_lines.join("\n")).ok()?;
    if let Some(id) = data.get("message_id").and_then(Value::as_str) {
        return Some(id.to_owned());
    }
    if let Some(id) = data
        .get("message")
        .and_then(|m| m.get("id"))
        .and_then(Value::as_str)
    {
        return Some(id.to_owned());
    }
    None
}

/// The `run_id` an event of Hermes carries, if any.
fn extract_run_id(event: &[u8]) -> Option<String> {
    let data = event_data(event)?;
    data.get("run_id")?.as_str().map(str::to_owned)
}

/// Prepends an `id: {id}\n` field to the event if not already present, skipping comment frames.
fn add_event_id(event: &[u8], id: usize) -> Bytes {
    if let Ok(text) = std::str::from_utf8(event) {
        let trimmed = text.trim_start();
        if trimmed.starts_with(':') && !trimmed.contains("\ndata:") {
            return Bytes::copy_from_slice(event);
        }
        if text
            .lines()
            .any(|l| l.starts_with("id:") || l.starts_with("id :"))
        {
            return Bytes::copy_from_slice(event);
        }
        let mut formatted = format!("id: {id}\n");
        formatted.push_str(text);
        Bytes::from(formatted)
    } else {
        Bytes::copy_from_slice(event)
    }
}

/// Formats current UTC time as an ISO 8601 / RFC 3339 string.
pub(crate) fn iso8601_now() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let now = SystemTime::now();
    let duration = now.duration_since(UNIX_EPOCH).unwrap_or_default();
    iso8601(duration.as_secs())
}

/// Formats a Unix time in seconds as an ISO 8601 / RFC 3339 string, in UTC.
pub(crate) fn iso8601(secs: u64) -> String {
    let days = (secs / 86400) as i64;
    let time_secs = (secs % 86400) as u32;
    let hours = time_secs / 3600;
    let minutes = (time_secs % 3600) / 60;
    let seconds = time_secs % 60;

    let z = days + 719468;
    let era = (if z >= 0 { z } else { z - 146096 }) / 146097;
    let doe = (z - era * 146097) as u32;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };

    format!("{y:04}-{m:02}-{d:02}T{hours:02}:{minutes:02}:{seconds:02}Z")
}

/// Turns running in Hermes through the sidecar, by session id. A turn is removed as soon as it
/// finishes: Hermes then has the whole exchange, so its events are not kept.
#[derive(Clone)]
pub struct StreamRelay {
    turns: Arc<RwLock<HashMap<String, Vec<Arc<Turn>>>>>,
    /// How often a turn that waits for an Approval has its run read.
    approval_poll_interval: Duration,
}

impl Default for StreamRelay {
    fn default() -> Self {
        Self {
            turns: Arc::default(),
            approval_poll_interval: approval_watch::POLL_INTERVAL,
        }
    }
}

impl StreamRelay {
    /// The same relay, reading the run of a turn that waits for an Approval every `interval`
    /// instead of every [`approval_watch::POLL_INTERVAL`]. For tests, which cannot wait seconds.
    #[must_use]
    pub fn with_approval_poll_interval(mut self, interval: Duration) -> Self {
        self.approval_poll_interval = interval;
        self
    }

    /// True while a turn started through the sidecar runs in this session.
    pub fn is_running(&self, session_id: &str) -> bool {
        self.read()
            .get(session_id)
            .map(|turns| !turns.is_empty())
            .unwrap_or(false)
    }

    /// The active turn running in this session, if any.
    pub(crate) fn get_turn(&self, session_id: &str) -> Option<Arc<Turn>> {
        self.read()
            .get(session_id)
            .and_then(|turns| turns.first().cloned())
    }

    /// The events of the turn running in this session, from its first one, until it finishes.
    pub fn subscribe(&self, session_id: &str) -> Option<impl Stream<Item = Bytes> + Send + use<>> {
        let turn = self.get_turn(session_id)?;
        Some(turn.events())
    }

    /// Registers a new turn in this session.
    fn begin(&self, session_id: &str) -> Result<TurnHandle, AppError> {
        let turn = Arc::new(Turn::new());
        self.write()
            .entry(session_id.to_owned())
            .or_default()
            .push(Arc::clone(&turn));
        Ok(TurnHandle {
            relay: self.clone(),
            session_id: session_id.to_owned(),
            turn,
        })
    }

    // The map stays consistent even if a holder panicked: every change is a single call.
    fn read(&self) -> RwLockReadGuard<'_, HashMap<String, Vec<Arc<Turn>>>> {
        self.turns.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, HashMap<String, Vec<Arc<Turn>>>> {
        self.turns.write().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Owns a registered turn: dropping it finishes the turn and frees the session, also when the
/// relay task panics.
struct TurnHandle {
    relay: StreamRelay,
    session_id: String,
    turn: Arc<Turn>,
}

impl Drop for TurnHandle {
    fn drop(&mut self) {
        self.turn.finish();
        let mut turns = self.relay.write();
        if let Entry::Occupied(mut entry) = turns.entry(self.session_id.clone()) {
            entry
                .get_mut()
                .retain(|turn| !Arc::ptr_eq(turn, &self.turn));
            if entry.get().is_empty() {
                entry.remove();
            }
        }
    }
}

/// One turn: the events Hermes sent so far, shared with every client that follows it.
pub(crate) struct Turn {
    log: watch::Sender<Log>,
    started_at: String,
    message_id: RwLock<Option<String>>,
    /// The `run_id` Hermes gives the turn in its events, kept to ask Hermes about the run.
    run_id: RwLock<Option<String>>,
    /// Hermes sent an `approval.request` in this turn.
    approval_requested: AtomicBool,
    /// Held while an answer to an Approval is checked and sent to Hermes: answers go one at a time.
    answer_lock: tokio::sync::Mutex<()>,
    /// The Approvals of the turn, watched until they are resolved.
    approvals: Approvals,
}

#[derive(Default)]
struct Log {
    /// Each SSE event as Hermes framed it, in order.
    events: Vec<Bytes>,
    /// No event will be added.
    finished: bool,
}

impl Turn {
    fn new() -> Self {
        Self {
            log: watch::Sender::new(Log::default()),
            started_at: iso8601_now(),
            message_id: RwLock::new(None),
            run_id: RwLock::new(None),
            approval_requested: AtomicBool::new(false),
            answer_lock: tokio::sync::Mutex::new(()),
            approvals: Approvals::default(),
        }
    }

    pub(crate) fn push(&self, event: Bytes) {
        self.log.send_modify(|log| {
            let id = log.events.len() + 1;
            log.events.push(add_event_id(&event, id));
        });
    }

    fn set_message_id(&self, id: String) {
        let mut guard = self
            .message_id
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if guard.is_none() {
            *guard = Some(id);
        }
    }

    pub fn message_id(&self) -> Option<String> {
        self.message_id
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn set_run_id(&self, id: String) {
        let mut guard = self.run_id.write().unwrap_or_else(PoisonError::into_inner);
        if guard.is_none() {
            *guard = Some(id);
        }
    }

    /// The Hermes run of this turn, once an event has named it.
    pub(crate) fn run_id(&self) -> Option<String> {
        self.run_id
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn mark_approval_requested(&self) {
        self.approval_requested.store(true, Ordering::Relaxed);
    }

    /// Whether Hermes asked for an Approval during this turn (it may be answered by now).
    pub(crate) fn approval_requested(&self) -> bool {
        self.approval_requested.load(Ordering::Relaxed)
    }

    pub fn started_at(&self) -> &str {
        &self.started_at
    }

    /// Taken while an answer to an Approval is checked and sent to Hermes.
    pub(crate) fn answer_lock(&self) -> &tokio::sync::Mutex<()> {
        &self.answer_lock
    }

    pub(crate) fn approvals(&self) -> &Approvals {
        &self.approvals
    }

    /// Writes `approval.resolved` with `interrupted` for every Approval still open. Each one is
    /// announced once: the open ones are taken out.
    pub(crate) fn announce_interrupted(&self) {
        let Some(run_id) = self.run_id() else { return };
        for request_id in self.approvals.interrupted() {
            self.push(crate::approval_watch::resolved_event(
                &request_id,
                &crate::approval_watch::Resolution::Interrupted,
                &run_id,
                self.message_id().as_deref(),
            ));
        }
    }

    fn finish(&self) {
        self.log.send_modify(|log| log.finished = true);
    }

    /// Every event from the first one, then each new one as it comes, until the turn finishes.
    fn events(&self) -> impl Stream<Item = Bytes> + Send + use<> {
        self.events_from(0)
    }

    /// Events starting from `start_index` in the buffer, then live events until done.
    pub fn events_from(&self, start_index: usize) -> impl Stream<Item = Bytes> + Send + use<> {
        replay(self.log.subscribe(), start_index)
    }
}

fn replay(
    receiver: watch::Receiver<Log>,
    start_index: usize,
) -> impl Stream<Item = Bytes> + Send + 'static {
    stream::unfold(
        (receiver, start_index, false),
        |(mut receiver, next, mut closed)| async move {
            loop {
                // The borrow must end before any await: it holds a lock.
                let (event, finished) = {
                    let log = receiver.borrow_and_update();
                    (log.events.get(next).cloned(), log.finished)
                };
                if let Some(event) = event {
                    return Some((event, (receiver, next + 1, closed)));
                }
                if finished || closed {
                    return None;
                }
                // An error means the turn is gone: what it left was read above.
                closed = receiver.changed().await.is_err();
            }
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(events: &[Bytes]) -> Vec<&str> {
        events
            .iter()
            .map(|event| std::str::from_utf8(event).unwrap())
            .collect()
    }

    #[test]
    fn frames_events_across_chunks() {
        let mut framer = Framer::default();
        assert!(framer.push(b"event: run.started\ndata: {}\n").is_empty());
        let events =
            framer.push(b"\nevent: assistant.delta\ndata: {\"delta\":\"Hi\"}\n\nevent: do");
        assert_eq!(
            text(&events),
            [
                "event: run.started\ndata: {}\n\n",
                "event: assistant.delta\ndata: {\"delta\":\"Hi\"}\n\n",
            ]
        );
        let events = framer.push(b"ne\ndata: {}\n\n");
        assert_eq!(text(&events), ["event: done\ndata: {}\n\n"]);
        assert!(framer.finish().is_none());
    }

    #[test]
    fn frames_crlf_events() {
        let mut framer = Framer::default();
        let events = framer.push(b"event: run.started\r\ndata: {}\r\n\r\n: ping\r\n\r");
        assert_eq!(text(&events), ["event: run.started\r\ndata: {}\r\n\r\n"]);
        let events = framer.push(b"\n");
        assert_eq!(text(&events), [": ping\r\n\r\n"]);
    }

    #[test]
    fn completes_a_last_event_without_its_blank_line() {
        let mut framer = Framer::default();
        assert!(framer.push(b"event: done\ndata: {}").is_empty());
        assert_eq!(framer.finish().unwrap(), "event: done\ndata: {}\n\n");

        let mut framer = Framer::default();
        assert!(framer.push(b"\n").is_empty());
        assert!(framer.finish().is_none());
    }

    #[test]
    fn names_events() {
        assert_eq!(event_name(b"event: done\ndata: {}\n\n").unwrap(), "done");
        assert_eq!(event_name(b"event:done\n\n").unwrap(), "done");
        assert_eq!(
            event_name(b"data: {\"type\": \"done\"}\r\n\r\n").unwrap(),
            "done"
        );
        assert_eq!(event_name(b"data: {\"delta\": \"x\"}\n\n"), None);
        assert_eq!(event_name(b": ping\n\n"), None);
        // A field must be the whole name before the colon.
        assert_eq!(event_name(b"events: done\n\n"), None);
    }

    #[test]
    fn rejects_dot_segments_as_session_ids() {
        assert!(validate_session_id("20260412_101500_ab12cd").is_ok());
        assert!(validate_session_id("...").is_ok());
        for id in [".", "..", "", "a/b", "a b"] {
            assert!(validate_session_id(id).is_err(), "{id:?}");
        }
    }

    #[test]
    fn requires_a_message() {
        let parse = |body: &str| parse_request(Ok(Bytes::from(body.to_owned())));
        assert!(parse(r#"{"message": "Hi", "model": "x"}"#).is_ok());
        assert!(parse(r#"{"message": [{"type": "text", "text": "Hi"}]}"#).is_ok());
        for body in ["", "not json", "[]", "\"Hi\"", "{}", r#"{"message": null}"#] {
            assert!(
                matches!(parse(body), Err(AppError::InvalidRequest(_))),
                "{body:?}"
            );
        }
    }

    #[test]
    fn allows_multiple_turns_per_session() {
        let relay = StreamRelay::default();
        let handle1 = relay.begin("a").unwrap();
        assert!(relay.is_running("a"));
        let handle2 = relay.begin("a").unwrap();
        assert!(relay.is_running("a"));
        let other = relay.begin("b").unwrap();

        drop(handle1);
        assert!(relay.is_running("a"));
        drop(handle2);
        assert!(!relay.is_running("a"));
        assert!(relay.is_running("b"));
        drop(other);
    }

    #[tokio::test]
    async fn replays_a_turn_to_late_and_early_subscribers() {
        let relay = StreamRelay::default();
        let handle = relay.begin("a").unwrap();
        let early = relay.subscribe("a").unwrap();
        handle.turn.push(Bytes::from_static(b"one\n\n"));
        let late = relay.subscribe("a").unwrap();
        handle.turn.push(Bytes::from_static(b"two\n\n"));
        drop(handle);
        assert!(relay.subscribe("a").is_none());

        for events in [early.collect::<Vec<_>>().await, late.collect().await] {
            assert_eq!(text(&events), ["id: 1\none\n\n", "id: 2\ntwo\n\n"]);
        }
    }

    #[tokio::test]
    async fn replays_from_specific_index() {
        let relay = StreamRelay::default();
        let handle = relay.begin("a").unwrap();
        handle.turn.push(Bytes::from_static(b"one\n\n"));
        handle.turn.push(Bytes::from_static(b"two\n\n"));
        handle.turn.push(Bytes::from_static(b"three\n\n"));

        let resumed = handle.turn.events_from(2);
        drop(handle);
        let events = resumed.collect::<Vec<_>>().await;
        assert_eq!(text(&events), ["id: 3\nthree\n\n"]);
    }

    #[test]
    fn extracts_message_id_from_events() {
        assert_eq!(
            extract_message_id(b"event: assistant.delta\ndata: {\"message_id\":\"msg_123\"}\n\n"),
            Some("msg_123".to_owned())
        );
        assert_eq!(
            extract_message_id(
                b"event: message.started\ndata: {\"message\":{\"id\":\"msg_456\"}}\n\n"
            ),
            Some("msg_456".to_owned())
        );
        assert_eq!(
            extract_message_id(b"event: run.started\ndata: {}\n\n"),
            None
        );
    }

    fn outcome_of(events: &[&[u8]]) -> Option<TurnOutcome> {
        let mut tracker = OutcomeTracker::default();
        events.iter().find_map(|event| tracker.record(event))
    }

    #[test]
    fn extracts_the_run_id_from_events() {
        assert_eq!(
            extract_run_id(b"event: run.started\ndata: {\"run_id\":\"run_1\"}\n\n"),
            Some("run_1".to_owned())
        );
        assert_eq!(extract_run_id(b"event: run.started\ndata: {}\n\n"), None);
        assert_eq!(extract_run_id(b": keepalive\n\n"), None);
    }

    #[test]
    fn remembers_the_run_and_the_approval_request() {
        let turn = Turn::new();
        let mut tracker = OutcomeTracker::default();
        relay_event(
            &turn,
            &mut tracker,
            Bytes::from_static(b"event: run.started\ndata: {\"run_id\":\"run_1\"}\n\n"),
        );
        assert_eq!(turn.run_id().as_deref(), Some("run_1"));
        assert!(!turn.approval_requested());
        relay_event(
            &turn,
            &mut tracker,
            Bytes::from_static(b"event: approval.request\ndata: {\"run_id\":\"run_2\"}\n\n"),
        );
        // The first run id stays.
        assert_eq!(turn.run_id().as_deref(), Some("run_1"));
        assert!(turn.approval_requested());
    }

    #[test]
    fn a_turn_completes_on_done_without_failure() {
        assert_eq!(
            outcome_of(&[
                b"event: run.started\ndata: {}\n\n",
                b"event: run.completed\ndata: {}\n\n",
                b"event: done\ndata: {}\n\n",
            ]),
            Some(TurnOutcome::Completed)
        );
        assert_eq!(
            outcome_of(&[b"data: {\"type\": \"done\"}\n\n"]),
            Some(TurnOutcome::Completed)
        );
    }

    #[test]
    fn a_turn_fails_on_error_or_run_failed_before_done() {
        for failure in [
            &b"event: error\ndata: {}\n\n"[..],
            b"event: run.failed\ndata: {\"error\": \"boom\"}\n\n",
        ] {
            assert_eq!(
                outcome_of(&[failure, b"event: done\ndata: {}\n\n"]),
                Some(TurnOutcome::Failed)
            );
        }
        assert_eq!(outcome_of(&[b"event: run.started\ndata: {}\n\n"]), None);
    }

    #[test]
    fn a_failure_is_remembered_and_read_from_the_data_too() {
        assert_eq!(
            outcome_of(&[
                b"data: {\"type\": \"error\"}\n\n",
                b"event: assistant.delta\ndata: {}\n\n",
                b"event: run.completed\ndata: {}\n\n",
                b"data: {\"type\": \"done\"}\n\n",
            ]),
            Some(TurnOutcome::Failed)
        );
        assert_eq!(
            outcome_of(&[
                b"event: run.failed\r\ndata: {}\r\n\r\n",
                b"event: done\r\ndata: {}\r\n\r\n",
            ]),
            Some(TurnOutcome::Failed)
        );
        // Only the event type counts, not what the agent wrote.
        assert_eq!(
            outcome_of(&[
                b": keep-alive\n\n",
                b"event: assistant.delta\ndata: {\"delta\": \"event: error\", \"type\": \"error\"}\n\n",
                b"event: done\ndata: {}\n\n",
            ]),
            Some(TurnOutcome::Completed)
        );
    }

    /// Reads `body` as the Hermes stream of a turn. Returns the outcome and the events logged.
    async fn read(body: &'static str) -> (TurnOutcome, Vec<Bytes>) {
        let turn = Turn::new();
        let response = reqwest::Response::from(axum::http::Response::new(body));
        let outcome = read_events(&turn, response).await;
        let events = turn.log.borrow().events.clone();
        (outcome, events)
    }

    #[tokio::test]
    async fn reads_the_outcome_of_a_stream() {
        let (outcome, events) =
            read("event: run.started\ndata: {}\n\nevent: done\ndata: {}\n\n").await;
        assert_eq!(outcome, TurnOutcome::Completed);
        assert_eq!(events.len(), 2);

        let (outcome, _) = read("event: error\ndata: {}\n\nevent: done\ndata: {}\n\n").await;
        assert_eq!(outcome, TurnOutcome::Failed);

        for body in [
            "",
            "\n",
            "event: run.started\ndata: {}\n\n",
            "event: run.started",
        ] {
            assert_eq!(read(body).await.0, TurnOutcome::Incomplete, "{body:?}");
        }
    }

    #[tokio::test]
    async fn stops_reading_at_done() {
        // An `error` after `done` is not part of the turn.
        let (outcome, events) = read("event: done\ndata: {}\n\nevent: error\ndata: {}\n\n").await;
        assert_eq!(outcome, TurnOutcome::Completed);
        assert_eq!(text(&events), ["id: 1\nevent: done\ndata: {}\n\n"]);
    }

    #[tokio::test]
    async fn reads_a_last_done_without_its_blank_line() {
        let (outcome, events) = read("event: run.started\ndata: {}\n\nevent: done\ndata: {}").await;
        assert_eq!(outcome, TurnOutcome::Completed);
        assert_eq!(text(&events)[1], "id: 2\nevent: done\ndata: {}\n\n");

        let (outcome, _) = read("event: done\ndata: {}\n").await;
        assert_eq!(outcome, TurnOutcome::Completed);

        // A failure before it still counts.
        let (outcome, _) = read("event: run.failed\ndata: {}\n\nevent: done\ndata: {}").await;
        assert_eq!(outcome, TurnOutcome::Failed);
        let (outcome, _) = read("event: run.failed\ndata: {}").await;
        assert_eq!(outcome, TurnOutcome::Incomplete);
    }
}
