//! Approvals: when Hermes parks a relayed turn on a command that needs the user's consent, the
//! sidecar reads the pending Approval from the run (`GET /v1/runs/{run_id}`), so that a reopened
//! Conversation or a second Device can show it. See the "Approvals" section of `README.md`.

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
    error::{AppError, ErrorBody, JsonBody},
    hermes::{HermesClient, HermesError, encode_path_segment},
    state::AppState,
    stream::validate_session_id,
};

/// Tag of the approval route in the OpenAPI spec.
const TAG: &str = "streams";

/// The approval routes, to merge into the protected router.
pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(answer_approval))
        .routes(routes!(stop_turn))
}

/// Body of `POST /sessions/{id}/approval`. Not `Debug`: the choice stays out of logs.
#[derive(Deserialize, ToSchema)]
pub struct ApprovalAnswer {
    /// The `request_id` of the Approval, from its `approval.request` event or from
    /// `pending_approval` in the stream status.
    #[schema(example = "7f3c2a9e1b4d")]
    pub request_id: String,
    /// The answer: `once`, `session`, `always` or `deny`. Sent to Hermes as it is: Hermes
    /// refuses one that is not in the `choices` of the Approval.
    #[schema(example = "once")]
    pub choice: String,
}

/// What Hermes did with an answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalStatus {
    /// This answer resolved the Approval.
    Resolved,
    /// The Approval was already resolved, by another answer: nothing changed.
    AlreadyResolved,
}

/// Answer of `POST /sessions/{id}/approval`.
#[derive(Debug, Serialize, ToSchema)]
pub struct ApprovalAnswered {
    /// The Approval that was answered.
    #[schema(example = "7f3c2a9e1b4d")]
    pub request_id: String,
    pub status: ApprovalStatus,
}

/// Answers the Approval a turn of this conversation waits for.
///
/// The sidecar finds the run of the active turn and reads the generation of the Approval from
/// Hermes (`GET /v1/runs/{run_id}`), then sends `{request_id, execution_generation, choice}` to
/// Hermes `POST /v1/runs/{run_id}/approval`. The choice is not checked here. Answers to one turn
/// are made one at a time, so two answers at once never call Hermes twice for the same Approval:
/// the second one is `409 approval_not_pending`, or `already_resolved` when Hermes says so.
/// `always` is saved by Hermes in its command allowlist and cannot be undone through the API.
#[utoipa::path(
    post,
    path = "/sessions/{id}/approval",
    tag = TAG,
    security(("bearer" = [])),
    params(
        ("id" = String, Path, description = "Hermes session id", example = "20260412_101500_ab12cd"),
    ),
    request_body = ApprovalAnswer,
    responses(
        (status = OK, description = "Hermes resolved the Approval, or it already was (`already_resolved`)", body = ApprovalAnswered),
        (status = BAD_REQUEST, description = "The body is not a JSON object with `request_id` and `choice` (`invalid_body`)", body = ErrorBody),
        (status = UNAUTHORIZED, description = "Missing or invalid API key", body = ErrorBody),
        (status = NOT_FOUND, description = "No turn is running in this conversation (`stream_not_active`), or Hermes has no such run (`run_not_found`)", body = ErrorBody),
        (status = CONFLICT, description = "The Approval is not pending any more (`approval_not_pending`), or belongs to an earlier execution (`stale_generation`)", body = ErrorBody),
        (status = UNPROCESSABLE_ENTITY, description = "Invalid session id (`invalid_conversation_id`), or Hermes refused the answer, for instance a choice the Approval does not offer (`approval_rejected`)", body = ErrorBody),
        (status = BAD_GATEWAY, description = "Hermes is unreachable or failed (`hermes_unavailable`)", body = ErrorBody),
    )
)]
async fn answer_approval(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    JsonBody(answer): JsonBody<ApprovalAnswer>,
) -> Result<Json<ApprovalAnswered>, AppError> {
    validate_session_id(&session_id)?;
    let turn = state
        .streams
        .get_turn(&session_id)
        .ok_or(AppError::StreamNotActive)?;
    // A turn that Hermes has not named a run for yet cannot wait for anything.
    let run_id = turn.run_id().ok_or(AppError::ApprovalNotPending)?;
    // One answer at a time: the next one finds the Approval gone and is refused here, instead
    // of reaching Hermes a second time.
    let _one_at_a_time = turn.answer_lock().lock().await;
    let pending = pending_approvals(&state.hermes, &run_id)
        .await
        .map_err(run_error)?;
    let control = pending
        .into_iter()
        .find(|control| control.approval.request_id == answer.request_id)
        .ok_or(AppError::ApprovalNotPending)?;
    let body = json!({
        "request_id": answer.request_id,
        "execution_generation": control.execution_generation,
        "choice": answer.choice,
    });
    let path = format!("/v1/runs/{}/approval", encode_path_segment(&run_id));
    let reply = state
        .hermes
        .request_any(Method::POST, &path, Some(&body))
        .await?;
    let status = approval_status(reply.status, reply.body.as_ref())?;
    if status == ApprovalStatus::Resolved {
        // Recorded before the lock is released, so that the watcher reads the Approval as
        // allowed or denied, not as answered elsewhere.
        turn.approvals()
            .answered(&answer.request_id, &answer.choice);
    }
    Ok(Json(ApprovalAnswered {
        request_id: answer.request_id,
        status,
    }))
}

/// Answer of `POST /sessions/{id}/stop`.
#[derive(Debug, Serialize, ToSchema)]
pub struct StopAccepted {
    /// Always `stopping`: Hermes interrupts the turn, which then ends on its own stream.
    #[schema(example = "stopping")]
    pub status: &'static str,
}

/// Interrupts the active turn of this conversation.
///
/// The sidecar finds the run of the turn and calls Hermes `POST /v1/runs/{run_id}/stop`. The turn
/// ends on its own stream, as when it finishes. Each Approval the turn still waits for gets an
/// `approval.resolved` event with the resolution `interrupted` (not `expired` or `elsewhere`)
/// before the route answers. A turn that Hermes has not named a run for yet cannot be stopped:
/// `404 run_not_found`.
#[utoipa::path(
    post,
    path = "/sessions/{id}/stop",
    tag = TAG,
    security(("bearer" = [])),
    params(
        ("id" = String, Path, description = "Hermes session id", example = "20260412_101500_ab12cd"),
    ),
    responses(
        (status = OK, description = "Hermes is stopping the turn", body = StopAccepted),
        (status = UNAUTHORIZED, description = "Missing or invalid API key", body = ErrorBody),
        (status = NOT_FOUND, description = "No turn is running in this conversation, or Hermes says its run is not active (`stream_not_active`), or Hermes has no such run (`run_not_found`)", body = ErrorBody),
        (status = UNPROCESSABLE_ENTITY, description = "Invalid session id (`invalid_conversation_id`)", body = ErrorBody),
        (status = BAD_GATEWAY, description = "Hermes is unreachable or failed (`hermes_unavailable`)", body = ErrorBody),
    )
)]
async fn stop_turn(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
) -> Result<Json<StopAccepted>, AppError> {
    validate_session_id(&session_id)?;
    let turn = state
        .streams
        .get_turn(&session_id)
        .ok_or(AppError::StreamNotActive)?;
    let run_id = turn.run_id().ok_or(AppError::RunNotFound)?;
    // Not while an answer is being sent: it is recorded first, then the rest is interrupted.
    let _answers_settled = turn.answer_lock().lock().await;
    let path = format!("/v1/runs/{}/stop", encode_path_segment(&run_id));
    // Set before the call: Hermes ends the turn as it stops, so `done` can reach the relay
    // before this call returns, and the relay then announces the interruption itself.
    turn.approvals().begin_stop();
    let reply = state.hermes.request_any(Method::POST, &path, None).await;
    if let Err(error) = reply
        .map_err(AppError::from)
        .and_then(|r| stop_outcome(r.status))
    {
        turn.approvals().cancel_stop();
        return Err(error);
    }
    // The watcher cannot do it: it waits for the lock above, and the turn may end before it
    // reads again. Taking the open Approvals out also keeps it from reporting them as expired
    // or elsewhere.
    turn.announce_interrupted();
    Ok(Json(StopAccepted { status: "stopping" }))
}

/// What the answer of Hermes to `POST /v1/runs/{run_id}/stop` means. Hermes answers 200 with
/// `{run_id, status: "stopping"}`, or with the final status of a run that already ended.
fn stop_outcome(status: u16) -> Result<(), AppError> {
    match status {
        200..300 => Ok(()),
        404 => Err(AppError::RunNotFound),
        // The run is not live in the gateway process any more: its turn is over.
        409 => Err(AppError::StreamNotActive),
        status => Err(HermesError::Status(status).into()),
    }
}

/// A failed read of the run: Hermes says it has no such run, or it failed.
fn run_error(error: HermesError) -> AppError {
    match error {
        HermesError::Status(404) => AppError::RunNotFound,
        error => AppError::Hermes(error),
    }
}

/// What the answer of Hermes to `POST /v1/runs/{run_id}/approval` means. Success is `resolved`
/// or `already_resolved`; the refusals carry a reason code in `error.code`.
fn approval_status(status: u16, body: Option<&Value>) -> Result<ApprovalStatus, AppError> {
    let code = body
        .and_then(|body| body.pointer("/error/code"))
        .and_then(Value::as_str);
    match (status, code) {
        (200..300, _) => {
            let already = body
                .and_then(|body| body.get("status"))
                .and_then(Value::as_str)
                == Some("already_resolved");
            Ok(if already {
                ApprovalStatus::AlreadyResolved
            } else {
                ApprovalStatus::Resolved
            })
        }
        (404, _) | (409, Some("not_found")) => Err(AppError::RunNotFound),
        (409, Some("stale_generation")) => Err(AppError::StaleGeneration),
        (409, Some("approval_not_pending")) => Err(AppError::ApprovalNotPending),
        // Hermes's own reason, for a refusal it makes (`invalid_params`, an unknown 409).
        (400 | 409 | 422, code) => Err(AppError::ApprovalRejected(
            code.unwrap_or("unspecified").to_owned(),
        )),
        (status, _) => Err(HermesError::Status(status).into()),
    }
}

/// An Approval waiting for the user's answer, as `GET /sessions/{id}/stream/status` shows it.
#[derive(Clone, Debug, PartialEq, Serialize, ToSchema)]
pub struct PendingApproval {
    /// Identifies the Approval in the answer (`request_id` of `POST /sessions/{id}/approval`).
    #[schema(example = "7f3c2a9e1b4d")]
    pub request_id: String,
    /// What the agent wants to do, redacted by Hermes. Free text: it can be a shell command, a
    /// file path, or the description of a consent prompt.
    pub command: String,
    /// Why the command needs an Approval, redacted by Hermes.
    pub description: String,
    /// The answers Hermes accepts: `once` and `deny`, plus `session` and `always` unless the
    /// prompt is one-shot. Show exactly these.
    #[schema(example = json!(["once", "session", "always", "deny"]))]
    pub choices: Vec<String>,
    /// Seconds Hermes waits for an answer before it refuses the command, when it says so.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_s: Option<f64>,
    /// The proposed edit, when the Approval is about a change to a file. Passed on as Hermes
    /// sends it.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub edit: Option<Value>,
}

/// An approval prompt of a run, with what the answer to Hermes needs.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct PendingControl {
    /// The generation of the execution the prompt belongs to, sent back with the answer.
    pub execution_generation: Value,
    pub approval: PendingApproval,
}

/// The approvals a run waits for: `GET /v1/runs/{run_id}`, `pending_controls` of kind `approval`
/// (a `clarify` prompt is answered elsewhere). Empty when the run waits for nothing.
pub(crate) async fn pending_approvals(
    hermes: &HermesClient,
    run_id: &str,
) -> Result<Vec<PendingControl>, HermesError> {
    let path = format!("/v1/runs/{}", encode_path_segment(run_id));
    let answer = hermes.get(&path).await?;
    Ok(answer.body.as_ref().map(parse_pending).unwrap_or_default())
}

/// The approval prompts in the body of `GET /v1/runs/{run_id}`. A prompt without an id is left
/// out: it cannot be answered.
fn parse_pending(run: &Value) -> Vec<PendingControl> {
    let Some(controls) = run.get("pending_controls").and_then(Value::as_array) else {
        return Vec::new();
    };
    controls
        .iter()
        .filter(|control| control.get("kind").and_then(Value::as_str) == Some("approval"))
        .filter_map(|control| {
            let text = |name: &str| {
                control
                    .get(name)
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned()
            };
            Some(PendingControl {
                execution_generation: control.get("execution_generation")?.clone(),
                approval: PendingApproval {
                    request_id: control.get("prompt_id")?.as_str()?.to_owned(),
                    command: text("command"),
                    description: text("description"),
                    choices: control
                        .get("choices")
                        .and_then(Value::as_array)
                        .map(|choices| {
                            choices
                                .iter()
                                .filter_map(|choice| choice.as_str().map(str::to_owned))
                                .collect()
                        })
                        .unwrap_or_default(),
                    timeout_s: control.get("timeout_s").and_then(Value::as_f64),
                    edit: control.get("edit").cloned(),
                },
            })
        })
        .collect()
}

/// Whether the instance runs the canonical approval mode, as read from `GET /v1/capabilities`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApprovalSupport {
    /// `features.run_unknown_resolution` is true.
    Canonical,
    /// The feature flag is false or missing: answers to approvals may not work.
    NotCanonical,
}

/// Reads the capabilities of Hermes and warns when it does not run the canonical approval mode,
/// which `POST /v1/runs/{id}/approval` as the sidecar sends it needs. Nothing is blocked: an
/// instance whose turns never wait for an approval is not affected. A Hermes that cannot be read
/// now (it may start after the sidecar) is only logged.
pub async fn check_capabilities(hermes: &HermesClient) -> Option<ApprovalSupport> {
    let capabilities = match hermes.get("/v1/capabilities").await {
        Ok(answer) => answer.body.unwrap_or(Value::Null),
        Err(error) => {
            tracing::warn!(%error, "cannot read the Hermes capabilities, so approval support is unchecked");
            return None;
        }
    };
    let canonical = capabilities
        .pointer("/features/run_unknown_resolution")
        .and_then(Value::as_bool)
        == Some(true);
    if canonical {
        Some(ApprovalSupport::Canonical)
    } else {
        tracing::warn!(
            "Hermes does not report features.run_unknown_resolution: it does not run the \
             canonical approval mode, so answering an approval from the app may fail"
        );
        Some(ApprovalSupport::NotCanonical)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn reads_the_approvals_of_a_run() {
        let run = json!({
            "status": "waiting_for_approval",
            "pending_controls": [
                {"kind": "clarify", "prompt_id": "c1", "execution_generation": 3},
                {
                    "kind": "approval", "prompt_id": "a1", "execution_generation": 3,
                    "command": "rm -rf build", "description": "delete files",
                    "choices": ["once", "deny"], "timeout_s": 300,
                    "edit": {"path": "x"}
                },
                {"kind": "approval", "execution_generation": 3},
            ],
        });
        let pending = parse_pending(&run);
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].execution_generation, json!(3));
        assert_eq!(pending[0].approval.request_id, "a1");
        assert_eq!(pending[0].approval.choices, ["once", "deny"]);
        assert_eq!(pending[0].approval.timeout_s, Some(300.0));
        assert_eq!(pending[0].approval.edit, Some(json!({"path": "x"})));
    }

    #[test]
    fn a_run_without_controls_waits_for_nothing() {
        assert!(parse_pending(&json!({"status": "running"})).is_empty());
        assert!(parse_pending(&json!({"pending_controls": []})).is_empty());
        assert!(parse_pending(&json!({"pending_controls": "x"})).is_empty());
    }

    #[test]
    fn optional_fields_are_left_out_of_the_json() {
        let approval = PendingApproval {
            request_id: "a1".to_owned(),
            command: String::new(),
            description: String::new(),
            choices: vec![],
            timeout_s: None,
            edit: None,
        };
        let json = serde_json::to_value(approval).unwrap();
        assert!(json.get("timeout_s").is_none());
        assert!(json.get("edit").is_none());
    }
}
