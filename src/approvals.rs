//! Approvals: when Hermes parks a relayed turn on a command that needs the user's consent, the
//! sidecar reads the pending Approval from the run (`GET /v1/runs/{run_id}`), so that a reopened
//! Conversation or a second Device can show it. See the "Approvals" section of `README.md`.

use serde::Serialize;
use serde_json::Value;
use utoipa::ToSchema;

use crate::hermes::{HermesClient, HermesError, encode_path_segment};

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
