//! Tells the clients when an Approval is resolved.
//!
//! Hermes writes no event on the session stream when an Approval is resolved, whether it was
//! answered through the sidecar, on another Device or on the dashboard, or timed out. The only
//! place to read it is the run (`GET /v1/runs/{run_id}`). While a relayed turn waits for an
//! Approval, a watcher reads the run and adds the sidecar's own `approval.resolved` event to the
//! log of the turn, so that every client gets it live and an attach replays it after its
//! `approval.request`. See `docs/adr/0006-approvals-resolved-by-the-sidecar.md`.

use std::{
    collections::{HashMap, HashSet},
    sync::{
        Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use axum::body::Bytes;
use serde_json::{Value, json};
use tokio::sync::Notify;

use crate::{approvals::pending_approvals, hermes::HermesClient, stream::Turn};

/// How often a turn that waits for an Approval has its run read. A constant, not a setting: a
/// resolved card should update within a couple of seconds, and the call is a cheap local read.
pub const POLL_INTERVAL: Duration = Duration::from_secs(2);

/// How an Approval ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Resolution {
    /// Answered through the sidecar with this choice (`once`, `session`, `always`).
    Allowed(String),
    /// Answered through the sidecar with `deny`.
    Denied,
    /// Nobody answered in time: Hermes refused the command when its wait ran out.
    Expired,
    /// No answer went through this sidecar: another Device or the dashboard answered it.
    Elsewhere,
    /// The turn was stopped through `POST /sessions/{id}/stop`.
    Interrupted,
}

impl Resolution {
    fn name(&self) -> &'static str {
        match self {
            Self::Allowed(_) => "allowed",
            Self::Denied => "denied",
            Self::Expired => "expired",
            Self::Elsewhere => "elsewhere",
            Self::Interrupted => "interrupted",
        }
    }
}

/// An Approval the turn waits for.
struct Open {
    since: Instant,
    /// How long Hermes waits for an answer, when its request said so.
    timeout: Option<Duration>,
}

#[derive(Default)]
struct Inner {
    open: HashMap<String, Open>,
    /// Every request id seen in this turn: a repeated `approval.request` is not a new Approval.
    seen: HashSet<String>,
    /// The choices of the answers that went through the sidecar.
    answers: HashMap<String, String>,
}

/// The Approvals of one turn, from the `approval.request` Hermes relayed to their resolution.
#[derive(Default)]
pub(crate) struct Approvals {
    inner: Mutex<Inner>,
    /// Wakes the watcher when an Approval opens.
    opened: Notify,
    /// A stop was sent to Hermes through the sidecar and is not known to have failed.
    stopping: AtomicBool,
}

impl Approvals {
    fn inner(&self) -> std::sync::MutexGuard<'_, Inner> {
        // Every change is a single call, so the data stays consistent if a holder panicked.
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Hermes asked for the Approval `request_id`, which it gives `timeout_s` seconds.
    pub(crate) fn opened(&self, request_id: String, timeout_s: Option<f64>) {
        let mut inner = self.inner();
        if !inner.seen.insert(request_id.clone()) {
            return;
        }
        let timeout = timeout_s
            .filter(|seconds| seconds.is_finite() && *seconds >= 0.0)
            .map(Duration::from_secs_f64);
        inner.open.insert(
            request_id,
            Open {
                since: Instant::now(),
                timeout,
            },
        );
        drop(inner);
        self.opened.notify_one();
    }

    /// An answer sent through the sidecar was accepted by Hermes with this choice.
    pub(crate) fn answered(&self, request_id: &str, choice: &str) {
        self.inner()
            .answers
            .insert(request_id.to_owned(), choice.to_owned());
    }

    /// Resolves once an Approval is open.
    async fn wait_for_open(&self) {
        loop {
            // Registered before the check, so that an Approval opened in between is not missed.
            let notified = self.opened.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !self.inner().open.is_empty() {
                return;
            }
            notified.await;
        }
    }

    /// The open Approvals that have been waiting for at least `min_age`. A request is seen as
    /// resolved only when a read of the run, made after Hermes had time to register it, no longer
    /// shows it.
    fn open_for(&self, min_age: Duration) -> Vec<String> {
        self.inner()
            .open
            .iter()
            .filter(|(_, open)| open.since.elapsed() >= min_age)
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// A stop is about to be sent to Hermes: if the turn ends before it is answered, its open
    /// Approvals are still interrupted (see `Turn::announce_interrupted`).
    pub(crate) fn begin_stop(&self) {
        self.stopping.store(true, Ordering::SeqCst);
    }

    /// Hermes refused or did not get the stop: the turn goes on.
    pub(crate) fn cancel_stop(&self) {
        self.stopping.store(false, Ordering::SeqCst);
    }

    pub(crate) fn is_stopping(&self) -> bool {
        self.stopping.load(Ordering::SeqCst)
    }

    /// The turn was stopped: closes every open Approval, so that the watcher never reports them
    /// as `expired` or `elsewhere`. Returns their request ids.
    pub(crate) fn interrupted(&self) -> Vec<String> {
        self.inner().open.drain().map(|(id, _)| id).collect()
    }

    /// Closes the Approval `request_id`, which the run no longer shows, and says how it ended.
    fn resolve(&self, request_id: &str, margin: Duration) -> Option<Resolution> {
        let mut inner = self.inner();
        let open = inner.open.remove(request_id)?;
        Some(match inner.answers.get(request_id) {
            Some(choice) if choice == "deny" => Resolution::Denied,
            Some(choice) => Resolution::Allowed(choice.clone()),
            // Hermes refuses a command nobody answered when the wait runs out; the margin is the
            // time it can take the sidecar to notice.
            None if open
                .timeout
                .is_some_and(|t| open.since.elapsed() + margin >= t) =>
            {
                Resolution::Expired
            }
            None => Resolution::Elsewhere,
        })
    }
}

/// The `approval.resolved` event, framed as the Hermes events are. `choice` is there when it is
/// known, that is for an answer that went through the sidecar.
pub(crate) fn resolved_event(
    request_id: &str,
    resolution: &Resolution,
    run_id: &str,
    message_id: Option<&str>,
) -> Bytes {
    let mut data = json!({
        "event": "approval.resolved",
        "run_id": run_id,
        "request_id": request_id,
        "resolution": resolution.name(),
        "message_id": message_id,
    });
    match resolution {
        Resolution::Allowed(choice) => data["choice"] = Value::from(choice.as_str()),
        Resolution::Denied => data["choice"] = Value::from("deny"),
        Resolution::Expired | Resolution::Elsewhere | Resolution::Interrupted => {}
    }
    Bytes::from(format!("event: approval.resolved\ndata: {data}\n\n"))
}

/// Watches the Approvals of `turn` until the task is aborted, which `run_turn` does when the turn
/// ends. Idle (no read at all) while the turn waits for nothing. A failed read is retried at the
/// next tick and never touches the turn.
pub(crate) async fn watch(hermes: HermesClient, turn: std::sync::Arc<Turn>, interval: Duration) {
    loop {
        turn.approvals().wait_for_open().await;
        tokio::time::sleep(interval).await;
        let Some(run_id) = turn.run_id() else {
            continue;
        };
        let due = turn.approvals().open_for(interval);
        if due.is_empty() {
            continue;
        }
        // An answer through the sidecar holds this lock until Hermes has taken it and it is
        // recorded: the poll must not see the Approval gone before the choice is known.
        let _answers_settled = turn.answer_lock().lock().await;
        let pending = match pending_approvals(&hermes, &run_id).await {
            Ok(pending) => pending,
            Err(error) => {
                tracing::warn!(%error, "cannot read the run to watch its approvals, retrying");
                continue;
            }
        };
        for request_id in due {
            if pending
                .iter()
                .any(|control| control.approval.request_id == request_id)
            {
                continue;
            }
            if let Some(resolution) = turn.approvals().resolve(&request_id, interval) {
                tracing::debug!(resolution = resolution.name(), "approval resolved");
                turn.push(resolved_event(
                    &request_id,
                    &resolution,
                    &run_id,
                    turn.message_id().as_deref(),
                ));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MARGIN: Duration = Duration::from_millis(10);

    #[test]
    fn an_answer_through_the_sidecar_decides_the_resolution() {
        let approvals = Approvals::default();
        for id in ["a", "b", "c"] {
            approvals.opened(id.to_owned(), Some(300.0));
        }
        approvals.answered("a", "once");
        approvals.answered("b", "deny");
        assert_eq!(
            approvals.resolve("a", MARGIN),
            Some(Resolution::Allowed("once".to_owned()))
        );
        assert_eq!(approvals.resolve("b", MARGIN), Some(Resolution::Denied));
        // No answer through the sidecar and no timeout reached: someone else answered.
        assert_eq!(approvals.resolve("c", MARGIN), Some(Resolution::Elsewhere));
        // An Approval is resolved once.
        assert_eq!(approvals.resolve("a", MARGIN), None);
    }

    #[test]
    fn an_unanswered_approval_expires_when_its_wait_is_over() {
        let approvals = Approvals::default();
        approvals.opened("a".to_owned(), Some(0.0));
        approvals.opened("b".to_owned(), None);
        assert_eq!(approvals.resolve("a", MARGIN), Some(Resolution::Expired));
        assert_eq!(approvals.resolve("b", MARGIN), Some(Resolution::Elsewhere));
    }

    #[test]
    fn a_stop_interrupts_every_open_approval() {
        let approvals = Approvals::default();
        approvals.opened("a".to_owned(), Some(0.0));
        approvals.opened("b".to_owned(), None);
        let mut ids = approvals.interrupted();
        ids.sort();
        assert_eq!(ids, ["a", "b"]);
        // Nothing is left for the watcher to report as expired or elsewhere.
        assert_eq!(approvals.resolve("a", MARGIN), None);
        assert!(approvals.interrupted().is_empty());
        let event = resolved_event("a", &Resolution::Interrupted, "run_1", None);
        let text = std::str::from_utf8(&event).unwrap();
        assert!(text.contains("\"resolution\":\"interrupted\""));
        assert!(!text.contains("choice"));
    }

    #[test]
    fn a_request_repeated_after_its_resolution_is_not_a_new_approval() {
        let approvals = Approvals::default();
        approvals.opened("a".to_owned(), None);
        approvals.resolve("a", MARGIN);
        approvals.opened("a".to_owned(), None);
        assert!(approvals.open_for(Duration::ZERO).is_empty());
    }

    #[test]
    fn a_fresh_request_is_not_read_as_resolved_yet() {
        let approvals = Approvals::default();
        approvals.opened("a".to_owned(), None);
        assert!(approvals.open_for(Duration::from_secs(60)).is_empty());
        assert_eq!(approvals.open_for(Duration::ZERO), ["a"]);
    }

    #[test]
    fn an_invalid_timeout_is_ignored() {
        let approvals = Approvals::default();
        approvals.opened("a".to_owned(), Some(f64::NAN));
        approvals.opened("b".to_owned(), Some(-1.0));
        assert_eq!(approvals.resolve("a", MARGIN), Some(Resolution::Elsewhere));
        assert_eq!(approvals.resolve("b", MARGIN), Some(Resolution::Elsewhere));
    }

    #[test]
    fn frames_the_resolved_event() {
        let event = resolved_event(
            "req_1",
            &Resolution::Allowed("session".to_owned()),
            "run_1",
            Some("msg_1"),
        );
        let text = std::str::from_utf8(&event).unwrap();
        let data = text
            .strip_prefix("event: approval.resolved\ndata: ")
            .and_then(|rest| rest.strip_suffix("\n\n"))
            .unwrap();
        let data: Value = serde_json::from_str(data).unwrap();
        assert_eq!(data["event"], "approval.resolved");
        assert_eq!(data["request_id"], "req_1");
        assert_eq!(data["resolution"], "allowed");
        assert_eq!(data["choice"], "session");
        assert_eq!(data["run_id"], "run_1");
        assert_eq!(data["message_id"], "msg_1");

        let event = resolved_event("req_1", &Resolution::Elsewhere, "run_1", None);
        let text = std::str::from_utf8(&event).unwrap();
        assert!(text.contains("\"resolution\":\"elsewhere\""));
        assert!(!text.contains("choice"));
        assert!(text.contains("\"message_id\":null"));

        let event = resolved_event("req_1", &Resolution::Denied, "run_1", None);
        assert!(
            std::str::from_utf8(&event)
                .unwrap()
                .contains("\"choice\":\"deny\"")
        );
    }
}
