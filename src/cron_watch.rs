//! Watches the scheduled (cron) runs of Hermes and notifies the Devices when one wrote a message.
//! It also records which recurring Scheduled Task each Run belongs to ([`crate::task_runs`]).
//!
//! Hermes cannot deliver a cron run to the app: the API is stateless, so `deliver: origin` and
//! `deliver: local` both keep the output in a new session with the source `cron`. The sidecar polls
//! those sessions and sends a push notification for each run that ended with a reply. See the
//! "Push notifications" section of `README.md`.

use std::{
    collections::HashSet,
    sync::atomic::{AtomicU32, Ordering},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use serde_json::{Value, json};
use sqlx::SqlitePool;

use crate::{
    hermes::{HermesClient, HermesError, encode_path_segment},
    push::{Notification, Push},
    scheduled_tasks::{self, Task},
    stream::{self, StreamRelay, iso8601_now, validate_session_id},
    task_runs,
};

/// How often Hermes is asked for its cron sessions.
pub const POLL_INTERVAL: Duration = Duration::from_secs(60);

/// How many of the most recently active cron sessions each request reads.
const PAGE_SIZE: u32 = 50;

/// How many pages a poll reads at most. It only goes past the first one while every page still
/// holds a run it had not seen, so a quiet poll is a single request.
const MAX_PAGES: u32 = 10;

/// How long a run stays in `seen_cron_sessions`. Far longer than [`MAX_AGE`]: a run that Hermes
/// lists again after its row was deleted is too old to notify, and is only recorded again.
const SEEN_RETENTION: Duration = Duration::from_secs(30 * 24 * 60 * 60);

/// The old rows of `seen_cron_sessions` are deleted once every this many polls (hourly at
/// [`POLL_INTERVAL`]), starting with the first one.
const PRUNE_EVERY: u32 = 60;

/// A run that ended longer ago than this (the sidecar was down) is not worth a notification.
const MAX_AGE: Duration = Duration::from_secs(60 * 60);

/// `end_reason` of a cron session whose last message is a reply of the agent.
const COMPLETE: &str = "cron_complete";

/// Key in `sidecar_state` set once the first poll has recorded the runs that already existed.
const BASELINE_KEY: &str = "cron_watch_baseline";

pub struct CronWatch {
    hermes: HermesClient,
    push: Push,
    db: SqlitePool,
    /// Where a Run is delivered as a turn in the Conversation its task belongs to.
    streams: StreamRelay,
    /// Polls that reached Hermes so far, to prune once in a while.
    polls: AtomicU32,
}

impl CronWatch {
    pub fn new(hermes: HermesClient, push: Push, db: SqlitePool, streams: StreamRelay) -> Self {
        Self {
            hermes,
            push,
            db,
            streams,
            polls: AtomicU32::new(0),
        }
    }

    /// Polls every `interval`, forever.
    pub async fn run(self, interval: Duration) {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            if let Err(error) = self.poll().await {
                tracing::warn!(%error, "cannot check the scheduled runs of Hermes");
            }
        }
    }

    /// Reads the recent cron sessions and notifies once for each run that ended with a reply.
    ///
    /// The very first poll only records the runs that already exist, so that turning the feature
    /// on does not send a notification for every old run.
    pub async fn poll(&self) -> Result<(), CronWatchError> {
        let baseline = !self.baseline_done().await?;
        // Listed once per poll, and only when a new Run needs them.
        let mut tasks: Option<Vec<Task>> = None;
        for page_index in 0..MAX_PAGES {
            let page = cron_sessions(&self.hermes, page_index * PAGE_SIZE).await?;
            // A run that still goes on is looked at again once it ends.
            let ended: Vec<(CronSession, f64)> = page
                .sessions
                .into_iter()
                .filter_map(|session| session.ended_at.map(|ended_at| (session, ended_at)))
                .collect();
            let seen = self.seen(&ended).await?;
            let mut new_runs = 0;
            for (session, ended_at) in ended {
                if seen.contains(&session.id) || !self.mark_seen(&session.id).await? {
                    continue;
                }
                new_runs += 1;
                // The Runs that existed before the watch started are not linked either: their
                // task may have changed since.
                if baseline {
                    continue;
                }
                self.link_to_task(&session, ended_at, &mut tasks).await;
                if session.end_reason.as_deref() != Some(COMPLETE) || is_old(ended_at) {
                    continue;
                }
                let reply = self.last_reply(&session.id).await;
                if reply.as_deref().is_some_and(is_silence) {
                    continue;
                }
                if let Some(reply) = &reply
                    && self.deliver_to_conversation(&session.id, reply).await
                {
                    continue;
                }
                // The title is `<task name> · <date>`, and the reply is the one already read.
                let notification = Notification::scheduled(&session.id)
                    .with_content(session.title.as_deref(), reply.as_deref());
                self.push.notify(&notification).await;
            }
            // Sessions come most recently active first: older pages only matter while this one
            // still brought new runs (many runs at once, or the first poll).
            if !page.has_more || new_runs == 0 {
                break;
            }
        }
        if baseline {
            self.set_baseline_done().await?;
        }
        if self
            .polls
            .fetch_add(1, Ordering::Relaxed)
            .is_multiple_of(PRUNE_EVERY)
            && let Err(error) = self.prune_seen().await
        {
            tracing::warn!(%error, "cannot delete the old scheduled runs already seen");
        }
        Ok(())
    }

    /// Records which recurring Scheduled Task the Run `session` belongs to, now that it just
    /// ended and its first message and title still match the task. A Run that matches no task,
    /// or a one-off task, is left alone. Problems are logged: the Run is still notified.
    async fn link_to_task(
        &self,
        session: &CronSession,
        ended_at: f64,
        tasks: &mut Option<Vec<Task>>,
    ) {
        if tasks.is_none() {
            match scheduled_tasks::tasks(&self.hermes).await {
                Ok(listed) => *tasks = Some(listed),
                Err(error) => {
                    tracing::warn!(%error, "cannot list the scheduled tasks to link a run");
                    // Not asked again for the other Runs of this poll.
                    *tasks = Some(Vec::new());
                }
            }
        }
        let tasks = tasks.as_deref().unwrap_or_default();
        if !tasks.iter().any(|task| !task.one_off) {
            return;
        }
        let Some(first) = self.first_user_message(&session.id).await else {
            return;
        };
        let Some(task) = scheduled_tasks::recognise(tasks, &first, session.title.as_deref()) else {
            return;
        };
        if task.one_off {
            return;
        }
        let linked = task_runs::link(
            &self.db,
            &session.id,
            &task.id,
            ended_at,
            session.end_reason.as_deref(),
        )
        .await;
        match linked {
            Ok(()) => tracing::info!(task_id = %task.id, "run linked to its scheduled task"),
            Err(error) => tracing::warn!(%error, "cannot link a run to its scheduled task"),
        }
    }

    /// Delivers the reply of run `run_id` into the conversation linked to its job, if any: starts a
    /// turn there (the agent gives its result; the end of that turn notifies the Devices), then deletes the
    /// run's session. False when the run has no linked conversation or the turn could not start:
    /// the run then stays and is notified as before.
    async fn deliver_to_conversation(&self, run_id: &str, reply: &str) -> bool {
        match scheduled_tasks::has_links(&self.db).await {
            Ok(true) => {}
            Ok(false) => return false,
            Err(error) => {
                tracing::warn!(%error, "cannot read the scheduled task links");
                return false;
            }
        }
        let Some(first) = self.first_user_message(run_id).await else {
            return false;
        };
        let target = match scheduled_tasks::target_of_run(&self.hermes, &self.db, &first).await {
            Ok(Some(target)) => target,
            Ok(None) => return false,
            Err(error) => {
                tracing::warn!(%error, "cannot find the conversation of a scheduled run");
                return false;
            }
        };
        let request =
            json!({ "message": scheduled_tasks::delivery_message(&target.task.name, reply) });
        let started = stream::start_turn(
            &self.hermes,
            Some(self.push.clone()),
            &self.streams,
            &target.session_id,
            request,
        )
        .await;
        if let Err(error) = started {
            tracing::warn!(%error, task_id = %target.task.id, "cannot deliver a run to its conversation");
            return false;
        }
        tracing::info!(task_id = %target.task.id, session_id = %target.session_id, "run delivered to its conversation");
        // The Run now lives in the Conversation: its own session would show it twice.
        if let Err(error) = scheduled_tasks::delete_session(&self.hermes, run_id).await {
            tracing::warn!(%error, "cannot delete the session of a delivered scheduled run");
        }
        true
    }

    /// The text of the run's first user message: Hermes's cron instructions, then the job's prompt.
    async fn first_user_message(&self, session_id: &str) -> Option<String> {
        let path = format!(
            "/api/sessions/{}/messages?order=oldest&limit=5",
            encode_path_segment(session_id)
        );
        let answer = match self.hermes.get(&path).await {
            Ok(answer) => answer,
            Err(error) => {
                tracing::warn!(%error, "cannot read the first message of a scheduled run");
                return None;
            }
        };
        answer
            .body
            .as_ref()
            .and_then(|body| body.get("data"))
            .and_then(Value::as_array)?
            .iter()
            .filter(|m| m.get("role").and_then(Value::as_str) == Some("user"))
            .find_map(message_text)
    }

    /// The run's last reply, or `None` when it cannot be read. A `None` is not silence: an extra
    /// notification beats a missing one.
    async fn last_reply(&self, session_id: &str) -> Option<String> {
        // A valid id may still hold `?`, `#` or `%`: encoded, it cannot change the route or query.
        let path = format!(
            "/api/sessions/{}/messages?order=latest&limit=10",
            encode_path_segment(session_id)
        );
        match self.hermes.get(&path).await {
            Ok(answer) => answer.body.as_ref().and_then(last_assistant_text),
            Err(error) => {
                tracing::warn!(%error, "cannot read the last message of a scheduled run");
                None
            }
        }
    }

    /// Which of these runs are already recorded, in one read: a quiet poll writes nothing.
    async fn seen(&self, runs: &[(CronSession, f64)]) -> Result<HashSet<String>, sqlx::Error> {
        if runs.is_empty() {
            return Ok(HashSet::new());
        }
        let ids: Vec<&str> = runs.iter().map(|(run, _)| run.id.as_str()).collect();
        let seen: Vec<String> = sqlx::query_scalar(
            "SELECT session_id FROM seen_cron_sessions \
             WHERE session_id IN (SELECT value FROM json_each(?))",
        )
        .bind(Value::from(ids).to_string())
        .fetch_all(&self.db)
        .await?;
        Ok(seen.into_iter().collect())
    }

    /// Forgets the runs recorded more than [`SEEN_RETENTION`] ago.
    async fn prune_seen(&self) -> Result<(), sqlx::Error> {
        // Same format as `iso8601_now`, so the text comparison is a time comparison.
        sqlx::query(
            "DELETE FROM seen_cron_sessions \
             WHERE seen_at < strftime('%Y-%m-%dT%H:%M:%SZ', 'now', ?)",
        )
        .bind(format!("-{} seconds", SEEN_RETENTION.as_secs()))
        .execute(&self.db)
        .await?;
        Ok(())
    }

    /// Records the run as seen. False if it already was.
    async fn mark_seen(&self, session_id: &str) -> Result<bool, sqlx::Error> {
        let inserted = sqlx::query(
            "INSERT INTO seen_cron_sessions (session_id, seen_at) VALUES (?, ?) \
             ON CONFLICT (session_id) DO NOTHING",
        )
        .bind(session_id)
        .bind(iso8601_now())
        .execute(&self.db)
        .await?;
        Ok(inserted.rows_affected() == 1)
    }

    async fn baseline_done(&self) -> Result<bool, sqlx::Error> {
        let row: Option<String> =
            sqlx::query_scalar("SELECT value FROM sidecar_state WHERE key = ?")
                .bind(BASELINE_KEY)
                .fetch_optional(&self.db)
                .await?;
        Ok(row.is_some())
    }

    async fn set_baseline_done(&self) -> Result<(), sqlx::Error> {
        sqlx::query(
            "INSERT INTO sidecar_state (key, value) VALUES (?, ?) ON CONFLICT (key) DO NOTHING",
        )
        .bind(BASELINE_KEY)
        .bind(iso8601_now())
        .execute(&self.db)
        .await?;
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
pub enum CronWatchError {
    #[error(transparent)]
    Hermes(#[from] HermesError),
    #[error("Hermes listed its sessions without a `data` array")]
    UnexpectedBody,
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
}

/// One page of the cron sessions of Hermes, most recently active first.
async fn cron_sessions(hermes: &HermesClient, offset: u32) -> Result<Page, CronWatchError> {
    let answer = hermes
        .get(&format!(
            "/api/sessions?source=cron&limit={PAGE_SIZE}&offset={offset}"
        ))
        .await?;
    let body = answer.body.as_ref();
    let data = body
        .and_then(|body| body.get("data"))
        .and_then(Value::as_array)
        .ok_or(CronWatchError::UnexpectedBody)?;
    Ok(Page {
        sessions: data.iter().filter_map(CronSession::parse).collect(),
        has_more: body
            .and_then(|body| body.get("has_more"))
            .and_then(Value::as_bool)
            .unwrap_or(false),
    })
}

/// The ids of the cron sessions Hermes has, and whether that is all of them: past
/// [`MAX_PAGES`] pages the list is cut, and a session missing from it may still exist.
pub(crate) async fn cron_session_ids(
    hermes: &HermesClient,
) -> Result<(HashSet<String>, bool), CronWatchError> {
    let mut ids = HashSet::new();
    for page_index in 0..MAX_PAGES {
        let page = cron_sessions(hermes, page_index * PAGE_SIZE).await?;
        ids.extend(page.sessions.into_iter().map(|session| session.id));
        if !page.has_more {
            return Ok((ids, true));
        }
    }
    Ok((ids, false))
}

/// A page of `GET /api/sessions`.
struct Page {
    sessions: Vec<CronSession>,
    /// Whether Hermes has older sessions after this page.
    has_more: bool,
}

/// The fields of a Hermes session that the watch reads.
struct CronSession {
    id: String,
    /// `<task name> · <date>`, set by Hermes when the run ends.
    title: Option<String>,
    /// Unix time in seconds, `None` while the run goes on.
    ended_at: Option<f64>,
    end_reason: Option<String>,
}

impl CronSession {
    /// A cron session from a row of `GET /api/sessions`. Other sources and ids that are not safe
    /// in a path are left out.
    fn parse(row: &Value) -> Option<Self> {
        if row.get("source").and_then(Value::as_str) != Some("cron") {
            return None;
        }
        let id = row.get("id")?.as_str()?;
        validate_session_id(id).ok()?;
        Some(Self {
            id: id.to_owned(),
            title: row.get("title").and_then(Value::as_str).map(str::to_owned),
            ended_at: row.get("ended_at").and_then(Value::as_f64),
            end_reason: row
                .get("end_reason")
                .and_then(Value::as_str)
                .map(str::to_owned),
        })
    }
}

fn is_old(ended_at: f64) -> bool {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64();
    now - ended_at > MAX_AGE.as_secs_f64()
}

/// The text of the last reply of the agent in Hermes's answer to
/// `GET /api/sessions/{id}/messages?order=latest`, whose `data` lists the latest messages oldest
/// first.
pub(crate) fn last_assistant_text(messages: &Value) -> Option<String> {
    messages
        .get("data")
        .and_then(Value::as_array)?
        .iter()
        .rev()
        .filter(|m| m.get("role").and_then(Value::as_str) == Some("assistant"))
        .find_map(message_text)
}

/// The text of a message: `content` as a string, or its `text` parts joined by new lines.
fn message_text(message: &Value) -> Option<String> {
    match message.get("content")? {
        Value::String(text) => Some(text.clone()),
        Value::Array(parts) => {
            let texts: Vec<&str> = parts
                .iter()
                .filter_map(|part| part.get("text").and_then(Value::as_str))
                .collect();
            (!texts.is_empty()).then(|| texts.join("\n"))
        }
        _ => None,
    }
    .filter(|text| !text.trim().is_empty())
}

/// The replies that mean "nothing to deliver", upper case (`LIVE_GATEWAY_SILENT_MARKERS` in
/// Hermes's `gateway/response_filters.py`).
const SILENCE_MARKERS: [&str; 10] = [
    "[SILENT]", "SILENT", "NO_REPLY", "NO REPLY", "[静默]", "静默", "[沉默]", "沉默", "[审核]",
    "审核",
];

/// A longer text is never a marker on its own, in characters.
const MARKER_LENGTH_CAP: usize = 64;

/// Whether a reply is Hermes's "nothing to deliver", as its own matcher for cron runs decides
/// (`is_autonomous_silence_response` in `gateway/response_filters.py`): a marker as the whole
/// reply or as its first or last line, a bracketed marker opening the reply, or a whole reply
/// that is a damaged `[SILENT]` (`[SLENT]`, `[SILEN`). Case, code formatting, padding inside the
/// brackets, invisible characters and punctuation around the marker are ignored. A marker inside
/// a sentence is a real message.
///
/// Without Unicode tables, the invisible characters and the punctuation are the common ones
/// only, and full-width letters are not folded: such a variant notifies.
fn is_silence(text: &str) -> bool {
    let stripped = strip_invisible(text);
    let stripped = stripped.trim();
    let lines: Vec<&str> = stripped
        .lines()
        .filter(|line| !line.trim().is_empty())
        .collect();
    let (Some(first), Some(last)) = (lines.first(), lines.last()) else {
        return false;
    };
    let opening = canonical(leading_code_span(stripped));
    SILENCE_MARKERS
        .iter()
        .any(|marker| marker.starts_with('[') && opening.starts_with(marker))
        || is_damaged_marker(stripped)
        || [stripped, first, last]
            .into_iter()
            .any(|text| is_marker(text) || is_marker(strip_code_wrap(text)))
}

/// Whether `text` is exactly a marker, with or without punctuation around it.
fn is_marker(text: &str) -> bool {
    let text = text.trim();
    if text.is_empty() || text.chars().count() > MARKER_LENGTH_CAP {
        return false;
    }
    [text, strip_edge_punctuation(text)]
        .into_iter()
        .any(|form| SILENCE_MARKERS.contains(&canonical(form).as_str()))
}

/// Upper case, without invisible characters, runs of white space as one space, and no space
/// just inside square brackets (`[ silent ]` is `[SILENT]`).
fn canonical(text: &str) -> String {
    let upper = strip_invisible(text).to_uppercase();
    let spaced = upper.split_whitespace().collect::<Vec<_>>().join(" ");
    spaced.replace("[ ", "[").replace(" ]", "]")
}

/// Without the usual Unicode format characters: zero-width spaces and joiners, bidi marks, the
/// byte order mark, the soft hyphen.
fn strip_invisible(text: &str) -> String {
    text.chars()
        .filter(|c| {
            !matches!(c,
                '\u{ad}' | '\u{61c}' | '\u{180e}' | '\u{200b}'..='\u{200f}'
                | '\u{202a}'..='\u{202e}' | '\u{2060}'..='\u{2064}' | '\u{feff}')
        })
        .collect()
}

/// Punctuation that may surround a marker (`*NO_REPLY*`, `SILENT.`). Square brackets are part of
/// the marker, and the backtick is code formatting.
fn is_edge_punctuation(c: char) -> bool {
    match c {
        '[' | ']' | '$' | '+' | '<' | '=' | '>' | '^' | '`' | '|' | '~' => false,
        c if c.is_ascii_punctuation() => true,
        // General and CJK punctuation, and the full-width forms of the ASCII one.
        '¡'
        | '§'
        | '«'
        | '¶'
        | '·'
        | '»'
        | '¿'
        | '\u{2010}'..='\u{2027}'
        | '\u{2030}'..='\u{2043}'
        | '\u{3001}'..='\u{3003}'
        | '\u{3008}'..='\u{3011}'
        | '\u{3014}'..='\u{301f}'
        | '\u{ff01}'..='\u{ff03}'
        | '\u{ff05}'..='\u{ff0a}'
        | '\u{ff0c}'..='\u{ff0f}'
        | '：'
        | '；'
        | '？'
        | '＠'
        | '＿'
        | '｛'
        | '｝' => true,
        _ => false,
    }
}

fn strip_edge_punctuation(text: &str) -> &str {
    text.trim_matches(is_edge_punctuation).trim()
}

/// The inside of a code fence around the whole text, or of backticks around it.
fn strip_code_wrap(text: &str) -> &str {
    let mut text = text.trim();
    if text.len() >= 6 && text.starts_with("```") && text.ends_with("```") {
        let inner = &text[3..text.len() - 3];
        // The rest of the opening line is the language of the fence.
        text = inner
            .split_once('\n')
            .map_or(inner, |(_, body)| body)
            .trim();
    }
    while text.len() >= 2 && text.starts_with('`') && text.ends_with('`') {
        text = text.trim_matches('`').trim();
    }
    text
}

/// The inside of an inline code span that opens the text (the `[SILENT]` of "`[SILENT]` note"),
/// or the text itself when it has none.
fn leading_code_span(text: &str) -> &str {
    let rest = text.trim_start_matches('`');
    let run = &text[..text.len() - rest.len()];
    if run.is_empty() {
        return text;
    }
    match rest.find(run) {
        Some(close) if !rest[..close].contains('\n') => rest[..close].trim(),
        _ => text,
    }
}

/// Whether the whole reply is one bracketed word within one edit of `silent` (the closing bracket
/// may be missing), or `[SILENT]` cut short (`[`, `[SIL`).
fn is_damaged_marker(text: &str) -> bool {
    const SILENT: &str = "silent";
    let lower = strip_invisible(text).to_lowercase();
    let form = strip_edge_punctuation(strip_code_wrap(&lower));
    if form.chars().count() > MARKER_LENGTH_CAP {
        return false;
    }
    let Some(inside) = form.strip_prefix('[') else {
        return false;
    };
    let (inside, closed) = match inside.strip_suffix(']') {
        Some(inside) => (inside, true),
        None => (inside, false),
    };
    let letters = inside.trim();
    if letters.contains(|c: char| c.is_whitespace() || c == '[' || c == ']') {
        return false;
    }
    (!closed && SILENT.starts_with(letters)) || within_one_edit(letters, SILENT)
}

/// Whether `a` becomes `b` with at most one letter dropped, added, replaced or swapped with its
/// neighbour.
fn within_one_edit(a: &str, b: &str) -> bool {
    let (a, b): (Vec<char>, Vec<char>) = (a.chars().collect(), b.chars().collect());
    if a.len() == b.len() {
        let diffs: Vec<usize> = (0..a.len()).filter(|&i| a[i] != b[i]).collect();
        return match diffs[..] {
            [] | [_] => true,
            [i, j] => j == i + 1 && a[i] == b[j] && a[j] == b[i],
            _ => false,
        };
    }
    let (short, long) = if a.len() < b.len() { (a, b) } else { (b, a) };
    long.len() == short.len() + 1
        && (0..long.len()).any(|skip| {
            long.iter()
                .enumerate()
                .filter(|(i, _)| *i != skip)
                .map(|(_, c)| c)
                .eq(short.iter())
        })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// Replies with the verdict of Hermes's own `is_autonomous_silence_response`.
    #[test]
    fn agrees_with_the_silence_matcher_of_hermes() {
        for (text, silent) in [
            ("[SILENT]", true),
            ("  [silent]  ", true),
            ("`[SILENT]`", true),
            ("[SILENT] Nothing changed today.", true),
            ("Nothing new.\n\n[SILENT]", true),
            ("SILENT\nNo new issues.", true),
            ("NO_REPLY", true),
            ("No reply.", true),
            ("[NO_REPLY]", false),
            ("[ SILENT ]", true),
            ("[SILENT ]", true),
            ("**[SILENT]**", true),
            ("*NO_REPLY*", true),
            ("_SILENT_", true),
            (".NO_REPLY", true),
            ("```\n[SILENT]\n```", true),
            ("```text\n[SILENT]\n```", true),
            ("`[SILENT]` nothing new", true),
            ("``[SILENT]`` nothing", true),
            ("[\u{200b}SILENT]", true),
            ("\u{feff}[SILENT]", true),
            ("[SLENT]", true),
            ("[SLIENT]", true),
            ("[SILEN", true),
            ("[", true),
            ("[S", true),
            ("[SILENTT]", true),
            ("[SILENT", true),
            ("[URGENT]", false),
            ("[SILVER]", false),
            ("[SLENT] extra words", false),
            ("[]", false),
            ("[静默]", true),
            ("静默。", true),
            ("【静默】", true),
            ("[审核]", true),
            ("沉默", true),
            ("no   reply", true),
            ("NO-REPLY", false),
            ("no_reply!", true),
            ("Silent.", true),
            ("\"SILENT\"", true),
            ("(silent)", true),
            ("Report done.\nNO_REPLY", true),
            ("Report.\n`NO_REPLY`", true),
            ("[SILENT]\nbut here is a long report", true),
            ("[silent]: nothing", true),
            ("[SILENT]nothing", true),
            ("", false),
            ("   ", false),
            ("Pierre, it is time to book your appointment.", false),
            ("Silent retry succeeded", false),
            (
                "The job ran in silent mode [SILENT] as asked, here is the summary.",
                false,
            ),
            ("SILENT nothing new", false),
            ("NO_REPLY needed today", false),
            ("I stay silent", false),
            ("Line one\nSILENT\nLine three", false),
            ("```\n[SILENT]\n```\nmore", false),
            ("[SILENT].", true),
            ("[SILENT]!", true),
            ("> [SILENT]", false),
            ("- [SILENT]", true),
            ("[ silent ] note", true),
            ("[Silent]\r\n", true),
            ("SILENT\u{200b}", true),
            ("[S I L E N T]", false),
            ("[SILENT]]", true),
            ("[[SILENT]]", false),
            ("<SILENT>", false),
            ("~SILENT~", false),
            ("$SILENT$", false),
        ] {
            assert_eq!(is_silence(text), silent, "{text:?}");
        }
        let long = "x".repeat(100);
        assert!(is_silence(&format!("[SILENT] {long}")));
        assert!(is_silence(&format!("{long}\n[SILENT]")));
        assert!(!is_silence(&format!("{long} [SILENT]")));
    }

    #[test]
    fn reads_text_and_parts() {
        assert_eq!(
            message_text(&json!({ "content": "Hello" })).as_deref(),
            Some("Hello")
        );
        assert_eq!(
            message_text(&json!({ "content": [
                { "type": "text", "text": "Hello" },
                { "type": "image_url", "image_url": { "url": "x" } },
                { "type": "text", "text": "there" },
            ]}))
            .as_deref(),
            Some("Hello\nthere")
        );
        assert_eq!(message_text(&json!({ "content": "  " })), None);
        assert_eq!(message_text(&json!({ "content": null })), None);
    }

    #[test]
    fn reads_the_last_reply_of_the_agent() {
        let messages = json!({ "data": [
            { "role": "assistant", "content": "First." },
            { "role": "user", "content": "And?" },
            { "role": "assistant", "content": "Second." },
            { "role": "assistant", "content": null, "tool_calls": [] },
            { "role": "tool", "content": "{}" },
        ]});
        assert_eq!(last_assistant_text(&messages).as_deref(), Some("Second."));
        assert_eq!(last_assistant_text(&json!({ "data": [] })), None);
        assert_eq!(last_assistant_text(&json!({ "error": "x" })), None);
    }

    #[test]
    fn keeps_only_cron_sessions_with_a_safe_id() {
        let parsed = CronSession::parse(&json!({
            "id": "20261130_130000_ab12cd", "source": "cron",
            "ended_at": 1_796_029_200.5, "end_reason": "cron_complete",
        }))
        .unwrap();
        assert_eq!(parsed.id, "20261130_130000_ab12cd");
        assert_eq!(parsed.ended_at, Some(1_796_029_200.5));
        assert_eq!(parsed.end_reason.as_deref(), Some("cron_complete"));

        assert!(CronSession::parse(&json!({ "id": "a", "source": "api_server" })).is_none());
        assert!(CronSession::parse(&json!({ "id": "..", "source": "cron" })).is_none());
        assert!(CronSession::parse(&json!({ "id": "a/b", "source": "cron" })).is_none());
        let running = CronSession::parse(&json!({ "id": "a", "source": "cron", "ended_at": null }));
        assert_eq!(running.unwrap().ended_at, None);
    }
}
