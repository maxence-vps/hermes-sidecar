//! Push notifications: the registered Devices and what is sent to them when a turn finishes.
//!
//! The sidecar only knows Devices through [`PushSender`], so tests run without Apple; the real
//! sender is [`crate::apns::ApnsSender`]. See the "Push notifications" section of `README.md`.

use std::{fmt, future::Future, pin::Pin, sync::Arc, time::Duration};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::SqlitePool;
use utoipa::ToSchema;

use crate::hermes::{HermesClient, encode_path_segment};

/// Shortest and longest device token accepted, in hex characters. Apple's tokens are 64 today,
/// but Apple asks providers not to rely on a fixed length.
const TOKEN_LENGTH: std::ops::RangeInclusive<usize> = 16..=400;

/// The operating system of a Device.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum Platform {
    Ios,
    Macos,
}

impl Platform {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ios => "ios",
            Self::Macos => "macos",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value {
            "ios" => Some(Self::Ios),
            "macos" => Some(Self::Macos),
            _ => None,
        }
    }
}

/// The APNs environment a device token belongs to. A build run from Xcode gets `sandbox`
/// tokens, an ad hoc or App Store build `production` ones.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum Environment {
    Sandbox,
    Production,
}

impl Environment {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Sandbox => "sandbox",
            Self::Production => "production",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value {
            "sandbox" => Some(Self::Sandbox),
            "production" => Some(Self::Production),
            _ => None,
        }
    }
}

/// A device that receives notifications.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Device {
    /// APNs device token, lowercase hex.
    pub token: String,
    pub platform: Platform,
    pub environment: Environment,
}

/// The device token in its stored form (lowercase), or `None` if it is not 16 to 400 hex
/// characters.
pub fn parse_token(token: &str) -> Option<String> {
    let valid = TOKEN_LENGTH.contains(&token.len()) && token.bytes().all(|b| b.is_ascii_hexdigit());
    valid.then(|| token.to_ascii_lowercase())
}

/// The title of a notification whose Conversation has no title, or whose title cannot be read.
const DEFAULT_TITLE: &str = "Hermes";

/// Longest title shown, in characters.
const TITLE_LENGTH: usize = 100;

/// Longest preview of the message shown, in characters.
const PREVIEW_LENGTH: usize = 150;

/// APNs refuses a payload larger than this, in bytes.
const MAX_PAYLOAD_BYTES: usize = 4096;

/// How long each read of a notification's content from Hermes may take: a slow Hermes delays the
/// notification by that much at most, then it is sent with the generic text.
const CONTENT_TIMEOUT: Duration = Duration::from_secs(5);

/// A notification to show on a Device: the title of the Conversation and a preview of the
/// message that ended the Turn or the Run, or generic text when they are unknown.
///
/// `Debug` leaves the title and the preview out: they are the user's text (see `CLAUDE.md`).
#[derive(Clone, PartialEq, Eq)]
pub struct Notification {
    /// The conversation the notification opens.
    pub session_id: String,
    pub kind: NotificationKind,
    /// The Conversation's title as plain text, truncated. `None`: [`DEFAULT_TITLE`].
    title: Option<String>,
    /// The start of the message as plain text, truncated. `None`: the generic body of `kind`.
    preview: Option<String>,
}

impl fmt::Debug for Notification {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let redacted = |text: &Option<String>| text.as_ref().map(|_| "<redacted>");
        f.debug_struct("Notification")
            .field("session_id", &self.session_id)
            .field("kind", &self.kind)
            .field("title", &redacted(&self.title))
            .field("preview", &redacted(&self.preview))
            .finish()
    }
}

/// Why a notification is sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NotificationKind {
    /// The agent replied to a message sent from the app.
    Reply,
    /// A scheduled (cron) job of Hermes wrote a message.
    Scheduled,
}

impl Notification {
    /// "The agent has replied" in this conversation, generic until [`Self::with_content`].
    pub fn reply(session_id: &str) -> Self {
        Self {
            session_id: session_id.to_owned(),
            kind: NotificationKind::Reply,
            title: None,
            preview: None,
        }
    }

    /// "A scheduled job wrote a message" in this conversation, generic until
    /// [`Self::with_content`].
    pub fn scheduled(session_id: &str) -> Self {
        Self {
            session_id: session_id.to_owned(),
            kind: NotificationKind::Scheduled,
            title: None,
            preview: None,
        }
    }

    /// Shows `title` (the Conversation's) and a preview of `message` instead of the generic
    /// text. Both are made plain text on one line and truncated; one that is missing or empty
    /// keeps its generic text.
    pub fn with_content(mut self, title: Option<&str>, message: Option<&str>) -> Self {
        self.title = title.and_then(|title| plain_text(title, TITLE_LENGTH));
        self.preview = message.and_then(|message| plain_text(message, PREVIEW_LENGTH));
        self
    }

    /// The title shown.
    pub fn title(&self) -> &str {
        self.title.as_deref().unwrap_or(DEFAULT_TITLE)
    }

    /// The text shown under the title.
    pub fn body(&self) -> &str {
        match (&self.preview, self.kind) {
            (Some(preview), _) => preview,
            (None, NotificationKind::Reply) => "New reply",
            (None, NotificationKind::Scheduled) => "New message",
        }
    }

    /// The APNs payload. Should it ever exceed what APNs accepts, it falls back to the generic
    /// text.
    pub fn payload(&self) -> Value {
        let payload = self.payload_with(self.title(), self.body());
        if payload.to_string().len() <= MAX_PAYLOAD_BYTES {
            return payload;
        }
        let generic = Self {
            title: None,
            preview: None,
            ..self.clone()
        };
        self.payload_with(generic.title(), generic.body())
    }

    fn payload_with(&self, title: &str, body: &str) -> Value {
        json!({
            "aps": {
                "alert": { "title": title, "body": body },
                "sound": "default",
                "thread-id": self.session_id,
            },
            "session_id": self.session_id,
        })
    }
}

/// The title of Conversation `session_id` and the text of its last reply of the agent, as Hermes
/// has them, read at the same time. Each is `None` when Hermes cannot say within
/// [`CONTENT_TIMEOUT`]: the notification then shows the generic text.
pub(crate) async fn reply_content(
    hermes: &HermesClient,
    session_id: &str,
) -> (Option<String>, Option<String>) {
    let id = encode_path_segment(session_id);
    let session_path = format!("/api/sessions/{id}");
    let messages_path = format!("/api/sessions/{id}/messages?order=latest&limit=10");
    let (session, messages) = tokio::join!(
        hermes.get_json::<Value>(&session_path, Some(CONTENT_TIMEOUT)),
        hermes.get_json::<Value>(&messages_path, Some(CONTENT_TIMEOUT)),
    );
    let title = match session {
        Ok(session) => session_title(&session).map(str::to_owned),
        Err(error) => {
            tracing::debug!(%error, "cannot read the title of a conversation to notify");
            None
        }
    };
    let reply = match messages {
        Ok(messages) => crate::cron_watch::last_assistant_text(&messages),
        Err(error) => {
            tracing::debug!(%error, "cannot read the last reply of a conversation to notify");
            None
        }
    };
    (title, reply)
}

/// The title in Hermes's answer to `GET /api/sessions/{id}`: `session.title`, or else `title`.
fn session_title(session: &Value) -> Option<&str> {
    [&session["session"]["title"], &session["title"]]
        .into_iter()
        .find_map(Value::as_str)
}

/// `text` as a notification shows it: one line of plain text, at most `max_chars` characters
/// (an ellipsis ends a cut text). The obvious Markdown goes: heading, quote and list markers at
/// the start of a line, `*` and backticks. Line breaks, runs of white space and control
/// characters become one space. `None` when nothing is left.
fn plain_text(text: &str, max_chars: usize) -> Option<String> {
    let mut plain = String::new();
    for line in text.lines() {
        let words = strip_line_marker(line)
            .split(|c: char| c.is_whitespace() || c.is_control())
            .map(|word| word.replace(['*', '`'], ""))
            .filter(|word| !word.is_empty());
        for word in words {
            if !plain.is_empty() {
                plain.push(' ');
            }
            plain.push_str(&word);
        }
    }
    (!plain.is_empty()).then(|| truncate(plain, max_chars))
}

/// `line` without the Markdown markers that open it: `#` headings, `>` quotes, `-`, `*` and `+`
/// list items. A marker must be followed by white space (or end the line): `#tag` stays.
fn strip_line_marker(mut line: &str) -> &str {
    loop {
        line = line.trim_start();
        let rest = after_marker(line, line.trim_start_matches('#'))
            .or_else(|| after_marker(line, line.strip_prefix('>')?))
            .or_else(|| after_marker(line, line.strip_prefix(['-', '*', '+'])?));
        match rest {
            Some(rest) => line = rest,
            None => return line,
        }
    }
}

/// `rest`, what follows a marker that opens `line`, if there was one and white space (or the end
/// of the line) follows it.
fn after_marker<'a>(line: &str, rest: &'a str) -> Option<&'a str> {
    let free = rest.is_empty() || rest.starts_with(char::is_whitespace);
    (rest.len() < line.len() && free).then_some(rest)
}

/// The first `max_chars` characters of `text`, the last of them an ellipsis when it is cut.
/// Cuts between characters (never inside one), not between grapheme clusters.
fn truncate(text: String, max_chars: usize) -> String {
    if text.chars().nth(max_chars).is_none() {
        return text;
    }
    let cut = text
        .char_indices()
        .nth(max_chars.saturating_sub(1))
        .map_or(text.len(), |(index, _)| index);
    let mut short = text[..cut].trim_end().to_owned();
    short.push('…');
    short
}

/// What became of one notification.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SendOutcome {
    Delivered,
    /// The token is no longer valid for this app: the Device is deleted. Holds Apple's reason.
    DeviceGone(String),
    /// Not delivered this time (network, rate limit, Apple outage…). The Device is kept.
    Failed(String),
}

pub type SendFuture<'a> = Pin<Box<dyn Future<Output = SendOutcome> + Send + 'a>>;

/// Delivers a notification to one Device.
pub trait PushSender: Send + Sync + 'static {
    fn send<'a>(&'a self, device: &'a Device, notification: &'a Notification) -> SendFuture<'a>;
}

/// Push notifications, when configured: the sender and the Devices table.
#[derive(Clone)]
pub struct Push {
    sender: Arc<dyn PushSender>,
    db: SqlitePool,
}

impl Push {
    /// The sidecar's database, which also holds the scheduled task links.
    pub(crate) fn db(&self) -> &SqlitePool {
        &self.db
    }

    pub fn new(sender: Arc<dyn PushSender>, db: SqlitePool) -> Self {
        Self { sender, db }
    }

    /// Registers a Device, or updates its platform and environment.
    pub async fn register(&self, device: &Device) -> Result<(), sqlx::Error> {
        let now = crate::stream::iso8601_now();
        sqlx::query(
            "INSERT INTO devices (token, platform, environment, created_at, updated_at) \
             VALUES (?, ?, ?, ?, ?) \
             ON CONFLICT (token) DO UPDATE SET platform = excluded.platform, \
             environment = excluded.environment, updated_at = excluded.updated_at",
        )
        .bind(&device.token)
        .bind(device.platform.as_str())
        .bind(device.environment.as_str())
        .bind(&now)
        .bind(&now)
        .execute(&self.db)
        .await?;
        Ok(())
    }

    /// Forgets a Device. Changes nothing for an unknown token.
    pub async fn unregister(&self, token: &str) -> Result<(), sqlx::Error> {
        sqlx::query("DELETE FROM devices WHERE token = ?")
            .bind(token)
            .execute(&self.db)
            .await?;
        Ok(())
    }

    /// Sends `notification` to every Device. Never fails: problems are logged.
    pub async fn notify(&self, notification: &Notification) {
        let devices = match self.devices().await {
            Ok(devices) => devices,
            Err(error) => {
                tracing::warn!(%error, "cannot read the devices to notify");
                return;
            }
        };
        for device in &devices {
            match self.sender.send(device, notification).await {
                SendOutcome::Delivered => {
                    tracing::debug!(platform = device.platform.as_str(), "notification sent");
                }
                SendOutcome::DeviceGone(reason) => {
                    // BadDeviceToken can also mean that the app reported the wrong environment.
                    tracing::warn!(
                        %reason,
                        platform = device.platform.as_str(),
                        environment = device.environment.as_str(),
                        "APNs rejected the device token, forgetting the device"
                    );
                    if let Err(error) = self.unregister(&device.token).await {
                        tracing::warn!(%error, "cannot delete the device");
                    }
                }
                SendOutcome::Failed(reason) => {
                    tracing::warn!(%reason, platform = device.platform.as_str(), "notification not sent");
                }
            }
        }
    }

    async fn devices(&self) -> Result<Vec<Device>, sqlx::Error> {
        let rows: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT token, platform, environment FROM devices ORDER BY created_at, token",
        )
        .fetch_all(&self.db)
        .await?;
        // The CHECK constraints keep other values out of the table.
        Ok(rows
            .into_iter()
            .filter_map(|(token, platform, environment)| {
                Some(Device {
                    token,
                    platform: Platform::parse(&platform)?,
                    environment: Environment::parse(&environment)?,
                })
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_hex_tokens_and_lowercases_them() {
        let token = "AbCdEf0123456789".repeat(4);
        assert_eq!(parse_token(&token), Some(token.to_ascii_lowercase()));
        assert!(parse_token(&"a".repeat(16)).is_some());
        assert!(parse_token(&"a".repeat(400)).is_some());
    }

    #[test]
    fn rejects_other_tokens() {
        for token in [
            "",
            "abc",
            &"a".repeat(15),
            &"a".repeat(401),
            &"g".repeat(64),
        ] {
            assert_eq!(parse_token(token), None, "{token:?}");
        }
        assert_eq!(parse_token(&format!("{} ", "a".repeat(63))), None);
    }

    /// Counts the sends.
    #[derive(Default)]
    struct CountingSender(std::sync::atomic::AtomicUsize);

    impl PushSender for CountingSender {
        fn send<'a>(&'a self, _: &'a Device, _: &'a Notification) -> SendFuture<'a> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Box::pin(async { SendOutcome::Delivered })
        }
    }

    #[tokio::test]
    async fn notify_survives_a_database_it_cannot_read() {
        // No migration ran: there is no `devices` table.
        let db = sqlx::sqlite::SqlitePoolOptions::new()
            .connect_lazy("sqlite::memory:")
            .unwrap();
        let sender = Arc::new(CountingSender::default());
        let push = Push::new(Arc::clone(&sender) as Arc<dyn PushSender>, db);
        push.notify(&Notification::reply("s1")).await;
        assert_eq!(sender.0.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn notifies_devices_in_registration_order() {
        let dir = tempfile::tempdir().unwrap();
        let db = crate::db::open(&dir.path().join("sidecar.db"))
            .await
            .unwrap();
        let sender = Arc::new(CountingSender::default());
        let push = Push::new(Arc::clone(&sender) as Arc<dyn PushSender>, db);
        push.notify(&Notification::reply("s1")).await;
        assert_eq!(sender.0.load(std::sync::atomic::Ordering::SeqCst), 0);

        // Registered within the same second: the token breaks the tie.
        for token in ["ff", "aa", "cc"] {
            push.register(&Device {
                token: token.repeat(32),
                platform: Platform::Ios,
                environment: Environment::Sandbox,
            })
            .await
            .unwrap();
        }
        sqlx::query("UPDATE devices SET created_at = '2026-11-29T09:00:00Z' WHERE token = ?")
            .bind("ff".repeat(32))
            .execute(&push.db)
            .await
            .unwrap();
        sqlx::query("UPDATE devices SET created_at = '2026-11-29T10:00:00Z' WHERE token != ?")
            .bind("ff".repeat(32))
            .execute(&push.db)
            .await
            .unwrap();
        let tokens: Vec<String> = push
            .devices()
            .await
            .unwrap()
            .into_iter()
            .map(|device| device.token)
            .collect();
        assert_eq!(tokens, ["ff".repeat(32), "aa".repeat(32), "cc".repeat(32)]);
        push.notify(&Notification::reply("s1")).await;
        assert_eq!(sender.0.load(std::sync::atomic::Ordering::SeqCst), 3);
    }

    #[test]
    fn a_scheduled_message_has_its_own_body() {
        let payload = Notification::scheduled("s1").payload();
        assert_eq!(payload["aps"]["alert"]["body"], "New message");
        assert_eq!(payload["aps"]["thread-id"], "s1");
        assert_eq!(payload["session_id"], "s1");
    }

    #[test]
    fn without_content_the_payload_is_generic_and_carries_the_session() {
        assert_eq!(
            Notification::reply("20261129_090000_ab12cd").payload(),
            json!({
                "aps": {
                    "alert": { "title": "Hermes", "body": "New reply" },
                    "sound": "default",
                    "thread-id": "20261129_090000_ab12cd",
                },
                "session_id": "20261129_090000_ab12cd",
            })
        );
    }

    #[test]
    fn the_payload_shows_the_title_and_a_preview_of_the_message() {
        let notification = Notification::reply("20261129_090000_ab12cd")
            .with_content(Some("Release checklist"), Some("All **3** checks pass."));
        assert_eq!(
            notification.payload(),
            json!({
                "aps": {
                    "alert": { "title": "Release checklist", "body": "All 3 checks pass." },
                    "sound": "default",
                    "thread-id": "20261129_090000_ab12cd",
                },
                "session_id": "20261129_090000_ab12cd",
            })
        );
        assert_eq!(notification.kind, NotificationKind::Reply);
    }

    #[test]
    fn missing_or_empty_content_falls_back_to_the_generic_text() {
        for (title, message) in [
            (None, None),
            (Some(""), Some("")),
            (Some("  \n\t "), Some("**`  `**")),
            (Some("#"), Some("- \n> ")),
        ] {
            let reply = Notification::reply("s1").with_content(title, message);
            assert_eq!(reply, Notification::reply("s1"), "{title:?}");
            assert_eq!(reply.title(), "Hermes");
            assert_eq!(reply.body(), "New reply");
            let scheduled = Notification::scheduled("s1").with_content(title, message);
            assert_eq!(scheduled.body(), "New message");
        }

        // Each falls back on its own.
        let untitled = Notification::reply("s1").with_content(None, Some("Done."));
        assert_eq!((untitled.title(), untitled.body()), ("Hermes", "Done."));
        let silent = Notification::scheduled("s1")
            .with_content(Some("Daily report"), None);
        assert_eq!(
            (silent.title(), silent.body()),
            ("Daily report", "New message")
        );
    }

    #[test]
    fn collapses_white_space_and_strips_obvious_markdown() {
        for (text, plain) in [
            ("Hello\n\nworld", "Hello world"),
            ("  a \t b\r\n c  ", "a b c"),
            ("# Summary\nAll good.", "Summary All good."),
            ("### Steps\n- one\n* two\n+ three", "Steps one two three"),
            ("> quoted\n> > twice", "quoted twice"),
            ("Use `cargo test` **now**", "Use cargo test now"),
            ("```rust\nfn main() {}\n```", "rust fn main() {}"),
            ("#hashtag -5 degrees, 3 * 4", "#hashtag -5 degrees, 3 4"),
            ("a\u{0}b\u{1b}[0mc", "a b [0mc"),
            ("line\u{2028}separator", "line separator"),
        ] {
            assert_eq!(plain_text(text, 150).as_deref(), Some(plain), "{text:?}");
        }
    }

    #[test]
    fn truncates_on_a_character_boundary_with_an_ellipsis() {
        assert_eq!(plain_text("short", 10).as_deref(), Some("short"));
        assert_eq!(plain_text("exactly 10", 10).as_deref(), Some("exactly 10"));
        assert_eq!(plain_text("eleven char", 10).as_deref(), Some("eleven ch…"));
        // No space before the ellipsis.
        assert_eq!(plain_text("one two three", 5).as_deref(), Some("one…"));

        // Multibyte characters count as one and are never cut.
        let accents = "é".repeat(200);
        let cut = plain_text(&accents, 150).unwrap();
        assert_eq!(cut.chars().count(), 150);
        assert_eq!(cut, format!("{}…", "é".repeat(149)));
        let emoji = "🚀🎉".repeat(100);
        let cut = plain_text(&emoji, 100).unwrap();
        assert_eq!(cut.chars().count(), 100);
        assert!(cut.ends_with("🚀…"), "{cut}");

        let (title, reply) = ("Titre ".repeat(40), "Réponse ".repeat(40));
        let notification = Notification::reply("s1")
            .with_content(Some(title.as_str()), Some(reply.as_str()));
        assert_eq!(notification.title().chars().count(), 100);
        assert_eq!(notification.body().chars().count(), 150);
        assert!(notification.body().ends_with('…'));
    }

    #[test]
    fn the_payload_stays_well_under_the_apns_limit() {
        // The worst case: the longest id, characters of 4 bytes, and quotes JSON escapes.
        let session_id = "\"".repeat(crate::projects::MAX_CONVERSATION_ID_LEN);
        let (title, reply) = ("🚀".repeat(500), "\"𝄞".repeat(500));
        let notification = Notification::scheduled(&session_id)
            .with_content(Some(title.as_str()), Some(reply.as_str()));
        let payload = notification.payload();
        assert_eq!(payload["session_id"], session_id.as_str());
        assert_ne!(payload["aps"]["alert"]["body"], "New message");
        let size = payload.to_string().len();
        assert!(size <= MAX_PAYLOAD_BYTES * 3 / 4, "{size} bytes");
    }

    #[test]
    fn a_payload_too_large_for_apns_falls_back_to_the_generic_text() {
        // Not reachable through `with_content`, which truncates first.
        let notification = Notification {
            title: Some("Release checklist".to_owned()),
            preview: Some("x".repeat(MAX_PAYLOAD_BYTES)),
            ..Notification::reply("s1")
        };
        let payload = notification.payload();
        assert_eq!(payload["aps"]["alert"]["title"], "Hermes");
        assert_eq!(payload["aps"]["alert"]["body"], "New reply");
        assert_eq!(payload["session_id"], "s1");
    }

    #[test]
    fn debug_output_leaves_the_text_out() {
        let notification = Notification::reply("20261129_090000_ab12cd")
            .with_content(Some("Secret project"), Some("The password is hunter2"));
        let debug = format!("{notification:?} {notification:#?}");
        assert!(debug.contains("20261129_090000_ab12cd"), "{debug}");
        assert!(debug.contains("<redacted>"), "{debug}");
        for secret in ["Secret", "project", "password", "hunter2"] {
            assert!(!debug.contains(secret), "{debug}");
        }
    }

    #[test]
    fn reads_the_title_of_a_session() {
        assert_eq!(
            session_title(&json!({ "session": { "title": "A" }, "title": "B" })),
            Some("A")
        );
        assert_eq!(
            session_title(&json!({ "id": "s1", "title": "B" })),
            Some("B")
        );
        assert_eq!(session_title(&json!({ "id": "s1", "title": null })), None);
        assert_eq!(session_title(&json!([])), None);
    }
}
