//! Push notifications: the registered Devices and what is sent to them when a turn finishes.
//!
//! The sidecar only knows Devices through [`PushSender`], so tests run without Apple; the real
//! sender is [`crate::apns::ApnsSender`]. See the "Push notifications" section of `README.md`.

use std::{future::Future, pin::Pin, sync::Arc};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::SqlitePool;
use utoipa::ToSchema;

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

/// A notification to show on a Device.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Notification {
    /// The conversation the notification opens.
    pub session_id: String,
    pub kind: NotificationKind,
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
    /// "The agent has replied" in this conversation. Generic: the reply never goes through Apple.
    pub fn reply(session_id: &str) -> Self {
        Self {
            session_id: session_id.to_owned(),
            kind: NotificationKind::Reply,
        }
    }

    /// "A scheduled job wrote a message" in this conversation. Generic as well.
    pub fn scheduled(session_id: &str) -> Self {
        Self {
            session_id: session_id.to_owned(),
            kind: NotificationKind::Scheduled,
        }
    }

    /// The APNs payload.
    pub fn payload(&self) -> Value {
        let body = match self.kind {
            NotificationKind::Reply => "New reply",
            NotificationKind::Scheduled => "New message",
        };
        json!({
            "aps": {
                "alert": { "title": "Hermes", "body": body },
                "sound": "default",
                "thread-id": self.session_id,
            },
            "session_id": self.session_id,
        })
    }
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
    fn the_payload_is_generic_and_carries_the_session() {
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
}
