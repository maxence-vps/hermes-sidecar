use std::sync::Arc;

use sqlx::SqlitePool;

use crate::{
    config::Config,
    hermes::HermesClient,
    push::{Push, PushSender},
    stream::StreamRelay,
};

/// Shared state handed to every handler.
#[derive(Clone)]
pub struct AppState {
    pub config: Arc<Config>,
    pub hermes: HermesClient,
    /// The sidecar's own database, opened with [`crate::db::open`].
    pub db: SqlitePool,
    /// Turns started through `POST /sessions/{id}/chat/stream` that are still running.
    pub streams: StreamRelay,
    /// Push notifications, `None` when the `APNS_*` variables are unset.
    pub push: Option<Push>,
}

impl AppState {
    /// State without push notifications.
    pub fn new(config: Config, db: SqlitePool) -> Self {
        let hermes = HermesClient::new(&config);
        Self {
            config: Arc::new(config),
            hermes,
            db,
            streams: StreamRelay::default(),
            push: None,
        }
    }

    /// State that notifies the registered Devices through `sender` when a turn finishes.
    pub fn with_push(config: Config, db: SqlitePool, sender: Arc<dyn PushSender>) -> Self {
        let push = Push::new(sender, db.clone());
        Self {
            push: Some(push),
            ..Self::new(config, db)
        }
    }
}
