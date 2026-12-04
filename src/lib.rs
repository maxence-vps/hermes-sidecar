//! Sidecar API that adds custom endpoints next to a self-hosted Hermes Agent instance.

pub mod apns;
pub mod approval_watch;
pub mod approvals;
pub mod auth;
pub mod config;
pub mod cron_watch;
pub mod db;
pub mod devices;
pub mod docs;
pub mod error;
pub mod files;
pub mod hermes;
pub mod media;
pub mod projects;
pub mod push;
pub mod repository_url;
pub mod routes;
pub mod scheduled_task_routes;
pub mod scheduled_tasks;
pub mod sessions;
pub mod state;
pub mod stream;
pub mod task_runs;
pub mod tls;

pub use config::Config;
pub use routes::router;
pub use state::AppState;
