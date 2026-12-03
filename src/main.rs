use std::sync::Arc;

use hermes_sidecar::{
    AppState, Config,
    apns::ApnsSender,
    approvals,
    cron_watch::{self, CronWatch},
    db, router,
};
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        // Plain text in `docker logs`, colors only in an interactive terminal.
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stderr()))
        .with_writer(std::io::stderr)
        .init();

    let config = match Config::from_env() {
        Ok(config) => config,
        Err(error) => {
            tracing::error!(%error, "invalid configuration");
            std::process::exit(1);
        }
    };

    let db = match db::open(&config.database_path).await {
        Ok(db) => db,
        Err(error) => {
            tracing::error!(%error, path = %config.database_path.display(), "cannot open the database");
            std::process::exit(1);
        }
    };

    let push_sender = config.apns.as_ref().map(|apns| {
        let key = match std::fs::read_to_string(&apns.key_path) {
            Ok(key) => key,
            Err(error) => {
                tracing::error!(%error, path = %apns.key_path.display(), "cannot read the APNs key");
                std::process::exit(1);
            }
        };
        match ApnsSender::new(apns, &key) {
            Ok(sender) => {
                tracing::info!(topic = %apns.topic, key_id = %apns.key_id, "push notifications enabled");
                Arc::new(sender)
            }
            Err(error) => {
                tracing::error!(%error, path = %apns.key_path.display(), "invalid APNs configuration");
                std::process::exit(1);
            }
        }
    });

    let bind_addr = config.bind_addr;
    let hermes_url = config.hermes_url.clone();
    let state = match push_sender {
        Some(sender) => AppState::with_push(config, db, sender),
        None => AppState::new(config, db),
    };
    // Scheduled runs cannot reach the app through Hermes: notify them from here.
    if let Some(push) = &state.push {
        let watch = CronWatch::new(
            state.hermes.clone(),
            push.clone(),
            state.db.clone(),
            state.streams.clone(),
        );
        tokio::spawn(watch.run(cron_watch::POLL_INTERVAL));
    }
    // Answering approvals needs the canonical mode of Hermes: say so early if it is not there.
    let hermes = state.hermes.clone();
    tokio::spawn(async move {
        approvals::check_capabilities(&hermes).await;
    });
    let app = router(state);

    let listener = match TcpListener::bind(bind_addr).await {
        Ok(listener) => listener,
        Err(error) => {
            tracing::error!(%error, %bind_addr, "cannot bind");
            std::process::exit(1);
        }
    };
    tracing::info!(%bind_addr, %hermes_url, "hermes-sidecar listening");

    if let Err(error) = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
    {
        tracing::error!(%error, "server error");
        std::process::exit(1);
    }
}

/// Resolves on Ctrl-C or SIGTERM (sent by `docker stop`).
async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut signal) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            signal.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
    tracing::info!("shutting down");
}
