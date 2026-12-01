//! Starts the real binary as in a slim image: no CA bundle on the system.
//!
//! On Linux, reqwest's platform verifier reads the system store when a client is built and fails
//! without one, which crashed the sidecar at startup on `debian:trixie-slim`. `SSL_CERT_FILE` and
//! `SSL_CERT_DIR` point it at nothing here, so this test reproduces that on Linux (CI). macOS
//! verifies through its own keychain and ignores them, so there it always passes.

use std::{
    io::{BufRead, BufReader},
    path::Path,
    process::{Child, Command, Stdio},
    sync::mpsc,
    time::Duration,
};

/// Kills the sidecar when the test ends, also on failure.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn starts_without_a_system_ca_bundle() {
    let dir = tempfile::tempdir().unwrap();
    let empty_certs = dir.path().join("certs");
    std::fs::create_dir(&empty_certs).unwrap();
    let key = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/apns_test_key.p8");

    let child = Command::new(env!("CARGO_BIN_EXE_hermes-sidecar"))
        .env_clear()
        .env("API_SERVER_KEY", "test-key")
        // Nothing listens there: startup does not call Hermes.
        .env("HERMES_URL", "http://127.0.0.1:9")
        .env("DATABASE_PATH", dir.path().join("sidecar.db"))
        .env("BIND_ADDR", "127.0.0.1:0")
        // Both HTTP clients are built: Hermes's and APNs's.
        .env("APNS_KEY_PATH", &key)
        .env("APNS_KEY_ID", "KEYID12345")
        .env("APNS_TEAM_ID", "TEAMID1234")
        .env("APNS_TOPIC", "dev.example.hermes")
        .env("SSL_CERT_FILE", dir.path().join("missing.pem"))
        .env("SSL_CERT_DIR", &empty_certs)
        .env("RUST_LOG", "info")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut running = Running(child);
    let stderr = running.0.stderr.take().unwrap();

    let (lines_tx, lines_rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines() {
            if lines_tx.send(line.unwrap_or_default()).is_err() {
                break;
            }
        }
    });

    let mut log = Vec::new();
    loop {
        match lines_rx.recv_timeout(Duration::from_secs(20)) {
            Ok(line) => {
                let listening = line.contains("hermes-sidecar listening");
                log.push(line);
                if listening {
                    break;
                }
            }
            // The process ended (its stderr closed) or hung before listening.
            Err(_) => panic!(
                "the sidecar did not start; status {:?}, log:\n{}",
                running.0.try_wait().ok().flatten(),
                log.join("\n")
            ),
        }
    }
    assert!(
        log.iter()
            .any(|line| line.contains("push notifications enabled"))
    );

    // Still up a moment later: it did not crash right after binding.
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        running.0.try_wait().unwrap().is_none(),
        "the sidecar exited; log:\n{}",
        log.join("\n")
    );
}
