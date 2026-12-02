//! [`PushSender`] that talks to the Apple Push Notification service over HTTP/2, with a token
//! (`.p8` key) signed in ES256.

use std::{
    sync::{Mutex, PoisonError},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use p256::{
    ecdsa::{Signature, SigningKey, signature::Signer as _},
    pkcs8::DecodePrivateKey as _,
};
use serde_json::json;

use crate::{
    config::ApnsConfig,
    push::{Device, Environment, Notification, PushSender, SendFuture, SendOutcome},
};

const PRODUCTION_URL: &str = "https://api.push.apple.com";
const SANDBOX_URL: &str = "https://api.sandbox.push.apple.com";

/// How long a provider token is reused. Apple rejects tokens older than one hour and refuses
/// new ones more often than every 20 minutes.
const TOKEN_LIFETIME: Duration = Duration::from_secs(40 * 60);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, thiserror::Error)]
pub enum ApnsError {
    #[error("the APNs key is not a P-256 private key in PKCS#8 PEM (.p8): {0}")]
    InvalidKey(String),
    #[error("cannot build the HTTP client: {0}")]
    Client(#[source] reqwest::Error),
}

/// APNs base URLs, one per environment.
struct Endpoints {
    sandbox: String,
    production: String,
}

pub struct ApnsSender {
    http: reqwest::Client,
    endpoints: Endpoints,
    signing_key: SigningKey,
    key_id: String,
    team_id: String,
    topic: String,
    token: Mutex<Option<ProviderToken>>,
}

#[derive(Clone)]
struct ProviderToken {
    jwt: String,
    issued: Instant,
}

impl ApnsSender {
    /// A sender for Apple's servers. `key_pem` is the content of the `.p8` file.
    pub fn new(config: &ApnsConfig, key_pem: &str) -> Result<Self, ApnsError> {
        let http = client_builder()
            .https_only(true)
            .build()
            .map_err(ApnsError::Client)?;
        let endpoints = Endpoints {
            sandbox: SANDBOX_URL.to_owned(),
            production: PRODUCTION_URL.to_owned(),
        };
        Self::with_client(config, key_pem, http, endpoints)
    }

    fn with_client(
        config: &ApnsConfig,
        key_pem: &str,
        http: reqwest::Client,
        endpoints: Endpoints,
    ) -> Result<Self, ApnsError> {
        let signing_key = SigningKey::from_pkcs8_pem(key_pem)
            .map_err(|error| ApnsError::InvalidKey(error.to_string()))?;
        Ok(Self {
            http,
            endpoints,
            signing_key,
            key_id: config.key_id.clone(),
            team_id: config.team_id.clone(),
            topic: config.topic.clone(),
            token: Mutex::new(None),
        })
    }

    /// The current provider token, signed anew when missing or older than [`TOKEN_LIFETIME`].
    fn provider_token(&self) -> String {
        let mut cached = self.token.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(token) = cached
            .as_ref()
            .filter(|t| t.issued.elapsed() < TOKEN_LIFETIME)
        {
            return token.jwt.clone();
        }
        let jwt = self.sign_token();
        *cached = Some(ProviderToken {
            jwt: jwt.clone(),
            issued: Instant::now(),
        });
        jwt
    }

    /// Drops `jwt` if it is still the cached token, so the next send signs a new one.
    fn discard_token(&self, jwt: &str) {
        let mut cached = self.token.lock().unwrap_or_else(PoisonError::into_inner);
        if cached.as_ref().is_some_and(|t| t.jwt == jwt) {
            *cached = None;
        }
    }

    fn sign_token(&self) -> String {
        let issued_at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let header = json!({ "alg": "ES256", "kid": self.key_id });
        let claims = json!({ "iss": self.team_id, "iat": issued_at });
        let signing_input = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(header.to_string()),
            URL_SAFE_NO_PAD.encode(claims.to_string())
        );
        // JWS wants the raw `r || s` (64 bytes), not DER.
        let signature: Signature = self.signing_key.sign(signing_input.as_bytes());
        format!(
            "{signing_input}.{}",
            URL_SAFE_NO_PAD.encode(signature.to_bytes())
        )
    }

    async fn post(&self, device: &Device, notification: &Notification, jwt: &str) -> Response {
        let base = match device.environment {
            Environment::Sandbox => &self.endpoints.sandbox,
            Environment::Production => &self.endpoints.production,
        };
        let result = self
            .http
            .post(format!("{base}/3/device/{}", device.token))
            .bearer_auth(jwt)
            .header("apns-topic", &self.topic)
            .header("apns-push-type", "alert")
            .header("apns-priority", "10")
            .json(&notification.payload())
            .send()
            .await;
        let response = match result {
            Ok(response) => response,
            Err(error) => return Response::Unreachable(describe(error)),
        };
        let status = response.status().as_u16();
        // The body of an error is `{"reason": "..."}`; a success has none.
        let reason = response
            .json::<serde_json::Value>()
            .await
            .ok()
            .and_then(|body| body.get("reason")?.as_str().map(str::to_owned));
        Response::Answered { status, reason }
    }
}

/// Settings shared by the real client and the test ones: the built-in CA roots (so the image
/// needs no CA bundle) and no redirects (Apple never sends one, and following it would send the
/// notification to another host).
fn client_builder() -> reqwest::ClientBuilder {
    crate::tls::client_builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(CONNECT_TIMEOUT)
        .timeout(REQUEST_TIMEOUT)
}

/// The error and its causes, without the URL: it holds the device token, which stays out of the
/// logs.
fn describe(error: reqwest::Error) -> String {
    let error = error.without_url();
    let mut text = error.to_string();
    let mut cause = std::error::Error::source(&error);
    while let Some(error) = cause {
        text.push_str(": ");
        text.push_str(&error.to_string());
        cause = error.source();
    }
    text
}

enum Response {
    Answered { status: u16, reason: Option<String> },
    Unreachable(String),
}

impl Response {
    /// Apple refused the provider token: sign a new one and try again.
    fn rejects_the_token(&self) -> bool {
        matches!(
            self,
            Self::Answered { status: 403, reason: Some(reason) }
                if reason == "ExpiredProviderToken" || reason == "InvalidProviderToken"
        )
    }

    fn outcome(self) -> SendOutcome {
        match self {
            Self::Answered { status: 200, .. } => SendOutcome::Delivered,
            Self::Answered {
                status: 410,
                reason,
            } => SendOutcome::DeviceGone(reason.unwrap_or_else(|| "Unregistered".to_owned())),
            Self::Answered {
                status: 400,
                reason: Some(reason),
            } if reason == "BadDeviceToken" || reason == "DeviceTokenNotForTopic" => {
                SendOutcome::DeviceGone(reason)
            }
            Self::Answered { status, reason } => SendOutcome::Failed(format!(
                "APNs answered HTTP {status} ({})",
                reason.as_deref().unwrap_or("no reason")
            )),
            Self::Unreachable(error) => {
                SendOutcome::Failed(format!("APNs is unreachable: {error}"))
            }
        }
    }
}

impl PushSender for ApnsSender {
    fn send<'a>(&'a self, device: &'a Device, notification: &'a Notification) -> SendFuture<'a> {
        Box::pin(async move {
            let jwt = self.provider_token();
            let response = self.post(device, notification, &jwt).await;
            if !response.rejects_the_token() {
                return response.outcome();
            }
            self.discard_token(&jwt);
            let jwt = self.provider_token();
            self.post(device, notification, &jwt).await.outcome()
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{
        path::PathBuf,
        sync::{Arc, Mutex},
    };

    use axum::{
        Json, Router,
        extract::{Path, State},
        http::{HeaderMap, StatusCode},
        response::IntoResponse,
        routing::post,
    };
    use p256::ecdsa::{VerifyingKey, signature::Verifier as _};
    use serde_json::Value;
    use tokio::net::TcpListener;

    use super::*;
    use crate::push::Platform;

    /// Throwaway key generated for these tests only.
    const TEST_KEY: &str = include_str!("../tests/fixtures/apns_test_key.p8");

    fn config() -> ApnsConfig {
        ApnsConfig {
            key_path: PathBuf::from("/unused/AuthKey.p8"),
            key_id: "KEYID12345".to_owned(),
            team_id: "TEAMID1234".to_owned(),
            topic: "dev.example.hermes".to_owned(),
        }
    }

    fn device(environment: Environment) -> Device {
        Device {
            token: "ab".repeat(32),
            platform: Platform::Ios,
            environment,
        }
    }

    fn decode(part: &str) -> Value {
        serde_json::from_slice(&URL_SAFE_NO_PAD.decode(part).unwrap()).unwrap()
    }

    #[test]
    fn builds_against_apple_with_the_built_in_roots() {
        assert!(ApnsSender::new(&config(), TEST_KEY).is_ok());
    }

    #[test]
    fn rejects_a_key_that_is_not_a_p8() {
        let error = ApnsSender::new(&config(), "not a key").err().unwrap();
        assert!(matches!(error, ApnsError::InvalidKey(_)));
    }

    #[test]
    fn signs_an_es256_provider_token() {
        let sender = ApnsSender::new(&config(), TEST_KEY).unwrap();
        let jwt = sender.provider_token();
        let parts: Vec<&str> = jwt.split('.').collect();
        assert_eq!(parts.len(), 3);
        assert_eq!(
            decode(parts[0]),
            json!({ "alg": "ES256", "kid": "KEYID12345" })
        );
        let claims = decode(parts[1]);
        assert_eq!(claims["iss"], "TEAMID1234");
        assert!(claims["iat"].as_u64().unwrap() > 1_700_000_000);

        let signature = URL_SAFE_NO_PAD.decode(parts[2]).unwrap();
        assert_eq!(signature.len(), 64);
        let signature = Signature::from_slice(&signature).unwrap();
        let verifying_key = VerifyingKey::from(&SigningKey::from_pkcs8_pem(TEST_KEY).unwrap());
        verifying_key
            .verify(format!("{}.{}", parts[0], parts[1]).as_bytes(), &signature)
            .unwrap();

        // Reused until it is discarded.
        assert_eq!(sender.provider_token(), jwt);
        sender.discard_token("another token");
        assert_eq!(sender.provider_token(), jwt);
        sender.discard_token(&jwt);
        assert!(sender.token.lock().unwrap().is_none());
    }

    /// What the fake APNs server saw, and what it answers in turn.
    #[derive(Default)]
    struct FakeApns {
        requests: Mutex<Vec<(String, HeaderMap, Value)>>,
        answers: Mutex<Vec<(StatusCode, Option<&'static str>)>>,
    }

    async fn fake_apns_handler(
        State(fake): State<Arc<FakeApns>>,
        Path((environment, token)): Path<(String, String)>,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> impl IntoResponse {
        fake.requests
            .lock()
            .unwrap()
            .push((format!("{environment}/{token}"), headers, body));
        let (status, reason) = {
            let mut answers = fake.answers.lock().unwrap();
            if answers.is_empty() {
                (StatusCode::OK, None)
            } else {
                answers.remove(0)
            }
        };
        match reason {
            Some(reason) => (status, Json(json!({ "reason": reason }))).into_response(),
            None => status.into_response(),
        }
    }

    /// A sender pointed at a local HTTP/2 server (cleartext, prior knowledge).
    async fn sender_with_fake(
        answers: Vec<(StatusCode, Option<&'static str>)>,
    ) -> (ApnsSender, Arc<FakeApns>) {
        let fake = Arc::new(FakeApns::default());
        *fake.answers.lock().unwrap() = answers;
        let app = Router::new()
            .route("/{environment}/3/device/{token}", post(fake_apns_handler))
            .with_state(Arc::clone(&fake));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let http = client_builder().http2_prior_knowledge().build().unwrap();
        let endpoints = Endpoints {
            sandbox: format!("http://{addr}/sandbox"),
            production: format!("http://{addr}/production"),
        };
        let sender = ApnsSender::with_client(&config(), TEST_KEY, http, endpoints).unwrap();
        (sender, fake)
    }

    #[tokio::test]
    async fn sends_an_alert_to_the_environment_of_the_device() {
        let (sender, fake) = sender_with_fake(vec![]).await;
        let notification = Notification::reply("20261129_090000_ab12cd")
            .with_content(Some("Release checklist"), Some("All checks pass."));

        let outcome = sender
            .send(&device(Environment::Sandbox), &notification)
            .await;
        assert_eq!(outcome, SendOutcome::Delivered);
        let outcome = sender
            .send(&device(Environment::Production), &notification)
            .await;
        assert_eq!(outcome, SendOutcome::Delivered);

        let requests = fake.requests.lock().unwrap();
        assert_eq!(requests[0].0, format!("sandbox/{}", "ab".repeat(32)));
        assert_eq!(requests[1].0, format!("production/{}", "ab".repeat(32)));
        let (_, headers, body) = &requests[0];
        assert_eq!(headers["apns-topic"], "dev.example.hermes");
        assert_eq!(headers["apns-push-type"], "alert");
        assert_eq!(headers["apns-priority"], "10");
        let authorization = headers["authorization"].to_str().unwrap();
        assert_eq!(authorization, format!("Bearer {}", sender.provider_token()));
        assert_eq!(body, &notification.payload());
        assert_eq!(body["aps"]["alert"]["title"], "Release checklist");
        assert_eq!(body["aps"]["alert"]["body"], "All checks pass.");
        assert_eq!(body["aps"]["thread-id"], "20261129_090000_ab12cd");
        assert_eq!(body["session_id"], "20261129_090000_ab12cd");
    }

    #[tokio::test]
    async fn reports_a_token_apple_no_longer_accepts() {
        let (sender, _fake) = sender_with_fake(vec![
            (StatusCode::GONE, Some("Unregistered")),
            (StatusCode::BAD_REQUEST, Some("BadDeviceToken")),
            (StatusCode::BAD_REQUEST, Some("DeviceTokenNotForTopic")),
            (StatusCode::BAD_REQUEST, Some("BadTopic")),
            (StatusCode::TOO_MANY_REQUESTS, Some("TooManyRequests")),
        ])
        .await;
        let device = device(Environment::Sandbox);
        let notification = Notification::reply("s1");
        let mut outcomes = Vec::new();
        for _ in 0..5 {
            outcomes.push(sender.send(&device, &notification).await);
        }
        assert_eq!(
            outcomes,
            [
                SendOutcome::DeviceGone("Unregistered".to_owned()),
                SendOutcome::DeviceGone("BadDeviceToken".to_owned()),
                SendOutcome::DeviceGone("DeviceTokenNotForTopic".to_owned()),
                SendOutcome::Failed("APNs answered HTTP 400 (BadTopic)".to_owned()),
                SendOutcome::Failed("APNs answered HTTP 429 (TooManyRequests)".to_owned()),
            ]
        );
    }

    #[tokio::test]
    async fn signs_a_new_token_when_apple_rejects_it() {
        let (sender, fake) =
            sender_with_fake(vec![(StatusCode::FORBIDDEN, Some("ExpiredProviderToken"))]).await;
        // A token from before: the retry must not reuse it.
        let stale = sender.provider_token();
        tokio::time::sleep(Duration::from_millis(1100)).await;

        let outcome = sender
            .send(&device(Environment::Sandbox), &Notification::reply("s1"))
            .await;
        assert_eq!(outcome, SendOutcome::Delivered);

        let requests = fake.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].1["authorization"], format!("Bearer {stale}"));
        assert_ne!(requests[1].1["authorization"], format!("Bearer {stale}"));
    }

    #[tokio::test]
    async fn gives_up_when_apple_rejects_the_new_token_too() {
        let (sender, fake) = sender_with_fake(vec![
            (StatusCode::FORBIDDEN, Some("InvalidProviderToken")),
            (StatusCode::FORBIDDEN, Some("InvalidProviderToken")),
        ])
        .await;
        let outcome = sender
            .send(&device(Environment::Sandbox), &Notification::reply("s1"))
            .await;
        // Retried once only, and the device is kept.
        assert_eq!(
            outcome,
            SendOutcome::Failed("APNs answered HTTP 403 (InvalidProviderToken)".to_owned())
        );
        assert_eq!(fake.requests.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn does_not_retry_other_refusals() {
        let (sender, fake) = sender_with_fake(vec![
            (StatusCode::FORBIDDEN, Some("BadCertificate")),
            (StatusCode::FORBIDDEN, None),
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Some("InternalServerError"),
            ),
        ])
        .await;
        let device = device(Environment::Production);
        let notification = Notification::reply("s1");
        let mut outcomes = Vec::new();
        for _ in 0..3 {
            outcomes.push(sender.send(&device, &notification).await);
        }
        assert_eq!(
            outcomes,
            [
                SendOutcome::Failed("APNs answered HTTP 403 (BadCertificate)".to_owned()),
                SendOutcome::Failed("APNs answered HTTP 403 (no reason)".to_owned()),
                SendOutcome::Failed("APNs answered HTTP 500 (InternalServerError)".to_owned()),
            ]
        );
        assert_eq!(fake.requests.lock().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn classifies_answers_without_a_reason() {
        let (sender, _fake) = sender_with_fake(vec![
            (StatusCode::GONE, None),
            (StatusCode::BAD_REQUEST, None),
        ])
        .await;
        let device = device(Environment::Sandbox);
        let notification = Notification::reply("s1");
        assert_eq!(
            sender.send(&device, &notification).await,
            SendOutcome::DeviceGone("Unregistered".to_owned())
        );
        // A 400 that does not name the token keeps the device.
        assert_eq!(
            sender.send(&device, &notification).await,
            SendOutcome::Failed("APNs answered HTTP 400 (no reason)".to_owned())
        );
    }

    #[test]
    fn signs_a_new_token_after_its_lifetime() {
        let sender = ApnsSender::new(&config(), TEST_KEY).unwrap();
        sender.provider_token();
        // Not representable on a machine that booted less than 40 minutes ago: nothing to check.
        let Some(long_ago) = Instant::now().checked_sub(TOKEN_LIFETIME) else {
            return;
        };
        sender.token.lock().unwrap().as_mut().unwrap().issued = long_ago;
        sender.provider_token();
        let issued = sender.token.lock().unwrap().as_ref().unwrap().issued;
        assert!(issued.elapsed() < Duration::from_secs(60));
    }

    #[tokio::test]
    async fn keeps_the_device_when_apns_is_unreachable() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let http = client_builder().http2_prior_knowledge().build().unwrap();
        let endpoints = Endpoints {
            sandbox: format!("http://{addr}"),
            production: format!("http://{addr}"),
        };
        let sender = ApnsSender::with_client(&config(), TEST_KEY, http, endpoints).unwrap();
        let outcome = sender
            .send(&device(Environment::Sandbox), &Notification::reply("s1"))
            .await;
        let SendOutcome::Failed(reason) = outcome else {
            panic!("expected a failure, got {outcome:?}");
        };
        assert!(reason.starts_with("APNs is unreachable"), "{reason}");
        // The device token stays out of the logs.
        assert!(!reason.contains(&"ab".repeat(32)), "{reason}");
    }

    #[tokio::test]
    async fn does_not_follow_a_redirect() {
        // Where a redirect would lead: it must see nothing.
        let elsewhere = Arc::new(FakeApns::default());
        let app = Router::new()
            .route("/{environment}/3/device/{token}", post(fake_apns_handler))
            .with_state(Arc::clone(&elsewhere));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let elsewhere_addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let location = format!(
            "http://{elsewhere_addr}/sandbox/3/device/{}",
            "ab".repeat(32)
        );
        let app = Router::new().route(
            "/sandbox/3/device/{token}",
            post(move || async move {
                (
                    StatusCode::TEMPORARY_REDIRECT,
                    [(axum::http::header::LOCATION, location)],
                )
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let http = client_builder().http2_prior_knowledge().build().unwrap();
        let endpoints = Endpoints {
            sandbox: format!("http://{addr}/sandbox"),
            production: format!("http://{addr}/production"),
        };
        let sender = ApnsSender::with_client(&config(), TEST_KEY, http, endpoints).unwrap();
        let outcome = sender
            .send(&device(Environment::Sandbox), &Notification::reply("s1"))
            .await;
        assert_eq!(
            outcome,
            SendOutcome::Failed("APNs answered HTTP 307 (no reason)".to_owned())
        );
        assert!(elsewhere.requests.lock().unwrap().is_empty());
    }

    /// Reaches Apple's sandbox over TLS and HTTP/2 with the built-in roots. Apple refuses the
    /// test key, which proves the request got there. Needs the network: `cargo test -- --ignored`.
    #[tokio::test]
    #[ignore = "calls api.sandbox.push.apple.com"]
    async fn reaches_apple_with_the_built_in_roots() {
        let sender = ApnsSender::new(&config(), TEST_KEY).unwrap();
        let outcome = sender
            .send(&device(Environment::Sandbox), &Notification::reply("s1"))
            .await;
        assert_eq!(
            outcome,
            SendOutcome::Failed("APNs answered HTTP 403 (InvalidProviderToken)".to_owned())
        );
    }
}
