//! `/devices` routes: the app registers the Devices that get a notification when a turn finishes.

use axum::{
    extract::{Path, State, rejection::PathRejection},
    http::StatusCode,
};
use serde::Deserialize;
use utoipa::ToSchema;
use utoipa_axum::{router::OpenApiRouter, routes};

use crate::{
    error::{AppError, ErrorBody, JsonBody},
    push::{Device, Environment, Platform, Push, parse_token},
    state::AppState,
};

/// Tag of the device routes in the OpenAPI spec.
const TAG: &str = "devices";

/// The device routes, to merge into the protected router.
pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new().routes(routes!(register_device, unregister_device))
}

/// Body of `PUT /devices/{token}`.
#[derive(Debug, Deserialize, ToSchema)]
pub struct DeviceRegistration {
    pub platform: Platform,
    /// `sandbox` for a build run from Xcode, `production` for an ad hoc or App Store build.
    pub environment: Environment,
}

/// Registers a device for push notifications, or updates it. The app calls it on every launch,
/// since the token can change.
#[utoipa::path(
    put,
    path = "/devices/{token}",
    tag = TAG,
    security(("bearer" = [])),
    params(
        ("token" = String, Path, description = "APNs device token, in hex",
            example = "a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90"),
    ),
    request_body = DeviceRegistration,
    responses(
        (status = NO_CONTENT, description = "The device is registered, whether it was already or not"),
        (status = BAD_REQUEST, description = "The body is not JSON (`invalid_body`)", body = ErrorBody),
        (status = UNAUTHORIZED, description = "Missing or invalid API key", body = ErrorBody),
        (status = UNSUPPORTED_MEDIA_TYPE, description = "The body is not `application/json` (`invalid_body`)", body = ErrorBody),
        (status = UNPROCESSABLE_ENTITY, description = "Invalid token (`invalid_device_token`), or unknown platform or environment (`invalid_body`)", body = ErrorBody),
        (status = SERVICE_UNAVAILABLE, description = "The `APNS_*` variables are unset (`push_not_configured`)", body = ErrorBody),
    )
)]
async fn register_device(
    State(state): State<AppState>,
    token: Result<Path<String>, PathRejection>,
    body: Result<JsonBody<DeviceRegistration>, AppError>,
) -> Result<StatusCode, AppError> {
    let push = configured(&state)?;
    let token = device_token(token)?;
    let JsonBody(registration) = body?;
    push.register(&Device {
        token,
        platform: registration.platform,
        environment: registration.environment,
    })
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Unregisters a device. Succeeds also for an unknown token. The app calls it when the user
/// turns notifications off.
#[utoipa::path(
    delete,
    path = "/devices/{token}",
    tag = TAG,
    security(("bearer" = [])),
    params(
        ("token" = String, Path, description = "APNs device token, in hex"),
    ),
    responses(
        (status = NO_CONTENT, description = "The device is no longer registered"),
        (status = UNAUTHORIZED, description = "Missing or invalid API key", body = ErrorBody),
        (status = UNPROCESSABLE_ENTITY, description = "Invalid token (`invalid_device_token`)", body = ErrorBody),
        (status = SERVICE_UNAVAILABLE, description = "The `APNS_*` variables are unset (`push_not_configured`)", body = ErrorBody),
    )
)]
async fn unregister_device(
    State(state): State<AppState>,
    token: Result<Path<String>, PathRejection>,
) -> Result<StatusCode, AppError> {
    let push = configured(&state)?;
    let token = device_token(token)?;
    push.unregister(&token).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// The token of the path in its stored form. A path that is not UTF-8 is an invalid token too,
/// and is only looked at once push is known to be configured.
fn device_token(token: Result<Path<String>, PathRejection>) -> Result<String, AppError> {
    let Path(token) = token.map_err(|_| AppError::InvalidDeviceToken)?;
    parse_token(&token).ok_or(AppError::InvalidDeviceToken)
}

fn configured(state: &AppState) -> Result<&Push, AppError> {
    state.push.as_ref().ok_or(AppError::PushNotConfigured)
}
