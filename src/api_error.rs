//! Typed HTTP failures with an additive, legacy-compatible JSON contract.
//!
//! Existing clients can continue reading `error`; new clients can switch on the
//! stable camelCase `code`. Upstream errors deliberately have fixed messages and
//! no constructor accepting raw provider errors, URLs, cookies or tokens.

use std::fmt;
use std::time::SystemTime;

use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Serialize;

/// Stable wire codes. These are not Rust `Debug` names on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum ApiErrorCode {
    AuthRequired,
    Forbidden,
    AuthUnavailable,
    UpstreamUnavailable,
    RateLimited,
    StaleStream,
    InvalidRequest,
    NotFound,
}

/// A forbidden account request and a forbidden signed URL have distinct meanings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UpstreamContext {
    Guest,
    Account,
    SignedStream,
}

const DEFAULT_RETRY_AFTER_MS: u64 = 30_000;
const MAX_UPSTREAM_RETRY_AFTER_MS: u64 = 24 * 60 * 60 * 1000;

fn upstream_retry_after_ms(headers: &HeaderMap, now: SystemTime) -> u64 {
    let Some(value) = headers
        .get(header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return DEFAULT_RETRY_AFTER_MS;
    };

    if value.bytes().all(|byte| byte.is_ascii_digit()) {
        // Overflowing but syntactically valid numbers still hit the same cap.
        return value
            .bytes()
            .fold(0u64, |seconds, digit| {
                seconds
                    .saturating_mul(10)
                    .saturating_add(u64::from(digit - b'0'))
            })
            .saturating_mul(1000)
            .min(MAX_UPSTREAM_RETRY_AFTER_MS);
    }

    httpdate::parse_http_date(value)
        .map(|time| {
            time.duration_since(now)
                .unwrap_or_default()
                .as_millis()
                .min(u128::from(MAX_UPSTREAM_RETRY_AFTER_MS)) as u64
        })
        .unwrap_or(DEFAULT_RETRY_AFTER_MS)
}

impl ApiErrorCode {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::AuthRequired => "authRequired",
            Self::Forbidden => "forbidden",
            Self::AuthUnavailable => "authUnavailable",
            Self::UpstreamUnavailable => "upstreamUnavailable",
            Self::RateLimited => "rateLimited",
            Self::StaleStream => "staleStream",
            Self::InvalidRequest => "invalidRequest",
            Self::NotFound => "notFound",
        }
    }
}

/// An HTTP error whose message is safe to expose to the plugin client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ApiError {
    pub(crate) status: StatusCode,
    pub(crate) code: ApiErrorCode,
    pub(crate) message: String,
    pub(crate) retry_after_ms: Option<u64>,
}

impl ApiError {
    fn fixed(code: ApiErrorCode, status: StatusCode, message: &'static str) -> Self {
        Self {
            status,
            code,
            message: message.to_string(),
            retry_after_ms: None,
        }
    }

    /// Local Bearer authentication failed; preserves the existing message.
    pub(crate) fn auth_required() -> Self {
        Self::fixed(
            ApiErrorCode::AuthRequired,
            StatusCode::UNAUTHORIZED,
            "Invalid or missing bearer token",
        )
    }

    /// The optional YouTube account session cannot currently be used.
    pub(crate) fn auth_unavailable() -> Self {
        Self::fixed(
            ApiErrorCode::AuthUnavailable,
            StatusCode::SERVICE_UNAVAILABLE,
            "YouTube Music authentication is unavailable",
        )
    }

    /// YouTube Music failed without exposing its raw error or URL.
    pub(crate) fn bad_gateway(_message: impl std::fmt::Display) -> Self {
        Self::upstream_unavailable()
    }

    pub(crate) fn upstream_unavailable() -> Self {
        Self::fixed(
            ApiErrorCode::UpstreamUnavailable,
            StatusCode::BAD_GATEWAY,
            "YouTube Music is temporarily unavailable",
        )
    }

    pub(crate) fn from_upstream_status(
        status: StatusCode,
        headers: &HeaderMap,
        context: UpstreamContext,
    ) -> Self {
        if status == StatusCode::TOO_MANY_REQUESTS {
            return Self::rate_limited(upstream_retry_after_ms(headers, SystemTime::now()));
        }
        match (context, status) {
            (UpstreamContext::Account, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) => {
                Self::auth_unavailable()
            }
            (
                UpstreamContext::SignedStream,
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::GONE,
            ) => Self::stale_stream(),
            _ => Self::upstream_unavailable(),
        }
    }

    pub(crate) fn from_rustypipe(error: rustypipe::error::Error, context: UpstreamContext) -> Self {
        use rustypipe::error::{Error, ExtractionError, UnavailabilityReason};
        match error {
            Error::HttpStatus(code, _) => StatusCode::from_u16(code)
                .map(|status| Self::from_upstream_status(status, &HeaderMap::new(), context))
                .unwrap_or_else(|_| Self::upstream_unavailable()),
            Error::Auth(_) => Self::auth_unavailable(),
            Error::Extraction(ExtractionError::Unavailable {
                reason: UnavailabilityReason::TryAgain,
                ..
            }) => Self::rate_limited(DEFAULT_RETRY_AFTER_MS),
            Error::Extraction(ExtractionError::NotFound { .. }) => {
                Self::not_found("Content not found")
            }
            _ => Self::upstream_unavailable(),
        }
    }

    /// Retain actionable errors across fallbacks without exposing provider text.
    pub(crate) fn prefer_specific(self, other: Self) -> Self {
        let priority = |code| match code {
            ApiErrorCode::RateLimited => 3,
            ApiErrorCode::StaleStream | ApiErrorCode::AuthUnavailable => 2,
            ApiErrorCode::UpstreamUnavailable => 0,
            _ => 1,
        };
        if priority(other.code) > priority(self.code)
            || (self.code == ApiErrorCode::RateLimited
                && other.retry_after_ms > self.retry_after_ms)
        {
            other
        } else {
            self
        }
    }

    /// The caller is authorized locally, but importing account data requires web cookies.
    pub(crate) fn web_account_required() -> Self {
        Self::fixed(
            ApiErrorCode::AuthRequired,
            StatusCode::UNAUTHORIZED,
            "YouTube Music web account required",
        )
    }

    pub(crate) fn forbidden(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            code: ApiErrorCode::Forbidden,
            message: message.into(),
            retry_after_ms: None,
        }
    }

    /// Legacy bad request name, with a stable validation code.
    pub(crate) fn bad_request(message: impl Into<String>) -> Self {
        Self::invalid_request(message)
    }

    pub(crate) fn not_found(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            code: ApiErrorCode::NotFound,
            message: message.into(),
            retry_after_ms: None,
        }
    }

    /// Rate limiting with the exact client retry delay in milliseconds.
    pub(crate) fn rate_limited(retry_after_ms: u64) -> Self {
        Self {
            status: StatusCode::TOO_MANY_REQUESTS,
            code: ApiErrorCode::RateLimited,
            message: "YouTube Music rate limit exceeded".to_string(),
            retry_after_ms: Some(retry_after_ms),
        }
    }

    /// A previously resolved stream is no longer valid and must be resolved again.
    pub(crate) fn stale_stream() -> Self {
        Self::fixed(
            ApiErrorCode::StaleStream,
            StatusCode::GONE,
            "The stream is stale; resolve it again",
        )
    }

    /// Rejects a request with caller-controlled validation text.
    ///
    /// Keep this text to request-validation details; never pass credentials or
    /// raw upstream errors, which can contain signed URLs and other secrets.
    pub(crate) fn invalid_request(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code: ApiErrorCode::InvalidRequest,
            message: message.into(),
            retry_after_ms: None,
        }
    }

    #[cfg(test)]
    pub(crate) const fn status(&self) -> StatusCode {
        self.status
    }

    #[cfg(test)]
    pub(crate) const fn code(&self) -> ApiErrorCode {
        self.code
    }

    #[cfg(test)]
    pub(crate) fn message(&self) -> &str {
        &self.message
    }

    #[cfg(test)]
    pub(crate) const fn retry_after_ms(&self) -> Option<u64> {
        self.retry_after_ms
    }
}

impl fmt::Display for ApiError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for ApiError {}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ErrorBody<'a> {
    error: &'a str,
    code: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    retry_after_ms: Option<u64>,
}

const fn retry_after_seconds(milliseconds: u64) -> u64 {
    milliseconds.div_ceil(1000)
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let retry_seconds = self.retry_after_ms.map(retry_after_seconds);
        let body = ErrorBody {
            error: &self.message,
            code: self.code.as_str(),
            retry_after_ms: self.retry_after_ms,
        };
        let mut response = (self.status, Json(body)).into_response();
        if let Some(seconds) = retry_seconds {
            // HeaderValue accepts ASCII digits; this conversion cannot fail.
            response.headers_mut().insert(
                header::RETRY_AFTER,
                HeaderValue::from_str(&seconds.to_string())
                    .expect("an unsigned integer is a valid Retry-After header"),
            );
        }
        response
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use axum::http::HeaderMap;
    use serde_json::Value;

    async fn parts(error: ApiError) -> (StatusCode, HeaderMap, Value) {
        let response = error.into_response();
        let status = response.status();
        let headers = response.headers().clone();
        let body = to_bytes(response.into_body(), 4096).await.unwrap();
        let json = serde_json::from_slice(&body).unwrap();
        (status, headers, json)
    }

    #[tokio::test]
    async fn neutral_v1_fixture_matches_error_wire_contract_and_retry_parser() {
        let fixture: Value =
            serde_json::from_str(include_str!("../fixtures/bridge-v1-contract.json")).unwrap();
        assert_eq!(fixture["schemaVersion"], 1);
        for entry in fixture["errorResponses"].as_array().unwrap() {
            let name = entry["name"].as_str().unwrap();
            let error = match name {
                "local-auth-required" => ApiError::auth_required(),
                "web-account-required" => ApiError::web_account_required(),
                "account-unavailable" => ApiError::auth_unavailable(),
                "rate-limited" => ApiError::rate_limited(1501),
                "stale-stream" => ApiError::stale_stream(),
                "upstream-unavailable" => ApiError::upstream_unavailable(),
                "invalid-request" => ApiError::invalid_request("Invalid remoteId"),
                "content-not-found" => ApiError::not_found("Content not found"),
                // These route-specific errors are verified by middleware / Home tests.
                "matching-forbidden"
                | "proxy-saturated"
                | "progress-disabled"
                | "progress-session-conflict"
                | "progress-record-too-large" => continue,
                _ => panic!("unrecognized fixture case {name}"),
            };
            let (status, headers, body) = parts(error).await;
            assert_eq!(
                u64::from(status.as_u16()),
                entry["status"].as_u64().unwrap(),
                "{name}"
            );
            assert_eq!(body, entry["body"], "{name}");
            assert_eq!(
                headers[header::CONTENT_TYPE],
                entry["headers"]["content-type"].as_str().unwrap()
            );
            assert_eq!(
                headers
                    .get(header::RETRY_AFTER)
                    .and_then(|value| value.to_str().ok()),
                entry["headers"]["retry-after"].as_str()
            );
        }
        for entry in fixture["retryAfterCases"].as_array().unwrap() {
            let now = httpdate::parse_http_date(entry["now"].as_str().unwrap()).unwrap();
            let mut headers = HeaderMap::new();
            headers.insert(
                header::RETRY_AFTER,
                HeaderValue::from_str(entry["value"].as_str().unwrap()).unwrap(),
            );
            assert_eq!(
                upstream_retry_after_ms(&headers, now),
                entry["expectedMs"].as_u64().unwrap()
            );
        }
    }

    #[test]
    fn stable_codes_are_camel_case_and_closed_to_the_contract() {
        let cases = [
            (ApiErrorCode::AuthRequired, "authRequired"),
            (ApiErrorCode::AuthUnavailable, "authUnavailable"),
            (ApiErrorCode::UpstreamUnavailable, "upstreamUnavailable"),
            (ApiErrorCode::RateLimited, "rateLimited"),
            (ApiErrorCode::StaleStream, "staleStream"),
            (ApiErrorCode::InvalidRequest, "invalidRequest"),
        ];
        for (code, wire) in cases {
            assert_eq!(code.as_str(), wire);
        }
    }

    #[tokio::test]
    async fn auth_required_preserves_the_legacy_status_and_error_field() {
        let (status, headers, body) = parts(ApiError::auth_required()).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(body["error"], "Invalid or missing bearer token");
        assert_eq!(body["code"], "authRequired");
        assert_eq!(body.as_object().unwrap().len(), 2);
        assert!(!headers.contains_key(header::RETRY_AFTER));
        assert_eq!(headers[header::CONTENT_TYPE], "application/json");
    }

    #[tokio::test]
    async fn every_non_retry_variant_has_its_typed_status_and_no_retry_fields() {
        let cases = [
            (
                ApiError::auth_unavailable(),
                StatusCode::SERVICE_UNAVAILABLE,
                "authUnavailable",
            ),
            (
                ApiError::upstream_unavailable(),
                StatusCode::BAD_GATEWAY,
                "upstreamUnavailable",
            ),
            (ApiError::stale_stream(), StatusCode::GONE, "staleStream"),
            (
                ApiError::invalid_request("Invalid remoteId"),
                StatusCode::BAD_REQUEST,
                "invalidRequest",
            ),
        ];
        for (error, expected_status, code) in cases {
            assert_eq!(error.status(), expected_status);
            assert_eq!(error.code().as_str(), code);
            assert_eq!(error.retry_after_ms(), None);
            let (status, headers, body) = parts(error).await;
            assert_eq!(status, expected_status);
            assert_eq!(body["code"], code);
            assert!(body.get("retryAfterMs").is_none());
            assert!(!headers.contains_key(header::RETRY_AFTER));
        }
    }

    #[tokio::test]
    async fn rate_limit_uses_exact_json_milliseconds_and_ceiling_header_seconds() {
        let error = ApiError::rate_limited(1501);
        assert_eq!(error.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(error.retry_after_ms(), Some(1501));
        let (status, headers, body) = parts(error).await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(headers[header::RETRY_AFTER], "2");
        assert_eq!(body["error"], "YouTube Music rate limit exceeded");
        assert_eq!(body["code"], "rateLimited");
        assert_eq!(body["retryAfterMs"], 1501);
        assert_eq!(body.as_object().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn zero_and_large_retry_delays_do_not_overflow_the_http_header() {
        let (_, headers, body) = parts(ApiError::rate_limited(0)).await;
        assert_eq!(headers[header::RETRY_AFTER], "0");
        assert_eq!(body["retryAfterMs"], 0);
        let (_, headers, body) = parts(ApiError::rate_limited(u64::MAX)).await;
        assert_eq!(
            headers[header::RETRY_AFTER],
            (u64::MAX / 1000 + 1).to_string()
        );
        assert_eq!(body["retryAfterMs"], u64::MAX);
    }

    #[tokio::test]
    async fn fixed_upstream_messages_cannot_echo_secrets_or_signed_urls() {
        let sensitive = "Bearer actual-secret googlevideo.com/expire?token=actual-secret";
        for error in [
            ApiError::auth_unavailable(),
            ApiError::upstream_unavailable(),
            ApiError::rate_limited(1000),
            ApiError::stale_stream(),
            ApiError::bad_gateway(
                "Bearer actual-secret https://googlevideo.com/?token=actual-secret",
            ),
        ] {
            let (_, _, body) = parts(error.clone()).await;
            let serialized = body.to_string();
            assert!(!serialized.contains(sensitive));
            assert!(!serialized.contains("actual-secret"));
            assert!(!serialized.contains("googlevideo"));
            assert_eq!(error.to_string(), error.message());
        }
    }

    #[tokio::test]
    async fn upstream_status_distinguishes_account_guest_and_signed_media() {
        let mut headers = HeaderMap::new();
        headers.insert(header::RETRY_AFTER, HeaderValue::from_static("7"));
        for context in [
            UpstreamContext::Guest,
            UpstreamContext::Account,
            UpstreamContext::SignedStream,
        ] {
            let (status, headers, body) = parts(ApiError::from_upstream_status(
                StatusCode::TOO_MANY_REQUESTS,
                &headers,
                context,
            ))
            .await;
            assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
            assert_eq!(headers[header::RETRY_AFTER], "7");
            assert_eq!(body["retryAfterMs"], 7000);
            assert_eq!(body["code"], "rateLimited");
        }
        for (context, expected) in [
            (UpstreamContext::Guest, ApiErrorCode::UpstreamUnavailable),
            (UpstreamContext::Account, ApiErrorCode::AuthUnavailable),
            (UpstreamContext::SignedStream, ApiErrorCode::StaleStream),
        ] {
            assert_eq!(
                ApiError::from_upstream_status(StatusCode::FORBIDDEN, &HeaderMap::new(), context)
                    .code,
                expected
            );
        }
        assert_eq!(
            ApiError::from_upstream_status(
                StatusCode::TOO_MANY_REQUESTS,
                &HeaderMap::new(),
                UpstreamContext::Guest
            )
            .retry_after_ms,
            Some(DEFAULT_RETRY_AFTER_MS)
        );
    }

    #[test]
    fn retry_after_http_dates_and_overflowing_delta_seconds_are_bounded() {
        use std::time::Duration;

        let now = httpdate::parse_http_date("Sun, 06 Nov 1994 08:49:37 GMT").unwrap()
            + Duration::from_millis(250);
        let mut headers = HeaderMap::new();
        for (value, delay) in [
            ("Sun, 06 Nov 1994 08:49:45 GMT", 7750),
            ("Sun, 06 Nov 1994 08:49:37 GMT", 0),
            ("Tue, 08 Nov 1994 08:49:37 GMT", MAX_UPSTREAM_RETRY_AFTER_MS),
            (
                "9999999999999999999999999999999999999",
                MAX_UPSTREAM_RETRY_AFTER_MS,
            ),
            ("86401", MAX_UPSTREAM_RETRY_AFTER_MS),
            ("0", 0),
            ("+7", DEFAULT_RETRY_AFTER_MS),
            ("invalid date", DEFAULT_RETRY_AFTER_MS),
        ] {
            headers.insert(header::RETRY_AFTER, HeaderValue::from_static(value));
            assert_eq!(upstream_retry_after_ms(&headers, now), delay, "{value}");
        }
        assert_eq!(
            upstream_retry_after_ms(&HeaderMap::new(), now),
            DEFAULT_RETRY_AFTER_MS
        );
    }

    #[test]
    fn rustypipe_typed_errors_preserve_action_and_discard_provider_text() {
        use rustypipe::error::{AuthError, Error, ExtractionError, UnavailabilityReason};
        let error = ApiError::from_rustypipe(
            Error::HttpStatus(429, "secret-token".into()),
            UpstreamContext::Guest,
        );
        assert_eq!(error.code, ApiErrorCode::RateLimited);
        assert_eq!(error.retry_after_ms, Some(DEFAULT_RETRY_AFTER_MS));
        let expired = ApiError::from_rustypipe(
            Error::Auth(AuthError::Refresh("secret-token".into())),
            UpstreamContext::Account,
        );
        assert_eq!(expired.code, ApiErrorCode::AuthUnavailable);
        assert!(!expired.message.contains("secret-token"));
        let retry = ApiError::from_rustypipe(
            Error::Extraction(ExtractionError::Unavailable {
                reason: UnavailabilityReason::TryAgain,
                msg: "secret-token".into(),
            }),
            UpstreamContext::Guest,
        );
        assert_eq!(retry.code, ApiErrorCode::RateLimited);
        assert!(!retry.message.contains("secret-token"));
        assert_eq!(
            ApiError::upstream_unavailable().prefer_specific(error.clone()),
            error
        );
        assert_eq!(
            retry
                .prefer_specific(ApiError::rate_limited(60_000))
                .retry_after_ms,
            Some(60_000)
        );
    }
}
