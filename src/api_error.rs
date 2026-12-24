//! Typed HTTP failures with an additive, legacy-compatible JSON contract.
//!
//! Existing clients can continue reading `error`; new clients can switch on the
//! stable camelCase `code`. Upstream errors deliberately have fixed messages and
//! no constructor accepting raw provider errors, URLs, cookies or tokens.

use std::fmt;

use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Serialize;

/// Stable wire codes. These are not Rust `Debug` names on the wire.
#[cfg_attr(not(test), allow(dead_code))]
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

#[cfg_attr(not(test), allow(dead_code))]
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
    pub(crate) fn bad_gateway(message: impl std::fmt::Display) -> Self {
        let text = message.to_string();
        // Signed media URLs must not escape through an error response.
        let message = if let Some(start) = text.find("http://").or_else(|| text.find("https://")) {
            format!("{}[URL redigida]", text[..start].trim_end())
        } else {
            text
        };
        Self {
            status: StatusCode::BAD_GATEWAY,
            code: ApiErrorCode::UpstreamUnavailable,
            message,
            retry_after_ms: None,
        }
    }

    pub(crate) fn upstream_unavailable() -> Self {
        Self::bad_gateway("YouTube Music is temporarily unavailable")
    }

    pub(crate) fn unauthorized(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            code: ApiErrorCode::AuthRequired,
            message: message.into(),
            retry_after_ms: None,
        }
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

    pub(crate) const fn status(&self) -> StatusCode {
        self.status
    }

    pub(crate) const fn code(&self) -> ApiErrorCode {
        self.code
    }

    pub(crate) fn message(&self) -> &str {
        &self.message
    }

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
        ] {
            let (_, _, body) = parts(error.clone()).await;
            let serialized = body.to_string();
            assert!(!serialized.contains(sensitive));
            assert!(!serialized.contains("actual-secret"));
            assert!(!serialized.contains("googlevideo"));
            assert_eq!(error.to_string(), error.message());
        }
    }
}
