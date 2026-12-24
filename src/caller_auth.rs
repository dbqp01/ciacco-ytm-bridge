//! Route-level authorization for management and audio-matching callers.
//!
//! The public readiness probe returns only minimal health information. Unknown
//! methods and paths require management privileges so a new route never becomes
//! available to the restricted compatibility credential without classification.

use axum::http::Method;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AccessScope {
    Manage,
    MatchAudio,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouteCapability {
    MatchAudio,
    Manage,
}

/// Classifies every route currently registered by `main.rs`.
///
/// `path` is the URI path only, not a path-and-query. There are deliberately
/// no prefix rules for the compatibility caller.
pub fn capability_for(method: &Method, path: &str) -> RouteCapability {
    // Audio bytes complete the consumer's resolved PlaybackResponse.
    let audio_id = path.strip_prefix("/v1/audio/").unwrap_or_default();
    if method == Method::GET
        && !audio_id.is_empty()
        && audio_id.len() <= 128
        && audio_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return RouteCapability::MatchAudio;
    }
    match (method, path) {
        (&Method::GET, "/v1/health")
        | (&Method::GET, "/v1/search")
        | (&Method::POST, "/v1/streams/resolve") => RouteCapability::MatchAudio,
        _ => RouteCapability::Manage,
    }
}

pub const fn authorize(scope: AccessScope, capability: RouteCapability) -> bool {
    match capability {
        RouteCapability::MatchAudio => true,
        RouteCapability::Manage => matches!(scope, AccessScope::Manage),
    }
}

/// Extracts a bearer token without accepting a different authentication scheme.
pub fn bearer(header: &str) -> Option<&str> {
    let (scheme, token) = header.split_once(' ')?;
    let token = token.trim();
    (scheme.eq_ignore_ascii_case("Bearer") && !token.is_empty()).then_some(token)
}

/// Compares equal-length bearer tokens without content-dependent early exits.
pub fn bearer_matches(expected: &str, authorization: Option<&str>) -> bool {
    if expected.is_empty() {
        return false;
    }
    let Some(token) = authorization.and_then(bearer) else {
        return false;
    };
    constant_time_eq(token.as_bytes(), expected.as_bytes())
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut difference = 0u8;
    for (&left, &right) in left.iter().zip(right) {
        difference |= left ^ right;
    }
    difference == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    // Keep this table synchronized with the Router in main.rs. These are all
    // 22 registered routes, including parameterized route templates.
    const ROUTES: &[(Method, &str)] = &[
        (Method::GET, "/v1/health"),
        (Method::GET, "/v1/auth/status"),
        (Method::POST, "/v1/auth/device"),
        (Method::POST, "/v1/auth/logout"),
        (Method::GET, "/v1/home"),
        (Method::GET, "/v1/home/progress"),
        (Method::GET, "/v1/search"),
        (Method::GET, "/v1/artwork/{id}"),
        (Method::POST, "/v1/streams/resolve"),
        (Method::POST, "/v1/streams/warmup"),
        (Method::GET, "/v1/audio/synthetic_video"),
        (Method::GET, "/v1/media/{filename}"),
        (Method::GET, "/v1/albums/{id}"),
        (Method::GET, "/v1/playlists/{id}"),
        (Method::GET, "/v1/artists/{id}"),
        (Method::GET, "/v1/artists/{id}/tracks"),
        (Method::GET, "/v1/radio/{kind}/{id}"),
        (Method::GET, "/v1/related/{id}"),
        (Method::GET, "/v1/lyrics/{id}"),
        (Method::GET, "/v1/user/playlists"),
        (Method::GET, "/v1/user/likes"),
        (Method::GET, "/v1/user/subscriptions"),
    ];

    #[test]
    fn every_registered_route_has_the_least_privileged_capability() {
        for (method, path) in ROUTES {
            let expected = match (method, *path) {
                (&Method::GET, "/v1/health")
                | (&Method::GET, "/v1/search")
                | (&Method::POST, "/v1/streams/resolve")
                | (&Method::GET, "/v1/audio/synthetic_video") => RouteCapability::MatchAudio,
                _ => RouteCapability::Manage,
            };
            assert_eq!(capability_for(method, path), expected, "{method} {path}");
            assert!(authorize(AccessScope::Manage, expected), "{method} {path}");
            assert_eq!(
                authorize(AccessScope::MatchAudio, expected),
                expected == RouteCapability::MatchAudio,
                "{method} {path}"
            );
        }
    }

    #[test]
    fn compatibility_scope_has_only_exact_matching_routes_and_audio_ids() {
        for (method, path) in [
            (Method::GET, "/v1/health"),
            (Method::GET, "/v1/search"),
            (Method::POST, "/v1/streams/resolve"),
            (Method::GET, "/v1/audio/test_ID-1"),
        ] {
            assert_eq!(capability_for(&method, path), RouteCapability::MatchAudio);
        }
        for (method, path) in [
            (Method::POST, "/v1/search"),
            (Method::GET, "/v1/search/"),
            (Method::GET, "/v1/search?q=track"),
            (Method::GET, "/v1/search/anything"),
            (Method::GET, "/v1/streams/resolve"),
            (Method::POST, "/v1/streams/resolve/"),
            (Method::POST, "/v1/streams/warmup"),
            (Method::GET, "/v1/auth/status"),
            (Method::POST, "/v1/auth/device"),
            (Method::POST, "/v1/auth/logout"),
            (Method::GET, "/v1/home"),
            (Method::GET, "/v1/user/likes"),
            (Method::GET, "/v1/lyrics/test_ID-1"),
            (Method::POST, "/v1/audio/test_ID-1"),
            (Method::HEAD, "/v1/audio/test_ID-1"),
            (Method::GET, "/v1/audio/"),
            (Method::GET, "/v1/audio/test_ID-1/"),
            (Method::GET, "/v1/audio/a%2fb"),
            (Method::GET, "/v1/media/test_ID-1.m4a"),
        ] {
            assert!(!authorize(
                AccessScope::MatchAudio,
                capability_for(&method, path)
            ));
        }
        assert_eq!(
            capability_for(&Method::GET, &format!("/v1/audio/{}", "a".repeat(128))),
            RouteCapability::MatchAudio
        );
        assert_eq!(
            capability_for(&Method::GET, &format!("/v1/audio/{}", "a".repeat(129))),
            RouteCapability::Manage
        );
    }

    #[test]
    fn unknown_routes_and_methods_default_deny_for_compatibility() {
        for path in ["/", "/v1/unknown", "/v1/auth", "/v1/library"] {
            assert_eq!(capability_for(&Method::GET, path), RouteCapability::Manage);
            assert!(!authorize(
                AccessScope::MatchAudio,
                capability_for(&Method::GET, path)
            ));
        }
        assert!(!authorize(
            AccessScope::MatchAudio,
            capability_for(&Method::HEAD, "/v1/health")
        ));
    }

    #[test]
    fn bearer_parsing_and_comparison_are_exact() {
        assert_eq!(bearer("Bearer secret"), Some("secret"));
        assert_eq!(bearer("bearer  secret \t"), Some("secret"));
        assert_eq!(bearer("Basic secret"), None);
        assert_eq!(bearer("Bearer"), None);
        assert_eq!(bearer("Bearer "), None);
        assert!(bearer_matches("secret", Some("Bearer secret")));
        assert!(!bearer_matches("secret", Some("Bearer Secret")));
        assert!(!bearer_matches("secret", Some("Bearer secret2")));
        assert!(!bearer_matches("secret", None));
        assert!(!bearer_matches("", Some("Bearer ")));
    }
}
