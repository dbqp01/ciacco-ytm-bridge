//! An opt-in, two-snapshot Home response for an isolated guest request.

use std::future::Future;
use std::io::{self, Write};
use std::sync::{atomic::Ordering, Arc};
use std::time::{Duration, Instant};

use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::Response;
use futures_util::{stream, StreamExt};
use rustypipe::model::TrackItem;
use serde::Serialize;

use super::{
    build_home, check_auth, home_track_rows, ApiError, AppState, CachedHome, HomeEnrichmentBudget,
    PluginHomeFeed, PluginSearchItem, PluginTrack, HOME_CACHE_TTL,
};

const MAX_SHELVES: usize = 32;
const MAX_ROWS: usize = 256;
const MAX_RECORD_BYTES: usize = 1024 * 1024;
pub(super) const PROTOCOL_VERSION: u32 = 1;
pub(super) const CONDITIONAL_PROTOCOL_VERSION: u32 = 2;
pub(super) const PROTOCOL_HEADER: &str = "x-ciacco-home-protocol";
pub(super) const GENERATION_HEADER: &str = "x-ciacco-home-generation";

/// Ephemeral opaque token for one guest auth epoch in this process. Never a bearer.
#[derive(Default)]
pub(super) struct GenerationToken(std::sync::Mutex<Option<(u64, String)>>);

pub(super) struct GenerationPermit {
    epoch: u64,
    token: String,
}

fn conflict() -> ApiError {
    error(StatusCode::CONFLICT, "homeProgressGuestOnly")
}

fn one_header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    let all = headers.get_all(name);
    let mut values = all.iter();
    let value = values.next()?.to_str().ok()?;
    values.next().is_none().then_some(value)
}

pub(super) fn protocol_requested(headers: &HeaderMap) -> Option<u32> {
    if !headers.contains_key(PROTOCOL_HEADER) {
        Some(PROTOCOL_VERSION)
    } else if one_header(headers, PROTOCOL_HEADER) == Some("2") {
        Some(CONDITIONAL_PROTOCOL_VERSION)
    } else {
        None
    }
}

fn valid_generation_token(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

pub(super) fn generation_token(state: &AppState, epoch: u64) -> Option<String> {
    if !available(state, epoch) {
        return None;
    }
    let mut token = state
        .home_generation
        .0
        .lock()
        .unwrap_or_else(|err| err.into_inner());
    if !available(state, epoch) {
        return None;
    }
    if token
        .as_ref()
        .is_none_or(|(generation, _)| *generation != epoch)
    {
        *token = Some((epoch, super::generate_token().ok()?));
    }
    available(state, epoch).then(|| token.as_ref().unwrap().1.clone())
}

/// Validate a conditional request before reading cached content or starting any build.
/// The caller must already have passed local authorization.
pub(super) fn requested_generation(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Option<GenerationPermit>, ApiError> {
    if !headers.contains_key(GENERATION_HEADER) {
        if headers.contains_key(PROTOCOL_HEADER) {
            return Err(conflict());
        }
        return Ok(None);
    }
    if !super::bearer_authorized(&state.bearer_token, headers) {
        return Err(ApiError::forbidden("The audio-matching credential permits health, search, stream resolution and audio only"));
    }
    if headers.contains_key(PROTOCOL_HEADER)
        && protocol_requested(headers) != Some(CONDITIONAL_PROTOCOL_VERSION)
    {
        return Err(conflict());
    }
    let candidate = one_header(headers, GENERATION_HEADER)
        .filter(|token| valid_generation_token(token))
        .ok_or_else(conflict)?;
    let epoch = state.auth_generation.load(Ordering::Acquire);
    let token = state
        .home_generation
        .0
        .lock()
        .unwrap_or_else(|err| err.into_inner());
    if !available(state, epoch)
        || !token
            .as_ref()
            .is_some_and(|(generation, issued)| *generation == epoch && issued == candidate)
    {
        return Err(conflict());
    }
    Ok(Some(GenerationPermit {
        epoch,
        token: candidate.to_owned(),
    }))
}

fn echo_generation(response: &mut Response, permit: &GenerationPermit) {
    response.headers_mut().insert(
        GENERATION_HEADER,
        HeaderValue::from_str(&permit.token).expect("validated generation header"),
    );
}

pub(super) struct DeferredHomeTracks {
    pub(super) shelf_id: &'static str,
    pub(super) items: Vec<TrackItem>,
}

pub(super) struct PreparedHome {
    pub(super) feed: PluginHomeFeed,
    pub(super) deferred: Vec<DeferredHomeTracks>,
    pub(super) budget: HomeEnrichmentBudget,
    /// A complete display snapshot can contain partial upstream data; do not retain failed-source snapshots.
    pub(super) cacheable: bool,
}

fn enrich_existing_rows(items: &mut [PluginSearchItem], rows: Vec<PluginTrack>) {
    if items.len() != rows.len() {
        return;
    }
    for (item, row) in items.iter_mut().zip(rows) {
        let PluginSearchItem::Track(base) = item else {
            continue;
        };
        if base.remote_id == row.remote_id {
            // Keep the existing occurrence, identity and non-display stream metadata.
            base.title = row.title;
            base.artists = row.artists;
            base.album = row.album;
            base.duration_ms = row.duration_ms;
            base.artwork_url = row.artwork_url;
        }
    }
}

impl PreparedHome {
    pub(super) fn from_sources(
        feed: PluginHomeFeed,
        deferred: Vec<DeferredHomeTracks>,
        budget: HomeEnrichmentBudget,
        failure: Option<ApiError>,
    ) -> Result<Self, ApiError> {
        let cacheable = failure.is_none() && !feed.shelves.is_empty();
        if feed.shelves.is_empty() {
            if let Some(error) = failure {
                return Err(error);
            }
        }
        Ok(Self {
            feed,
            deferred,
            budget,
            cacheable,
        })
    }

    async fn complete(
        mut self,
        state: &Arc<AppState>,
        generation: u64,
    ) -> io::Result<PluginHomeFeed> {
        for pending in self.deferred {
            ensure_guest(state, generation)?;
            let Some(shelf) = self
                .feed
                .shelves
                .iter_mut()
                .find(|shelf| shelf.id == pending.shelf_id)
            else {
                continue;
            };
            let rows = home_track_rows(state, pending.items, self.budget).await;
            enrich_existing_rows(&mut shelf.items, rows);
        }
        ensure_guest(state, generation)?;
        Ok(self.feed)
    }
}

fn ensure_guest(state: &AppState, generation: u64) -> io::Result<()> {
    if !state.stable_guest_current(generation) {
        Err(io::Error::other(
            "Home progress requires the same guest session",
        ))
    } else {
        Ok(())
    }
}

/// The same guest-session gate used by streaming Home, exposed only to management health.
pub(super) fn available(state: &AppState, generation: u64) -> bool {
    state.home_progress_enabled && ensure_guest(state, generation).is_ok()
}

fn read_completed(state: &AppState, generation: u64) -> Option<PluginHomeFeed> {
    let mut cache = state
        .home_progress_cache
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    // A late caller must not evict a newer guest's completed snapshot.
    ensure_guest(state, generation).ok()?;
    if let Some((epoch, record)) = cache.as_ref() {
        if *epoch == generation && record.at.elapsed() <= HOME_CACHE_TTL {
            return Some(record.feed.clone());
        }
    }
    *cache = None;
    None
}

#[derive(Serialize)]
struct Record<'a> {
    phase: &'static str,
    feed: &'a PluginHomeFeed,
}

#[derive(Default)]
struct LimitedRecord(Vec<u8>);
impl Write for LimitedRecord {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_RECORD_BYTES - 1 - self.0.len() {
            return Err(io::Error::other(
                "Home progress record exceeds its size limit",
            ));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn encode(phase: &'static str, feed: &PluginHomeFeed) -> io::Result<Bytes> {
    if feed.shelves.len() > MAX_SHELVES
        || feed
            .shelves
            .iter()
            .map(|shelf| shelf.items.len())
            .sum::<usize>()
            > MAX_ROWS
    {
        return Err(io::Error::other(
            "Home progress layout exceeds its row limit",
        ));
    }
    let mut output = LimitedRecord::default();
    serde_json::to_writer(&mut output, &Record { phase, feed })?;
    output.0.push(b'\n');
    Ok(Bytes::from(output.0))
}

fn error(status: StatusCode, code: &'static str) -> ApiError {
    ApiError {
        status,
        message: code.into(),
        code: if status == StatusCode::NOT_FOUND {
            crate::api_error::ApiErrorCode::NotFound
        } else {
            crate::api_error::ApiErrorCode::InvalidRequest
        },
        retry_after_ms: None,
    }
}

fn response(body: Body) -> Response {
    Response::builder()
        .header(header::CONTENT_TYPE, "application/x-ndjson")
        .header(header::CACHE_CONTROL, "no-store")
        .body(body)
        .expect("static Home progress response headers")
}

fn finished_response(
    state: Arc<AppState>,
    generation: u64,
    prepared: PreparedHome,
    cache_finished: bool,
) -> Result<Response, ApiError> {
    let cache_finished = cache_finished && prepared.cacheable;
    let complete = prepared.deferred.is_empty();
    let phase = if complete { "complete" } else { "preview" };
    let first = encode(phase, &prepared.feed)
        .map_err(|_| error(StatusCode::UNPROCESSABLE_ENTITY, "homeProgressTooLarge"))?;
    ensure_guest(&state, generation)
        .map_err(|_| error(StatusCode::CONFLICT, "homeProgressGuestOnly"))?;
    let (initial, preview) = if complete {
        (Some(first), None)
    } else {
        (None, Some(first))
    };
    let guard = Arc::clone(&state);
    let head = stream::iter(preview).map(move |record| -> io::Result<Bytes> {
        ensure_guest(&guard, generation)?;
        Ok(record)
    });
    // No spawned work: dropping the response body drops pending enrichment.
    let tail = stream::once(async move {
        let feed = prepared.complete(&state, generation).await?;
        let record = match initial {
            Some(done) => done,
            None => encode("complete", &feed)?,
        };
        ensure_guest(&state, generation)?;
        if cache_finished {
            let mut cache = state
                .home_progress_cache
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            ensure_guest(&state, generation)?;
            *cache = Some((
                generation,
                CachedHome {
                    feed,
                    at: Instant::now(),
                },
            ));
        }
        Ok::<_, io::Error>(record)
    });
    Ok(response(Body::from_stream(head.chain(tail))))
}

pub(super) async fn handle(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    handle_with(state, headers, |state| build_home(state, true)).await
}

async fn handle_with<F>(
    state: Arc<AppState>,
    headers: HeaderMap,
    build: impl FnOnce(Arc<AppState>) -> F,
) -> Result<Response, ApiError>
where
    F: Future<Output = Result<PreparedHome, ApiError>>,
{
    check_auth(&state, &headers)?;
    let permit = requested_generation(&state, &headers)?;
    if !state.home_progress_enabled {
        return Err(error(StatusCode::NOT_FOUND, "homeProgressUnavailable"));
    }
    let generation = permit.as_ref().map_or_else(
        || state.auth_generation.load(Ordering::Acquire),
        |permit| permit.epoch,
    );
    let active_guest = || {
        ensure_guest(&state, generation)
            .map_err(|_| error(StatusCode::CONFLICT, "homeProgressGuestOnly"))
    };
    active_guest()?;
    let mut response = if let Some(feed) = read_completed(&state, generation) {
        let prepared = PreparedHome {
            feed,
            deferred: Vec::new(),
            budget: HomeEnrichmentBudget::new(Duration::ZERO),
            cacheable: true,
        };
        finished_response(Arc::clone(&state), generation, prepared, false)?
    } else {
        let result = build(Arc::clone(&state)).await;
        active_guest()?;
        // Preserve actionable source errors, particularly a typed 429 and retry delay.
        let prepared = result?;
        finished_response(Arc::clone(&state), generation, prepared, true)?
    };
    if let Some(permit) = &permit {
        active_guest()?;
        echo_generation(&mut response, permit);
    }
    Ok(response)
}

/// Classic JSON fallback bound to the previously negotiated guest epoch. It
/// never touches the account-mode Home path, even if the account changes.
pub(super) async fn conditional_classic(
    state: Arc<AppState>,
    permit: GenerationPermit,
) -> Result<Response, ApiError> {
    conditional_classic_with(state, permit, |state| build_home(state, true)).await
}

async fn conditional_classic_with<F>(
    state: Arc<AppState>,
    permit: GenerationPermit,
    build: impl FnOnce(Arc<AppState>) -> F,
) -> Result<Response, ApiError>
where
    F: Future<Output = Result<PreparedHome, ApiError>>,
{
    let epoch = permit.epoch;
    ensure_guest(&state, epoch).map_err(|_| conflict())?;
    let (feed, cacheable) = if let Some(feed) = read_completed(&state, epoch) {
        (feed, false)
    } else {
        let result = build(Arc::clone(&state)).await;
        ensure_guest(&state, epoch).map_err(|_| conflict())?;
        let prepared = result?;
        let cacheable = prepared.cacheable;
        let feed = prepared
            .complete(&state, epoch)
            .await
            .map_err(|_| conflict())?;
        (feed, cacheable)
    };
    let encoded = serde_json::to_vec(&feed).map_err(ApiError::bad_gateway)?;
    ensure_guest(&state, epoch).map_err(|_| conflict())?;
    let body = stream::once(async move {
        ensure_guest(&state, epoch)?;
        if cacheable {
            let mut cache = state
                .home_progress_cache
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            ensure_guest(&state, epoch)?;
            *cache = Some((
                epoch,
                CachedHome {
                    feed,
                    at: Instant::now(),
                },
            ));
        }
        Ok::<_, io::Error>(Bytes::from(encoded))
    });
    let mut response = Response::builder()
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::from_stream(body))
        .expect("static conditional Home response headers");
    echo_generation(&mut response, &permit);
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PluginHomeShelf;

    fn track(id: &str, title: &str, duration_ms: u64) -> PluginTrack {
        PluginTrack {
            remote_id: id.into(),
            title: title.into(),
            artists: vec!["Artist".into()],
            album: String::new(),
            duration_ms,
            artwork_url: None,
            mime_type: None,
            bitrate: None,
            lossless: Some(false),
        }
    }

    fn fixture() -> PluginHomeFeed {
        PluginHomeFeed {
            shelves: vec![
                PluginHomeShelf {
                    id: "native".into(),
                    title: "Native".into(),
                    subtitle: "Existing order".into(),
                    items: vec![PluginSearchItem::Track(track("keep", "Original", 0))],
                    library: false,
                },
                PluginHomeShelf {
                    id: "charts-top".into(),
                    title: "Chart".into(),
                    subtitle: String::new(),
                    items: vec![
                        PluginSearchItem::Track(track("same", "First", 0)),
                        PluginSearchItem::Track(track("same", "Second", 0)),
                    ],
                    library: false,
                },
            ],
        }
    }

    fn pending() -> PreparedHome {
        PreparedHome {
            feed: fixture(),
            deferred: vec![DeferredHomeTracks {
                shelf_id: "charts-top",
                items: Vec::new(),
            }],
            budget: HomeEnrichmentBudget::new(Duration::ZERO),
            cacheable: true,
        }
    }

    fn state(enable: bool) -> Arc<AppState> {
        let dir = std::env::temp_dir().join(format!(
            "ciacco-prog-nav-{}-{}",
            std::process::id(),
            crate::PAGE_CHAIN_REVISION.fetch_add(1, Ordering::Relaxed),
        ));
        let mut state = crate::tests::test_app_state(reqwest::Client::new(), dir);
        Arc::get_mut(&mut state).unwrap().home_progress_enabled = enable;
        state
    }

    fn auth() -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(header::AUTHORIZATION, "Bearer test-token".parse().unwrap());
        headers
    }

    fn conditional_auth(token: &str) -> HeaderMap {
        let mut headers = auth();
        headers.insert(GENERATION_HEADER, HeaderValue::from_str(token).unwrap());
        headers
    }

    #[tokio::test]
    async fn opaque_generation_is_epoch_scoped_and_malformed_requests_fail_before_build() {
        let state = state(true);
        let token = generation_token(&state, 0).unwrap();
        assert!(valid_generation_token(&token));
        assert_eq!(generation_token(&state, 0).as_deref(), Some(token.as_str()));
        assert!(requested_generation(&state, &auth()).unwrap().is_none());
        let permit = requested_generation(&state, &conditional_auth(&token))
            .unwrap()
            .unwrap();
        assert_eq!(permit.epoch, 0);
        for invalid in ["short".to_owned(), "A".repeat(64), "z".repeat(64)] {
            let error = handle_with(state.clone(), conditional_auth(&invalid), |_| async {
                panic!("malformed generation must not build Home")
            })
            .await
            .err()
            .unwrap();
            assert_eq!(error.status, StatusCode::CONFLICT);
        }
        let mut duplicate = conditional_auth(&token);
        duplicate.append(GENERATION_HEADER, HeaderValue::from_str(&token).unwrap());
        assert_eq!(
            requested_generation(&state, &duplicate)
                .err()
                .unwrap()
                .status,
            StatusCode::CONFLICT
        );
        let mut missing = auth();
        missing.insert(PROTOCOL_HEADER, HeaderValue::from_static("2"));
        assert_eq!(
            requested_generation(&state, &missing).err().unwrap().status,
            StatusCode::CONFLICT
        );

        // Same observable guest state, but the account epoch changed twice.
        state.auth_generation.fetch_add(2, Ordering::AcqRel);
        let error = handle_with(state.clone(), conditional_auth(&token), |_| async {
            panic!("stale generation must not build Home")
        })
        .await
        .err()
        .unwrap();
        assert_eq!(error.status, StatusCode::CONFLICT);
        let replacement = generation_token(&state, 2).unwrap();
        assert_ne!(replacement, token);
        let other_process = self::state(true);
        assert_eq!(
            requested_generation(&other_process, &conditional_auth(&replacement))
                .err()
                .unwrap()
                .status,
            StatusCode::CONFLICT
        );
        assert_ne!(generation_token(&other_process, 0).unwrap(), replacement);
    }

    #[tokio::test]
    async fn generation_is_echoed_on_progress_and_classic_but_checks_emission_and_build() {
        let state = state(true);
        let token = generation_token(&state, 0).unwrap();
        let progress = handle_with(state.clone(), conditional_auth(&token), |_| async {
            Ok(pending())
        })
        .await
        .unwrap();
        assert_eq!(progress.headers()[GENERATION_HEADER], token.as_str());
        let mut body = progress.into_body().into_data_stream();
        assert!(body.next().await.unwrap().is_ok());
        state.auth_generation.fetch_add(1, Ordering::AcqRel);
        assert!(body.next().await.unwrap().is_err());
        assert!(read_completed(&state, 1).is_none());

        let token = generation_token(&state, 1).unwrap();
        let permit = requested_generation(&state, &conditional_auth(&token))
            .unwrap()
            .unwrap();
        let classic = conditional_classic_with(state.clone(), permit, |_| async { Ok(pending()) })
            .await
            .unwrap();
        assert_eq!(classic.headers()[GENERATION_HEADER], token.as_str());
        assert_eq!(classic.headers()[header::CACHE_CONTROL], "no-store");
        assert_eq!(classic.headers()[header::CONTENT_TYPE], "application/json");
        let bytes = axum::body::to_bytes(classic.into_body(), MAX_RECORD_BYTES)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
            serde_json::to_value(fixture()).unwrap()
        );
        assert!(read_completed(&state, 1).is_some());

        // Cached response checked again when actually emitted, not just prepared.
        let permit = requested_generation(&state, &conditional_auth(&token))
            .unwrap()
            .unwrap();
        let classic = conditional_classic_with(state.clone(), permit, |_| async {
            panic!("warm conditional cache must not build")
        })
        .await
        .unwrap();
        state.auth_generation.fetch_add(1, Ordering::AcqRel);
        assert!(axum::body::to_bytes(classic.into_body(), MAX_RECORD_BYTES)
            .await
            .is_err());
        let token = generation_token(&state, 2).unwrap();
        let permit = requested_generation(&state, &conditional_auth(&token))
            .unwrap()
            .unwrap();
        let result = conditional_classic_with(state.clone(), permit, |state| async move {
            state.auth_generation.fetch_add(1, Ordering::AcqRel);
            Ok(pending())
        })
        .await;
        assert_eq!(result.err().unwrap().status, StatusCode::CONFLICT);
    }

    #[tokio::test]
    async fn neutral_fixture_matches_ndjson_records_and_home_route_errors() {
        use axum::response::IntoResponse;

        let contract: serde_json::Value =
            serde_json::from_str(include_str!("../fixtures/bridge-v1-contract.json")).unwrap();
        let home = &contract["homeProgress"];
        let mut original = track("Track_A", "Original", 1000);
        original.artists = vec!["Synthetic Artist".into()];
        let preview = PluginHomeFeed {
            shelves: vec![PluginHomeShelf {
                id: "synthetic".into(),
                title: "Synthetic".into(),
                subtitle: String::new(),
                items: vec![PluginSearchItem::Track(original.clone())],
                library: false,
            }],
        };
        let mut complete = preview.clone();
        original.title = "Enriched".into();
        original.duration_ms = 2000;
        enrich_existing_rows(&mut complete.shelves[0].items, vec![original]);
        let encoded_preview = encode("preview", &preview).unwrap();
        let encoded_complete = encode("complete", &complete).unwrap();
        for (phase, bytes) in [
            ("preview", &encoded_preview),
            ("complete", &encoded_complete),
        ] {
            assert_eq!(bytes.last(), Some(&b'\n'));
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(bytes).unwrap(),
                home["records"][phase]
            );
        }
        let output = response(Body::from_stream(stream::iter([
            Ok::<_, io::Error>(encoded_preview),
            Ok(encoded_complete),
        ])));
        assert_eq!(
            output.headers()[header::CONTENT_TYPE],
            home["contentType"].as_str().unwrap()
        );
        assert_eq!(
            output.headers()[header::CACHE_CONTROL],
            home["cacheControl"].as_str().unwrap()
        );

        let disabled = handle(State(state(false)), auth()).await.err().unwrap();
        let pending = state(true);
        pending.auth.lock().unwrap().state = "pending".into();
        let conflict = handle(State(pending), auth()).await.err().unwrap();
        let state = state(true);
        let mut large = self::pending();
        large.feed.shelves[0].title = "x".repeat(MAX_RECORD_BYTES);
        let too_large = finished_response(state, 0, large, true).err().unwrap();
        for (name, error) in [
            ("progress-disabled", disabled),
            ("progress-session-conflict", conflict),
            ("progress-record-too-large", too_large),
        ] {
            let entry = contract["errorResponses"]
                .as_array()
                .unwrap()
                .iter()
                .find(|entry| entry["name"] == name)
                .unwrap();
            let response = error.into_response();
            assert_eq!(
                u64::from(response.status().as_u16()),
                entry["status"].as_u64().unwrap()
            );
            let bytes = axum::body::to_bytes(response.into_body(), 4096)
                .await
                .unwrap();
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
                entry["body"]
            );
        }
    }

    #[test]
    fn updates_track_occurrences_only_when_identity_matches() {
        let mut feed = fixture();
        let row = &mut feed.shelves[1].items;
        let mut match_id = track("same", "Details", 2000);
        match_id.lossless = Some(true);
        enrich_existing_rows(row, vec![match_id, track("changed", "Unrelated", 8000)]);
        let data: serde_json::Value = serde_json::to_value(&feed).unwrap();
        assert_eq!(data["shelves"][0]["id"], "native");
        assert_eq!(data["shelves"][1]["id"], "charts-top");
        let items = data["shelves"][1]["items"].as_array().unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0]["remoteId"], "same");
        assert_eq!(items[0]["title"], "Details");
        assert_eq!(items[0]["durationMs"], 2000);
        assert_eq!(items[0]["lossless"], false);
        assert_eq!(items[1]["remoteId"], "same");
        assert_eq!(items[1]["title"], "Second");
        assert_eq!(items[1]["durationMs"], 0);
    }

    #[test]
    fn records_reject_size_and_layout_overflow_without_truncation() {
        let mut too_large = fixture();
        too_large.shelves[0].title = "x".repeat(MAX_RECORD_BYTES);
        assert!(encode("complete", &too_large).is_err());
        let mut too_many = fixture();
        let item = too_many.shelves[0].items[0].clone();
        too_many.shelves[0].items = vec![item; MAX_ROWS + 1];
        assert!(encode("preview", &too_many).is_err());
        let valid = encode("preview", &fixture()).unwrap();
        assert_eq!(valid.last(), Some(&b'\n'));
        assert_eq!(valid.iter().filter(|&&b| b == b'\n').count(), 1);
    }

    #[tokio::test]
    async fn only_enabled_guest_route_can_receive_progress() {
        let check = |problem: Option<ApiError>, status| {
            assert_eq!(problem.expect("must reject").status, status)
        };
        check(
            handle(State(state(false)), auth()).await.err(),
            StatusCode::NOT_FOUND,
        );
        let enabled = state(true);
        check(
            handle(State(Arc::clone(&enabled)), HeaderMap::new())
                .await
                .err(),
            StatusCode::UNAUTHORIZED,
        );
        enabled.has_oauth.store(true, Ordering::Release);
        check(
            handle(State(enabled), auth()).await.err(),
            StatusCode::CONFLICT,
        );
    }

    #[tokio::test]
    async fn guest_cache_is_final_only_and_generation_scoped() {
        let state = state(true);
        let initial = finished_response(Arc::clone(&state), 0, pending(), true)
            .ok()
            .unwrap();
        let mut body = initial.into_body().into_data_stream();
        let preview: serde_json::Value =
            serde_json::from_slice(&body.next().await.unwrap().unwrap()).unwrap();
        assert_eq!(preview["phase"], "preview");
        assert!(read_completed(&state, 0).is_none());
        let complete: serde_json::Value =
            serde_json::from_slice(&body.next().await.unwrap().unwrap()).unwrap();
        assert_eq!(complete["phase"], "complete");
        assert_eq!(complete["feed"], preview["feed"]);
        assert!(body.next().await.is_none());
        assert!(read_completed(&state, 0).is_some());
        assert!(read_completed(&state, 1).is_none());
        let warm = handle(State(state), auth()).await.ok().unwrap();
        assert_eq!(warm.headers()[header::CONTENT_TYPE], "application/x-ndjson");
        let mut body = warm.into_body().into_data_stream();
        let record: serde_json::Value =
            serde_json::from_slice(&body.next().await.unwrap().unwrap()).unwrap();
        assert_eq!(record, complete);
        assert!(body.next().await.is_none());
    }

    #[tokio::test]
    async fn changes_after_preview_abort_and_do_not_cache() {
        let state = state(true);
        let mut body = finished_response(Arc::clone(&state), 0, pending(), true)
            .ok()
            .unwrap()
            .into_body()
            .into_data_stream();
        assert!(body.next().await.unwrap().is_ok());
        state.auth_generation.fetch_add(1, Ordering::SeqCst);
        assert!(body.next().await.unwrap().is_err());
        assert!(read_completed(&state, 0).is_none());
        assert!(read_completed(&state, 1).is_none());
    }

    #[tokio::test]
    async fn typed_source_errors_keep_status_code_and_retry_delay() {
        use axum::response::IntoResponse;

        let error = handle_with(state(true), auth(), |_| async {
            Err(ApiError::rate_limited(1501))
        })
        .await
        .err()
        .unwrap();
        let response = error.into_response();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(response.headers()[header::RETRY_AFTER], "2");
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["code"], "rateLimited");
        assert_eq!(json["retryAfterMs"], 1501);
    }

    #[tokio::test]
    async fn partial_source_data_completes_the_display_without_becoming_cached() {
        let state = state(true);
        let unavailable = ApiError::rate_limited(6000);
        let empty = || PluginHomeFeed {
            shelves: Vec::new(),
        };
        let error = PreparedHome::from_sources(
            empty(),
            Vec::new(),
            HomeEnrichmentBudget::new(Duration::ZERO),
            Some(unavailable.clone()),
        )
        .err()
        .unwrap();
        assert_eq!(error, unavailable);
        let genuinely_empty = PreparedHome::from_sources(
            empty(),
            Vec::new(),
            HomeEnrichmentBudget::new(Duration::ZERO),
            None,
        )
        .unwrap();
        assert!(!genuinely_empty.cacheable);
        let partial = PreparedHome::from_sources(
            fixture(),
            Vec::new(),
            HomeEnrichmentBudget::new(Duration::ZERO),
            Some(unavailable),
        )
        .unwrap();
        assert!(!partial.cacheable);
        let mut body = finished_response(Arc::clone(&state), 0, partial, true)
            .unwrap()
            .into_body()
            .into_data_stream();
        let record: serde_json::Value =
            serde_json::from_slice(&body.next().await.unwrap().unwrap()).unwrap();
        assert_eq!(record["phase"], "complete");
        assert_eq!(record["feed"], serde_json::to_value(fixture()).unwrap());
        assert!(body.next().await.is_none());
        assert!(read_completed(&state, 0).is_none());
    }

    #[tokio::test]
    async fn dropped_preview_and_cancelled_generation_never_cache_partial_data() {
        let state = state(true);
        let mut body = finished_response(Arc::clone(&state), 0, pending(), true)
            .unwrap()
            .into_body()
            .into_data_stream();
        assert!(body.next().await.unwrap().is_ok());
        drop(body);
        assert!(read_completed(&state, 0).is_none());

        let result = handle_with(Arc::clone(&state), auth(), |state| async move {
            state.auth_generation.fetch_add(1, Ordering::AcqRel);
            Ok(pending())
        })
        .await;
        assert_eq!(result.err().unwrap().status, StatusCode::CONFLICT);
        assert!(read_completed(&state, 1).is_none());
    }

    #[tokio::test]
    async fn expired_cache_is_evicted_without_a_stale_caller_evicting_new_epoch() {
        let state = state(true);
        state.auth_generation.store(1, Ordering::Release);
        *state.home_progress_cache.lock().unwrap() = Some((
            1,
            CachedHome {
                feed: fixture(),
                at: Instant::now(),
            },
        ));
        assert!(read_completed(&state, 0).is_none());
        assert!(read_completed(&state, 1).is_some());
        state
            .home_progress_cache
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .1
            .at = Instant::now() - HOME_CACHE_TTL - Duration::from_secs(1);
        assert!(read_completed(&state, 1).is_none());
        assert!(state.home_progress_cache.lock().unwrap().is_none());
    }
}
