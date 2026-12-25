//! External YouTube Music sidecar for Ciacco v5 (HTTP plugin runtime).

mod api_error;
mod caller_auth;
mod credential;
mod home_budget;
mod home_progress;
mod pagination;
mod persistent_cache;
mod public_cache;

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::io::SeekFrom;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::body::{Body, Bytes};
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::stream;
use futures_util::StreamExt;
use rustypipe::client::{ClientType, RustyPipe};
use rustypipe::model::paginator::{ContinuationEndpoint, Paginator};
use rustypipe::model::traits::FromYtItem;
use rustypipe::model::{
    AlbumItem, ArtistItem, AudioFormat, MusicAlbum, MusicArtist, MusicPlaylist, MusicPlaylistItem,
    Thumbnail, TrackItem, VideoItem, VideoPlayer,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::{Mutex as AsyncMutex, RwLock as AsyncRwLock};
use tokio_util::io::ReaderStream;

use home_budget::HomeEnrichmentBudget;
use home_progress::{DeferredHomeTracks, PreparedHome};
use public_cache::{Flights, PublicResponses};

const VERSION: &str = env!("CARGO_PKG_VERSION");
const PLUGIN_ID: &str = "yt-music";
const MANIFEST_ORIGIN: &str = "http://127.0.0.1:47910";
const MAX_SEARCH_QUERY_CHARS: usize = 256;
const MAX_PAGE: u32 = 50;
const ARTIST_TRACKS_CACHE_TTL: Duration = Duration::from_secs(90);
const ARTIST_TRACKS_CACHE_CAP: usize = 32;
const LYRICS_CACHE_TTL: Duration = Duration::from_secs(5 * 60);
const LYRICS_CACHE_CAP: usize = 64;
const LYRICS_CACHE_MAX_TEXT_BYTES: usize = 64 * 1024;
const ARTIST_TRACKS_TIME_BUDGET: Duration = Duration::from_secs(8);
const MAX_PLAYLIST_PAGES: usize = 200;
const PLAYLIST_TIME_BUDGET: Duration = Duration::from_secs(10);
const AUDIO_CHUNK_BYTES: u64 = 256 * 1024;
const AUDIO_PREFIX_CACHE_BYTES: usize = 8 * 1024 * 1024;
const AUDIO_FULL_BODY_MAX_BYTES: u64 = 1024 * 1024;
const AUDIO_TRACK_CACHE_CAP: usize = 8;
const AUDIO_RANGE_CONCURRENCY: usize = 4;
const AUDIO_RESOLUTION_BACKOFF: Duration = Duration::from_secs(2);
const AUDIO_WARMUP_TIMEOUT: Duration = Duration::from_secs(6);
const PREFERRED_AUDIO_ITAG: u32 = 251;
const FALLBACK_AUDIO_ITAG: u32 = 140;
const PAGE_CACHE_CAP: usize = 256;
const PAGE_CACHE_TTL: Duration = Duration::from_secs(15 * 60);
const SEARCH_CACHE_CAP: usize = 256;
const SEARCH_CACHE_TTL: Duration = Duration::from_secs(5 * 60);
const SEARCH_FALLBACK_TTL: Duration = Duration::from_secs(10);
const HOME_CACHE_TTL: Duration = Duration::from_secs(90);
const ARTWORK_URL_CAP: usize = 1024;
const ARTWORK_MEMORY_CAP: usize = 128;
const ARTWORK_MEMORY_BYTES: usize = 32 * 1024 * 1024;
const ARTWORK_CACHE_TTL: Duration = Duration::from_secs(7 * 24 * 60 * 60);
const ARTWORK_MAX_BYTES: usize = 8 * 1024 * 1024;
const ARTWORK_FETCH_TIMEOUT: Duration = Duration::from_secs(12);
const ARTWORK_CACHE_VERSION: &str = "2";
const ARTWORK_ALLOWED_HOSTS: &[&str] = &[
    "yt3.googleusercontent.com",
    "yt4.googleusercontent.com",
    "lh3.googleusercontent.com",
    "yt3.ggpht.com",
    "yt4.ggpht.com",
    "i.ytimg.com",
    "img.youtube.com",
];
const YTDLP_RESOLVE_TIMEOUT: Duration = Duration::from_secs(20);
const MUSIC_HOME_PAGE_URL: &str = "https://music.youtube.com/";
const VISIONOS_PLAYER_URL: &str = "https://www.youtube.com/youtubei/v1/player?prettyPrint=false";
const VISIONOS_CLIENT_NAME: &str = "VISIONOS";
const VISIONOS_CLIENT_VERSION: &str = "1.02";
const VISIONOS_CLIENT_HEADER_NAME: &str = "101";
const VISIONOS_CLIENT_HEADER_VERSION: &str = "1.02";
const NAVIGATION_USER_AGENT: &str =
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";
const VISIONOS_USER_AGENT: &str =
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 15_7_3) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/26.0 Safari/605.1.15";
const VISIONOS_VISITOR_TTL: Duration = Duration::from_secs(6 * 60 * 60);
const VISIONOS_PLAYER_TIMEOUT: Duration = Duration::from_secs(8);
const TRACK_DETAILS_TIMEOUT: Duration = Duration::from_secs(6);
const TRACK_DETAILS_CACHE_CAP: usize = 512;
const TRACK_DETAILS_TTL: Duration = Duration::from_secs(30 * 60);
const TRACK_DETAILS_NEGATIVE_TTL: Duration = Duration::from_secs(30);
const TRACK_DETAILS_CONCURRENCY: usize = 6;
const SEARCH_BACKGROUND_CAP: usize = 4;
const SEARCH_ENRICH_BUDGET: Duration = Duration::from_millis(180);
// Optional per-track metadata must never postpone the entire detail response.
const DETAIL_ENRICH_BUDGET: Duration = Duration::from_millis(180);
const LIBRARY_SHELF_LIMIT: usize = 100;
const LIBRARY_SHELF_BUDGET: Duration = Duration::from_millis(1200);
const HOME_RADIO_LIMIT: usize = 24;
const HOME_RADIO_TIMEOUT: Duration = Duration::from_secs(4);
const HOME_ENRICHMENT_BUDGET: Duration = Duration::from_millis(700);
const MUSIC_HOME_URL: &str = "https://music.youtube.com/youtubei/v1/browse?prettyPrint=false";
const WEB_REMIX_CLIENT_VERSION: &str = "1.20241216.01.00";
const MUSIC_HOME_TIMEOUT: Duration = Duration::from_secs(6);
const MUSIC_HOME_MAX_SHELVES: usize = 6;
const MUSIC_HOME_MAX_ITEMS: usize = 24;

struct AppState {
    rp: RustyPipe,
    bearer_token: String,
    consumer_token: Mutex<Option<String>>,
    has_cookie: AtomicBool,
    has_oauth: AtomicBool,
    auth_generation: AtomicU64,
    home_generation: home_progress::GenerationToken,
    auth: Mutex<AuthRuntime>,
    yt_dlp_bin: Option<PathBuf>,
    http: reqwest::Client,
    cache_dir: PathBuf,
    bind_addr: SocketAddr,
    audio_tracks: Mutex<HashMap<String, CachedAudioTrack>>,
    audio_warmup_slot: tokio::sync::Semaphore,
    #[cfg(test)]
    fixture_audio_resolver_attempts: Option<AtomicU64>,
    page_cache: Mutex<HashMap<String, PageChain>>,
    public_artist_tracks: PublicResponses<CachedArtistTracks>,
    public_lyrics: PublicResponses<Value>,
    public_disk: persistent_cache::PublicDisk,
    search_cache: Mutex<HashMap<String, CachedSearch>>,
    home_cache: Mutex<Option<(u64, CachedHome)>>,
    home_progress_enabled: bool,
    home_progress_cache: Mutex<Option<(u64, CachedHome)>>,
    artwork_urls: Mutex<HashMap<String, String>>,
    artwork_memory: Mutex<HashMap<String, CachedArtwork>>,
    artwork_locks: Flights,
    visitor: AsyncMutex<Option<CachedVisitor>>,
    track_details_cache: Mutex<HashMap<String, CachedTrackDetails>>,
    track_details_flights: Flights,
    track_details_slots: tokio::sync::Semaphore,
    search_background_slots: Arc<tokio::sync::Semaphore>,
}

struct AuthRuntime {
    state: String,
    verification_url: Option<String>,
    user_code: Option<String>,
    expires_in: Option<u32>,
    error: Option<String>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl AuthRuntime {
    fn idle() -> Self {
        Self {
            state: "idle".to_string(),
            verification_url: None,
            user_code: None,
            expires_in: None,
            error: None,
            task: None,
        }
    }

    fn connected() -> Self {
        Self {
            state: "connected".to_string(),
            ..Self::idle()
        }
    }

    fn stable_guest(&self) -> bool {
        self.state == "idle"
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct AuthStatus {
    authenticated: bool,
    library_import_available: bool,
    method: Option<String>,
    state: String,
    verification_url: Option<String>,
    user_code: Option<String>,
    expires_in: Option<u32>,
    error: Option<String>,
}

impl AppState {
    fn has_cookie(&self) -> bool {
        self.has_cookie.load(Ordering::Acquire)
    }

    fn has_session(&self) -> bool {
        self.has_cookie() || self.has_oauth.load(Ordering::Acquire)
    }

    fn stable_guest_current(&self, generation: u64) -> bool {
        let runtime = self
            .auth
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        runtime.stable_guest()
            && !self.has_session()
            && self.auth_generation.load(Ordering::Acquire) == generation
    }

    fn auth_status(&self) -> AuthStatus {
        let runtime = self
            .auth
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let oauth = self.has_oauth.load(Ordering::Acquire);
        let cookie = self.has_cookie();
        let authenticated = oauth || cookie;
        AuthStatus {
            authenticated,
            library_import_available: cookie,
            method: if oauth {
                Some("oauth".to_string())
            } else if cookie {
                Some("cookies".to_string())
            } else {
                None
            },
            state: if authenticated {
                "connected".to_string()
            } else {
                runtime.state.clone()
            },
            verification_url: if authenticated {
                None
            } else {
                runtime.verification_url.clone()
            },
            user_code: if authenticated {
                None
            } else {
                runtime.user_code.clone()
            },
            expires_in: if authenticated {
                None
            } else {
                runtime.expires_in
            },
            error: if authenticated {
                None
            } else {
                runtime.error.clone()
            },
        }
    }
}

/// Invalidate the old epoch before clearing credentials, and keep the new
/// guest epoch unavailable until logout and local cleanup have settled. An
/// interrupted logout is explicitly failed, not stuck "logging out" nor idle.
struct LogoutTransition<'a> {
    state: &'a AppState,
    epoch: u64,
    settled: bool,
}

impl<'a> LogoutTransition<'a> {
    fn begin(state: &'a AppState) -> Result<Self, ApiError> {
        let mut runtime = state.auth.lock().unwrap_or_else(|err| err.into_inner());
        if runtime.state == "loggingOut" {
            return Err(ApiError::auth_unavailable());
        }
        if let Some(task) = runtime.task.take() {
            task.abort();
        }
        let epoch = state.auth_generation.fetch_add(1, Ordering::SeqCst) + 1;
        *runtime = AuthRuntime {
            state: "loggingOut".into(),
            ..AuthRuntime::idle()
        };
        state.has_oauth.store(false, Ordering::Release);
        state.has_cookie.store(false, Ordering::Release);
        drop(runtime);
        clear_personalized_caches(state);
        Ok(Self {
            state,
            epoch,
            settled: false,
        })
    }

    fn settle(&mut self, success: bool) {
        // Keep the gate closed until cleanup finishes; never hold the auth
        // lock while acquiring another cache lock.
        clear_personalized_caches(self.state);
        let mut runtime = self
            .state
            .auth
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        if runtime.state == "loggingOut"
            && self.state.auth_generation.load(Ordering::Acquire) == self.epoch
        {
            self.state.auth_generation.fetch_add(1, Ordering::SeqCst);
            *runtime = if success {
                AuthRuntime::idle()
            } else {
                AuthRuntime {
                    state: "failed".into(),
                    error: Some(
                        "No se pudo confirmar el cierre de sesión. Inténtalo de nuevo.".into(),
                    ),
                    ..AuthRuntime::idle()
                }
            };
        }
        self.settled = true;
    }
}

impl Drop for LogoutTransition<'_> {
    fn drop(&mut self) {
        if !self.settled {
            self.settle(false);
        }
    }
}

struct CachedVisitor {
    value: String,
    at: Instant,
}

struct CachedTrackDetails {
    track: Option<TrackItem>,
    at: Instant,
    last_used: Instant,
}

struct CachedSearch {
    result: PluginSearchResult,
    at: Instant,
    last_used: Instant,
    ttl: Duration,
}

struct CachedHome {
    feed: PluginHomeFeed,
    at: Instant,
}

#[derive(Clone)]
struct CachedArtwork {
    bytes: Bytes,
    mime: String,
    at: Instant,
    last_used: Instant,
}

struct CachedAudioTrack {
    track: Arc<ProxyTrack>,
    last_used: Instant,
}

struct ProxyTrack {
    remote_id: String,
    desired_itag: AtomicU32,
    prefer_secondary: AtomicBool,
    meta: AsyncRwLock<Option<AudioMeta>>,
    primary: AsyncRwLock<Option<UpstreamStream>>,
    secondary: AsyncRwLock<Option<UpstreamStream>>,
    // Serialize metadata publication across both representations, not audio GETs.
    // Otherwise a concurrent fallback can overwrite the announced format.
    resolve: AsyncMutex<()>,
    primary_failure: AudioRetryGate,
    secondary_failure: AudioRetryGate,
    rate_limit: AudioRetryGate,
    range_slots: tokio::sync::Semaphore,
    cache: AsyncMutex<PrefixCache>,
    prefix_fill: AsyncMutex<()>,
}

struct AudioRetryFailure {
    error: ApiError,
    until: Instant,
}

#[derive(Default)]
struct AudioRetryGate(Mutex<Option<AudioRetryFailure>>);

impl AudioRetryGate {
    fn check(&self) -> Result<(), ApiError> {
        let mut failure = self.0.lock().unwrap();
        if let Some(previous) = failure.as_ref() {
            if let Some(remaining) = previous.until.checked_duration_since(Instant::now()) {
                if previous.error.status == StatusCode::TOO_MANY_REQUESTS {
                    let ms = remaining
                        .as_millis()
                        .saturating_add(1)
                        .min(u64::MAX as u128) as u64;
                    return Err(ApiError::rate_limited(ms));
                }
                return Err(previous.error.clone());
            }
        }
        *failure = None;
        Ok(())
    }

    fn remember(&self, error: &ApiError, delay: Duration) {
        if delay.is_zero() {
            return;
        }
        let until = Instant::now() + delay;
        let mut failure = self.0.lock().unwrap();
        if failure
            .as_ref()
            .is_none_or(|previous| previous.until < until)
        {
            *failure = Some(AudioRetryFailure {
                error: error.clone(),
                until,
            });
        }
    }
}

#[derive(Clone)]
struct AudioMeta {
    total_len: u64,
    mime: String,
    bitrate: Option<u32>,
    loudness_db: Option<f32>,
    duration_ms: Option<u64>,
}

#[derive(Clone)]
struct UpstreamStream {
    url: String,
    headers: HashMap<String, String>,
    expires_unix: u64,
    itag: Option<u32>,
    mime: String,
    total_len: u64,
}

#[derive(Clone, Debug)]
struct VisionosAudioFormat {
    url: String,
    mime: String,
    total_len: u64,
    bitrate: Option<u32>,
    loudness_db: Option<f32>,
    duration_ms: Option<u64>,
    itag: u32,
    expires_unix: u64,
}

impl UpstreamStream {
    fn is_valid(&self) -> bool {
        self.expires_unix > now_unix() + 30
    }

    fn is_compatible_with(&self, announced: &AudioMeta) -> bool {
        self.mime == announced.mime && self.total_len == announced.total_len
    }
}

fn validate_audio_representation(
    announced: Option<&AudioMeta>,
    candidate_itag: Option<u32>,
    candidate: &AudioMeta,
) -> Result<(), String> {
    let Some(announced) = announced else {
        return Ok(());
    };
    if candidate.mime != announced.mime || candidate.total_len != announced.total_len {
        return Err(format!(
            "medio de reemplazo incompatible (itag={candidate_itag:?}, mime={}, tamaño={}; anunciado mime={}, tamaño={})",
            candidate.mime, candidate.total_len, announced.mime, announced.total_len
        ));
    }
    Ok(())
}

fn validate_primary_refresh(
    previous: &UpstreamStream,
    announced: &AudioMeta,
    candidate: &UpstreamStream,
    candidate_meta: &AudioMeta,
) -> Result<(), String> {
    if candidate.itag != previous.itag {
        return Err(format!(
            "refresh cambió el itag {:?} por {:?}",
            previous.itag, candidate.itag
        ));
    }
    validate_audio_representation(Some(announced), candidate.itag, candidate_meta)
}

#[derive(Default)]
struct PrefixCache {
    bytes: Vec<u8>,
}

struct RangeStreamCursor {
    state: Arc<AppState>,
    track: Arc<ProxyTrack>,
    pos: u64,
    end: u64,
    done: bool,
}

#[derive(Clone)]
struct PageCursor {
    ctoken: String,
    endpoint: ContinuationEndpoint,
    visitor_data: Option<String>,
    authenticated: bool,
}

static PAGE_CHAIN_REVISION: AtomicU64 = AtomicU64::new(0);

struct PageChain {
    /// `cursors[i]` fetches page `i + 1`; `None` means the chain is exhausted.
    cursors: Vec<Option<PageCursor>>,
    updated: Instant,
    // Response cache link: a sequence counter, not a copy of any cursor.
    revision: u64,
    // A repeated upstream continuation is not proof of complete coverage.
    incomplete_at: Option<u32>,
    auth_generation: Option<u64>,
}

impl PageChain {
    fn new(
        cursors: Vec<Option<PageCursor>>,
        incomplete_at: Option<u32>,
        auth_generation: Option<u64>,
    ) -> Self {
        Self {
            cursors,
            updated: Instant::now(),
            revision: PAGE_CHAIN_REVISION.fetch_add(1, Ordering::Relaxed),
            incomplete_at,
            auth_generation,
        }
    }
}

type ApiError = api_error::ApiError;

fn upstream_context(authenticated: bool) -> api_error::UpstreamContext {
    if authenticated {
        api_error::UpstreamContext::Account
    } else {
        api_error::UpstreamContext::Guest
    }
}

fn guest_error(error: rustypipe::error::Error) -> ApiError {
    ApiError::from_rustypipe(error, upstream_context(false))
}

fn account_error(error: rustypipe::error::Error) -> ApiError {
    ApiError::from_rustypipe(error, upstream_context(true))
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct PluginTrack {
    remote_id: String,
    title: String,
    artists: Vec<String>,
    album: String,
    duration_ms: u64,
    artwork_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    mime_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bitrate: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    lossless: Option<bool>,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct PluginAlbum {
    remote_id: String,
    title: String,
    artists: Vec<String>,
    year: Option<u32>,
    artwork_url: Option<String>,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct PluginPlaylist {
    remote_id: String,
    title: String,
    track_count: Option<u32>,
    artwork_url: Option<String>,
}

/// Extension item used by `kind=artist|main` and `/v1/artists/{id}`.
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct PluginArtist {
    remote_id: String,
    name: String,
    artwork_url: Option<String>,
    subscriber_count: Option<u64>,
}

#[derive(Clone, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
enum PluginSearchItem {
    Track(PluginTrack),
    Album(PluginAlbum),
    Playlist(PluginPlaylist),
    Artist(PluginArtist),
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct PluginSearchResult {
    items: Vec<PluginSearchItem>,
    next_page: Option<u32>,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct PluginHomeShelf {
    id: String,
    title: String,
    subtitle: String,
    items: Vec<PluginSearchItem>,
    library: bool,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct PluginHomeFeed {
    shelves: Vec<PluginHomeShelf>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PluginAlbumDetail {
    album: PluginAlbum,
    tracks: Vec<PluginTrack>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PluginPlaylistDetail {
    playlist: PluginPlaylist,
    tracks: Vec<PluginTrack>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    incomplete: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PluginPlaylistsPage {
    playlists: Vec<PluginPlaylist>,
    next_page: Option<u32>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PluginTracksPage {
    tracks: Vec<PluginTrack>,
    next_page: Option<u32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
enum ArtistTracksCoverage {
    Published,
    Popular,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct PluginArtistTracksPage {
    tracks: Vec<PluginTrack>,
    next_page: Option<u32>,
    coverage: ArtistTracksCoverage,
    incomplete: bool,
}

#[derive(Clone)]
struct CachedArtistTracks {
    response: PluginArtistTracksPage,
    chain_revision: Option<u64>,
}

impl CachedArtistTracks {
    fn matches_chain(&self, state: &AppState, key: &str, page: u32) -> bool {
        self.chain_revision
            .is_some_and(|revision| Some(revision) == artist_page_revision(state, key, page))
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PluginSubscriptionsPage {
    artists: Vec<PluginArtist>,
    tracks: Vec<PluginTrack>,
    next_page: Option<u32>,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct ResolvedStream {
    url: String,
    headers: HashMap<String, String>,
    mime: Option<String>,
    bitrate: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    loudness_db: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    duration_ms: Option<u64>,
    expires_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SidecarCredential {
    plugin_id: String,
    origin: String,
    token: String,
}

#[derive(Deserialize)]
struct SearchParams {
    #[serde(default)]
    q: String,
    #[serde(default = "default_kind")]
    kind: String,
    #[serde(default)]
    page: u32,
}

fn default_kind() -> String {
    "track".into()
}

#[derive(Deserialize)]
struct PageParams {
    #[serde(default)]
    page: u32,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ResolveRequest {
    remote_id: String,
    #[serde(default)]
    quality: Option<String>,
    #[serde(default)]
    force_refresh: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WarmupRequest {
    remote_id: String,
    #[serde(default)]
    quality: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct WarmupResponse {
    ok: bool,
    warmed_bytes: u64,
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn compatibility_sidecar_path() -> Result<PathBuf, String> {
    Ok(resolve_plugin_data_dir()?
        .join(credential::COMPAT_PLUGIN_ID)
        .join("sidecar.json"))
}

fn revoke_compatibility_access(state: &AppState) -> Result<(), String> {
    let revoked = state
        .consumer_token
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .take()
        .is_some();
    if revoked {
        credential::revoke_compat_credential(&compatibility_sidecar_path()?)?;
    }
    Ok(())
}

const LOOPBACK_BIND_REQUIRED: &str =
    "YTM_BRIDGE_BIND must use 127.0.0.1 or [::1]. Direct cleartext LAN access is disabled.";

fn parse_bind_address(value: &str) -> Result<SocketAddr, String> {
    let addr: SocketAddr = value
        .parse()
        .map_err(|_| "Invalid YTM_BRIDGE_BIND socket address".to_string())?;
    let literal_loopback = match addr {
        SocketAddr::V4(addr) => *addr.ip() == Ipv4Addr::LOCALHOST,
        SocketAddr::V6(addr) => *addr.ip() == std::net::Ipv6Addr::LOCALHOST && addr.scope_id() == 0,
    };
    if !literal_loopback {
        return Err(LOOPBACK_BIND_REQUIRED.into());
    }
    Ok(addr)
}

fn bearer_authorized(expected: &str, headers: &HeaderMap) -> bool {
    let raw = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    caller_auth::bearer_matches(expected, raw)
}

fn consumer_authorized(state: &AppState, headers: &HeaderMap) -> bool {
    state
        .consumer_token
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .as_deref()
        .is_some_and(|token| bearer_authorized(token, headers))
}

async fn restrict_consumer(
    State(state): State<Arc<AppState>>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    if !bearer_authorized(&state.bearer_token, request.headers())
        && consumer_authorized(&state, request.headers())
        && !caller_auth::authorize(
            caller_auth::AccessScope::MatchAudio,
            caller_auth::capability_for(request.method(), request.uri().path()),
        )
    {
        return ApiError::forbidden(
            "The audio-matching credential permits health, search, stream resolution and audio only",
        )
        .into_response();
    }
    next.run(request).await
}

fn check_auth(state: &AppState, headers: &HeaderMap) -> Result<(), ApiError> {
    if bearer_authorized(&state.bearer_token, headers) || consumer_authorized(state, headers) {
        Ok(())
    } else {
        Err(ApiError::auth_required())
    }
}

/// Authenticate once and select the same scope and credential for the response.
fn resolve_caller(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<(caller_auth::AccessScope, String), ApiError> {
    if bearer_authorized(&state.bearer_token, headers) {
        return Ok((caller_auth::AccessScope::Manage, state.bearer_token.clone()));
    }
    let consumer = state
        .consumer_token
        .lock()
        .unwrap_or_else(|err| err.into_inner());
    if let Some(token) = consumer
        .as_ref()
        .filter(|token| bearer_authorized(token, headers))
    {
        return Ok((caller_auth::AccessScope::MatchAudio, token.clone()));
    }
    Err(ApiError::auth_required())
}

fn best_thumb(thumbs: &[Thumbnail]) -> Option<String> {
    thumbs
        .iter()
        .max_by_key(|t| u64::from(t.width) * u64::from(t.height))
        .map(|t| upgrade_cover_thumbnail_url(&t.url))
        .filter(|url| !url.is_empty())
}

fn youtube_thumbnail_video_id(url: &reqwest::Url) -> Option<String> {
    let host = url.host_str()?.to_ascii_lowercase();
    if host != "i.ytimg.com" && host != "img.youtube.com" {
        return None;
    }
    let segments: Vec<_> = url.path_segments()?.collect();
    let (id, file) = match segments.as_slice() {
        ["vi", id, file] | ["vi_webp", id, file] => (*id, *file),
        _ => return None,
    };
    if id.len() < 6
        || id.len() > 32
        || !id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
        || !file.to_ascii_lowercase().ends_with(".jpg")
    {
        return None;
    }
    Some(id.to_string())
}

fn canonical_youtube_thumbnail(video_id: &str, variant: &str) -> String {
    format!("https://i.ytimg.com/vi/{video_id}/{variant}")
}

fn push_unique_candidate(candidates: &mut Vec<String>, value: String) {
    if !value.is_empty() && !candidates.contains(&value) {
        candidates.push(value);
    }
}

/// YouTube Music returns many covers with a `=w120-h120` or `=w544-h544`
/// resize suffix even when the CDN holds a much larger original. Signed
/// i.ytimg video thumbnails can also be capped by their query parameters.
/// Rewriting these URLs to their canonical high-resolution form lets the
/// proxy cache a sharp copy for large desktop surfaces.
fn upgrade_cover_thumbnail_url(raw: &str) -> String {
    let Ok(url) = reqwest::Url::parse(raw) else {
        return raw.to_string();
    };
    if let Some(video_id) = youtube_thumbnail_video_id(&url) {
        return canonical_youtube_thumbnail(&video_id, "maxresdefault.jpg");
    }
    let host = url.host_str().unwrap_or("").to_ascii_lowercase();
    if !(host.ends_with("googleusercontent.com") || host.ends_with("ggpht.com")) {
        return raw.to_string();
    }
    let Some((base, tail)) = raw.rsplit_once('=') else {
        return raw.to_string();
    };
    if let Some(body) = tail.strip_prefix('s') {
        let digits = body
            .chars()
            .take_while(|c| c.is_ascii_digit())
            .collect::<String>();
        let Ok(size) = digits.parse::<u32>() else {
            return raw.to_string();
        };
        if size == 0 || size >= 1080 {
            return raw.to_string();
        }
        let rest = &body[digits.len()..];
        return format!("{base}=s1080{rest}");
    }
    let Some((width_part, rest)) = tail.split_once("-h") else {
        return raw.to_string();
    };
    let Some(width_digits) = width_part.strip_prefix('w') else {
        return raw.to_string();
    };
    let height_digits = rest
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect::<String>();
    let suffix = &rest[height_digits.len()..];
    let (Ok(width), Ok(height)) = (width_digits.parse::<u32>(), height_digits.parse::<u32>())
    else {
        return raw.to_string();
    };
    if width == 0 || height == 0 {
        return raw.to_string();
    }
    let longest = width.max(height);
    if longest >= 1080 {
        return raw.to_string();
    }
    let factor = 1080u32.div_ceil(longest);
    let scaled_width = width.saturating_mul(factor).min(2160);
    let scaled_height = height.saturating_mul(factor).min(2160);
    format!("{base}=w{scaled_width}-h{scaled_height}{suffix}")
}

fn artwork_upstream_candidates(raw: &str) -> Vec<String> {
    let mut candidates = Vec::new();
    let upgraded = upgrade_cover_thumbnail_url(raw);
    push_unique_candidate(&mut candidates, upgraded);
    if let Ok(url) = reqwest::Url::parse(raw) {
        if let Some(video_id) = youtube_thumbnail_video_id(&url) {
            for variant in [
                "maxresdefault.jpg",
                "hq720.jpg",
                "sddefault.jpg",
                "hqdefault.jpg",
                "mqdefault.jpg",
                "default.jpg",
            ] {
                push_unique_candidate(
                    &mut candidates,
                    canonical_youtube_thumbnail(&video_id, variant),
                );
            }
        }
    }
    push_unique_candidate(&mut candidates, raw.trim().to_string());
    candidates
}

fn artwork_id_for(url: &str) -> String {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in url.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("a{hash:016x}")
}

fn valid_artwork_upstream(raw: &str) -> Option<reqwest::Url> {
    let url = reqwest::Url::parse(raw).ok()?;
    if url.scheme() != "https"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || url.port().is_some_and(|port| port != 443)
    {
        return None;
    }
    let host = url.host_str()?.to_ascii_lowercase();
    ARTWORK_ALLOWED_HOSTS
        .contains(&host.as_str())
        .then_some(url)
}

fn valid_artwork_id(id: &str) -> bool {
    id.len() == 17 && id.starts_with('a') && id[1..].bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn artwork_registry_file(state: &AppState, id: &str) -> PathBuf {
    state
        .cache_dir
        .join("artwork")
        .join("urls")
        .join(format!("{id}.url"))
}

fn remember_artwork_upstream(state: &AppState, id: &str, canonical: &str) {
    let mut registry = state.artwork_urls.lock().unwrap();
    if registry.contains_key(id) {
        return;
    }
    if registry.len() >= ARTWORK_URL_CAP {
        if let Some(victim) = registry.keys().next().cloned() {
            registry.remove(&victim);
        }
    }
    registry.insert(id.to_string(), canonical.to_string());
}

fn persist_artwork_upstream(state: &AppState, id: &str, canonical: &str) {
    let path = artwork_registry_file(state, id);
    if path.is_file() {
        return;
    }
    let Some(dir) = path.parent() else {
        return;
    };
    if std::fs::create_dir_all(dir).is_err() {
        return;
    }
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let tmp = dir.join(format!(".{id}.{}.{nonce}.tmp", std::process::id()));
    if std::fs::write(&tmp, canonical).is_ok() && std::fs::rename(&tmp, &path).is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
}

fn artwork_upstream_for(state: &AppState, id: &str) -> Option<String> {
    if let Some(upstream) = state.artwork_urls.lock().unwrap().get(id).cloned() {
        return Some(upstream);
    }
    let raw = std::fs::read_to_string(artwork_registry_file(state, id)).ok()?;
    let canonical = valid_artwork_upstream(raw.trim())?.as_str().to_string();
    if artwork_id_for(&canonical) != id {
        return None;
    }
    remember_artwork_upstream(state, id, &canonical);
    Some(canonical)
}

fn artwork_proxy_url(state: &AppState, upstream: Option<String>) -> Option<String> {
    let upstream = upstream?;
    let url = valid_artwork_upstream(&upstream)?;
    let canonical = url.as_str().to_string();
    let id = artwork_id_for(&canonical);
    let was_known = state.artwork_urls.lock().unwrap().contains_key(&id);
    remember_artwork_upstream(state, &id, &canonical);
    if !was_known {
        persist_artwork_upstream(state, &id, &canonical);
    }
    Some(format!(
        "http://{}/v1/artwork/{id}?v={ARTWORK_CACHE_VERSION}",
        public_host_port(state.bind_addr),
    ))
}

fn map_track(state: &AppState, track: &TrackItem, fallback_album: &str) -> PluginTrack {
    let album = track
        .album
        .as_ref()
        .map(|a| a.name.clone())
        .filter(|s| !s.is_empty())
        .or_else(|| (!fallback_album.trim().is_empty()).then(|| fallback_album.trim().to_string()))
        .unwrap_or_default();
    let mut artists: Vec<String> = track
        .artists
        .iter()
        .map(|a| a.name.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    artists.dedup();
    PluginTrack {
        remote_id: track.id.clone(),
        title: if track.name.trim().is_empty() {
            track.id.clone()
        } else {
            track.name.clone()
        },
        artists,
        album,
        duration_ms: u64::from(track.duration.unwrap_or(0)) * 1000,
        artwork_url: artwork_proxy_url(state, best_thumb(&track.cover)),
        mime_type: None,
        bitrate: None,
        lossless: Some(false),
    }
}

fn map_video(state: &AppState, video: &VideoItem) -> PluginTrack {
    let artists: Vec<String> = video
        .channel
        .as_ref()
        .map(|channel| channel.name.trim().to_string())
        .filter(|name| !name.is_empty())
        .into_iter()
        .collect();
    PluginTrack {
        remote_id: video.id.clone(),
        title: if video.name.trim().is_empty() {
            video.id.clone()
        } else {
            video.name.clone()
        },
        artists,
        album: String::new(),
        duration_ms: u64::from(video.duration.unwrap_or(0)) * 1000,
        artwork_url: artwork_proxy_url(state, best_thumb(&video.thumbnail)),
        mime_type: None,
        bitrate: None,
        lossless: Some(false),
    }
}

fn map_album(state: &AppState, album: &AlbumItem) -> PluginAlbum {
    PluginAlbum {
        remote_id: album.id.clone(),
        title: album.name.clone(),
        artists: album.artists.iter().map(|a| a.name.clone()).collect(),
        year: album.year.map(u32::from),
        artwork_url: artwork_proxy_url(state, best_thumb(&album.cover)),
    }
}

fn map_playlist(state: &AppState, pl: &MusicPlaylistItem) -> PluginPlaylist {
    PluginPlaylist {
        remote_id: pl.id.clone(),
        title: pl.name.clone(),
        track_count: pl.track_count.and_then(|n| u32::try_from(n).ok()),
        artwork_url: artwork_proxy_url(state, best_thumb(&pl.thumbnail)),
    }
}

fn map_artist_item(state: &AppState, artist: &ArtistItem) -> PluginArtist {
    PluginArtist {
        remote_id: artist.id.clone(),
        name: artist.name.clone(),
        artwork_url: artwork_proxy_url(state, best_thumb(&artist.avatar)),
        subscriber_count: artist.subscriber_count,
    }
}

fn music_text(value: Option<&Value>) -> String {
    let Some(value) = value else {
        return String::new();
    };
    if let Some(text) = value.as_str() {
        return text.trim().to_string();
    }
    if let Some(text) = value.get("simpleText").and_then(Value::as_str) {
        return text.trim().to_string();
    }
    value
        .get("runs")
        .and_then(Value::as_array)
        .map(|runs| {
            runs.iter()
                .filter_map(|run| run.get("text").and_then(Value::as_str))
                .collect::<String>()
                .trim()
                .to_string()
        })
        .unwrap_or_default()
}

fn music_before_bullet(raw: &str) -> &str {
    raw.split(['•', '·']).next().unwrap_or(raw).trim()
}

fn music_thumbnail_url(item: &Value) -> Option<String> {
    let thumbs = item
        .pointer("/thumbnail/musicThumbnailRenderer/thumbnail/thumbnails")
        .or_else(|| item.pointer("/thumbnail/thumbnails"))
        .or_else(|| item.pointer("/thumbnail/musicThumbnailRenderer/thumbnails"))?
        .as_array()?;
    thumbs
        .iter()
        .rev()
        .find_map(|thumb| thumb.get("url").and_then(Value::as_str))
        .map(str::to_string)
}

fn parse_clock_ms(raw: &str) -> u64 {
    let raw = raw.trim();
    if !raw.contains(':') {
        return 0;
    }
    let mut seconds = 0u64;
    for part in raw.split(':') {
        let Ok(value) = part.trim().parse::<u64>() else {
            return 0;
        };
        seconds = seconds.saturating_mul(60).saturating_add(value);
    }
    seconds.saturating_mul(1000)
}

fn parse_music_home_track(state: &AppState, renderer: &Value) -> Option<PluginTrack> {
    let video_id = renderer
        .pointer("/playlistItemData/videoId")
        .or_else(|| renderer.pointer("/navigationEndpoint/watchEndpoint/videoId"))
        .and_then(Value::as_str)
        .and_then(sanitize_remote_id)?;
    let columns = renderer.get("flexColumns").and_then(Value::as_array);
    let column_text = |index: usize| {
        columns
            .and_then(|items| items.get(index))
            .map(|column| {
                music_text(column.pointer("/musicResponsiveListItemFlexColumnRenderer/text"))
            })
            .unwrap_or_default()
    };
    let title = column_text(0);
    if title.is_empty() {
        return None;
    }
    let artist = music_before_bullet(&column_text(1)).to_string();
    let album = music_before_bullet(&column_text(2)).to_string();
    let duration_ms = renderer
        .pointer("/fixedColumns/0/musicResponsiveListItemFixedColumnRenderer/text")
        .map(|value| music_text(Some(value)))
        .map_or(0, |duration| parse_clock_ms(&duration));
    let artwork_url = artwork_proxy_url(state, music_thumbnail_url(renderer));
    Some(PluginTrack {
        remote_id: video_id.to_string(),
        title,
        artists: if artist.is_empty() {
            Vec::new()
        } else {
            vec![artist]
        },
        album,
        duration_ms,
        artwork_url,
        mime_type: None,
        bitrate: None,
        lossless: Some(false),
    })
}

fn parse_music_home_collection(state: &AppState, renderer: &Value) -> Option<PluginSearchItem> {
    let title = music_text(renderer.pointer("/title"));
    if title.is_empty() {
        return None;
    }
    let artwork_url = artwork_proxy_url(state, music_thumbnail_url(renderer));
    let navigation = renderer.pointer("/navigationEndpoint");
    if let Some(video_id) = navigation
        .and_then(|nav| nav.pointer("/watchEndpoint/videoId"))
        .and_then(Value::as_str)
        .and_then(sanitize_remote_id)
    {
        let subtitle = music_text(renderer.pointer("/subtitle"));
        let artist = music_before_bullet(&subtitle).to_string();
        return Some(PluginSearchItem::Track(PluginTrack {
            remote_id: video_id.to_string(),
            title,
            artists: if artist.is_empty() {
                Vec::new()
            } else {
                vec![artist]
            },
            album: String::new(),
            duration_ms: 0,
            artwork_url,
            mime_type: None,
            bitrate: None,
            lossless: Some(false),
        }));
    }
    let browse = navigation?.get("browseEndpoint")?;
    let raw_id = browse.get("browseId").and_then(Value::as_str)?;
    let page_type = browse
        .pointer("/browseEndpointContextSupportedConfigs/browseEndpointContextMusicConfig/pageType")
        .and_then(Value::as_str)
        .unwrap_or("");
    let is_playlist = page_type.contains("PLAYLIST") || raw_id.starts_with("VL");
    let raw_id = if is_playlist {
        raw_id.strip_prefix("VL").unwrap_or(raw_id)
    } else {
        raw_id
    };
    let remote_id = sanitize_remote_id(raw_id)?;
    if page_type.contains("ALBUM") || remote_id.starts_with("MPRE") {
        let subtitle = music_text(renderer.pointer("/subtitle"));
        let artist = music_before_bullet(&subtitle).to_string();
        let year = subtitle
            .split(['•', '·'])
            .map(str::trim)
            .find(|part| {
                part.len() == 4 && part.chars().all(|character| character.is_ascii_digit())
            })
            .and_then(|part| part.parse::<u32>().ok());
        return Some(PluginSearchItem::Album(PluginAlbum {
            remote_id: remote_id.to_string(),
            title,
            artists: if artist.is_empty() {
                Vec::new()
            } else {
                vec![artist]
            },
            year,
            artwork_url,
        }));
    }
    if page_type.contains("ARTIST") || remote_id.starts_with("UC") {
        return Some(PluginSearchItem::Artist(PluginArtist {
            remote_id: remote_id.to_string(),
            name: title,
            artwork_url,
            subscriber_count: None,
        }));
    }
    if is_playlist {
        return Some(PluginSearchItem::Playlist(PluginPlaylist {
            remote_id: remote_id.to_string(),
            title,
            track_count: None,
            artwork_url,
        }));
    }
    None
}

fn parse_music_home_shelves(state: &AppState, payload: &Value) -> Vec<PluginHomeShelf> {
    let Some(sections) = payload
        .pointer(
            "/contents/singleColumnBrowseResultsRenderer/tabs/0/tabRenderer/content/sectionListRenderer/contents",
        )
        .and_then(Value::as_array)
    else {
        return Vec::new();
    };
    let mut shelves = Vec::new();
    for (index, section) in sections.iter().enumerate() {
        let (title, contents) = if let Some(carousel) = section.get("musicCarouselShelfRenderer") {
            (
                music_text(carousel.pointer("/header/musicCarouselShelfBasicHeaderRenderer/title")),
                carousel.get("contents").and_then(Value::as_array),
            )
        } else if let Some(shelf) = section.get("musicShelfRenderer") {
            (
                music_text(shelf.get("title")),
                shelf.get("contents").and_then(Value::as_array),
            )
        } else {
            continue;
        };
        let Some(contents) = contents else {
            continue;
        };
        let mut items = Vec::new();
        for item in contents {
            if items.len() >= MUSIC_HOME_MAX_ITEMS {
                break;
            }
            if let Some(renderer) = item.get("musicResponsiveListItemRenderer") {
                if let Some(track) = parse_music_home_track(state, renderer) {
                    items.push(PluginSearchItem::Track(track));
                }
            } else if let Some(renderer) = item.get("musicTwoRowItemRenderer") {
                if let Some(entry) = parse_music_home_collection(state, renderer) {
                    items.push(entry);
                }
            }
        }
        if items.is_empty() {
            continue;
        }
        shelves.push(PluginHomeShelf {
            id: format!("ytm-home-{index}"),
            title: if title.trim().is_empty() {
                "Para ti".into()
            } else {
                title
            },
            subtitle: "Selección de YouTube Music".into(),
            items,
            library: false,
        });
        if shelves.len() >= MUSIC_HOME_MAX_SHELVES {
            break;
        }
    }
    shelves
}

fn cookie_header_from_netscape(state: &AppState) -> Option<String> {
    let raw = std::fs::read_to_string(state.cache_dir.join("cookies.txt")).ok()?;
    let mut seen = std::collections::HashSet::new();
    let mut pairs = Vec::new();
    for line in raw.lines() {
        let line = line.trim_end_matches('\r');
        if line.trim().is_empty() || (line.starts_with('#') && !line.starts_with("#HttpOnly_")) {
            continue;
        }
        let line = line.strip_prefix("#HttpOnly_").unwrap_or(line);
        let fields: Vec<&str> = line.split('\t').collect();
        if fields.len() < 7 {
            continue;
        }
        let domain = fields[0]
            .trim()
            .trim_start_matches('.')
            .to_ascii_lowercase();
        if !(domain == "youtube.com"
            || domain.ends_with(".youtube.com")
            || domain == "google.com"
            || domain.ends_with(".google.com"))
        {
            continue;
        }
        let name = fields[5].trim();
        let value = fields[6].trim();
        if name.is_empty() || value.is_empty() || !seen.insert(name.to_string()) {
            continue;
        }
        pairs.push(format!("{name}={value}"));
    }
    (!pairs.is_empty()).then(|| pairs.join("; "))
}

fn track_item_needs_details(track: &TrackItem) -> bool {
    track.duration.unwrap_or(0) == 0
        || track.artists.is_empty()
        || track.cover.is_empty()
        || track
            .album
            .as_ref()
            .is_none_or(|album| album.name.trim().is_empty())
}

fn track_details_cache_get(state: &AppState, id: &str) -> Option<Option<TrackItem>> {
    let mut cache = state.track_details_cache.lock().unwrap();
    let entry = cache.get_mut(id)?;
    let ttl = if entry.track.is_some() {
        TRACK_DETAILS_TTL
    } else {
        TRACK_DETAILS_NEGATIVE_TTL
    };
    if entry.at.elapsed() > ttl {
        cache.remove(id);
        return None;
    }
    entry.last_used = Instant::now();
    Some(entry.track.clone())
}

fn track_details_cache_put(state: &AppState, id: &str, track: Option<TrackItem>) {
    let mut cache = state.track_details_cache.lock().unwrap();
    let now = Instant::now();
    cache.retain(|_, entry| {
        let ttl = if entry.track.is_some() {
            TRACK_DETAILS_TTL
        } else {
            TRACK_DETAILS_NEGATIVE_TTL
        };
        now.duration_since(entry.at) <= ttl
    });
    if cache.len() >= TRACK_DETAILS_CACHE_CAP && !cache.contains_key(id) {
        if let Some(victim) = cache
            .iter()
            .min_by_key(|(_, entry)| entry.last_used)
            .map(|(key, _)| key.clone())
        {
            cache.remove(&victim);
        }
    }
    cache.insert(
        id.to_string(),
        CachedTrackDetails {
            track,
            at: now,
            last_used: now,
        },
    );
}

async fn fetch_track_details_cached(state: &AppState, id: &str) -> Option<TrackItem> {
    if let Some(cached) = track_details_cache_get(state, id) {
        return cached;
    }
    let _flight = state.track_details_flights.lock(id).await;
    if let Some(cached) = track_details_cache_get(state, id) {
        return cached;
    }
    let _slot = state.track_details_slots.acquire().await.ok()?;
    // This in-memory cache is shared by public discovery and account-mode Home.
    let result = tokio::time::timeout(
        TRACK_DETAILS_TIMEOUT,
        state.rp.query().unauthenticated().music_details(id),
    )
    .await;
    // A timeout is transient, not a negative catalog result.
    let fetched = result.ok()?.ok().map(|details| details.track);
    track_details_cache_put(state, id, fetched.clone());
    fetched
}

fn merge_track_details(mut details: TrackItem, fallback: TrackItem) -> TrackItem {
    if details.name.trim().is_empty() {
        details.name = fallback.name;
    }
    if details.duration.is_none() {
        details.duration = fallback.duration;
    }
    if details.cover.is_empty() {
        details.cover = fallback.cover;
    }
    if details.artists.is_empty() {
        details.artists = fallback.artists;
    }
    if details
        .album
        .as_ref()
        .is_none_or(|album| album.name.trim().is_empty())
    {
        details.album = fallback.album;
    }
    details
}

async fn enrich_track_items(
    state: &Arc<AppState>,
    items: Vec<TrackItem>,
    fallback_album: &str,
) -> Vec<PluginTrack> {
    let fallback_album = fallback_album.to_string();
    let mut rows = stream::iter(items.into_iter().enumerate().map(|(index, item)| {
        let state = Arc::clone(state);
        let fallback_album = fallback_album.clone();
        async move {
            let resolved = if track_item_needs_details(&item) {
                match fetch_track_details_cached(&state, &item.id).await {
                    Some(details) => merge_track_details(details, item),
                    None => item,
                }
            } else {
                item
            };
            (index, map_track(&state, &resolved, &fallback_album))
        }
    }))
    .buffer_unordered(TRACK_DETAILS_CONCURRENCY)
    .collect::<Vec<_>>()
    .await;
    rows.sort_by_key(|(index, _)| *index);
    rows.into_iter().map(|(_, row)| row).collect()
}

fn fallback_track_rows(
    state: &AppState,
    items: &[TrackItem],
    fallback_album: &str,
) -> Vec<PluginTrack> {
    items
        .iter()
        .map(|item| map_track(state, item, fallback_album))
        .collect()
}

async fn enrich_track_items_budgeted(
    state: &Arc<AppState>,
    items: Vec<TrackItem>,
    fallback_album: &str,
    cache_update: Option<(String, Option<u32>)>,
) -> Vec<PluginTrack> {
    let items = pagination::dedup_exact_tracks(items);
    let fallback_rows = fallback_track_rows(state, &items, fallback_album);
    if items.is_empty() {
        return fallback_rows;
    }
    if let Some((cache_key, next_page)) = &cache_update {
        let fallback_result = PluginSearchResult {
            items: fallback_rows
                .iter()
                .cloned()
                .map(PluginSearchItem::Track)
                .collect(),
            next_page: *next_page,
        };
        search_cache_put_with_ttl(
            state,
            cache_key.clone(),
            &fallback_result,
            SEARCH_FALLBACK_TTL,
        );
    }
    let Ok(background_slot) = Arc::clone(&state.search_background_slots).try_acquire_owned() else {
        return fallback_rows;
    };
    let background_state = Arc::clone(state);
    let background_album = fallback_album.to_string();
    let mut task = tokio::spawn(async move {
        let _slot = background_slot;
        let rows = enrich_track_items(&background_state, items, &background_album).await;
        if let Some((cache_key, next_page)) = cache_update {
            let result = PluginSearchResult {
                items: rows.iter().cloned().map(PluginSearchItem::Track).collect(),
                next_page,
            };
            search_cache_put(&background_state, cache_key, &result);
        }
        rows
    });
    match tokio::time::timeout(SEARCH_ENRICH_BUDGET, &mut task).await {
        Ok(Ok(rows)) => rows,
        Ok(Err(_)) => fallback_rows,
        Err(_) => fallback_rows, // The bounded task completes the cached response.
    }
}

// Poll optional enrichment under one deadline, retaining only completed updates.
// Dropping the stream cancels pending detail lookups (including semaphore waits).
async fn detail_updates_before<T, S, D>(results: S, deadline: D) -> Vec<T>
where
    S: futures_util::Stream<Item = T>,
    D: Future<Output = ()>,
{
    let mut results = std::pin::pin!(results);
    let mut deadline = std::pin::pin!(deadline);
    let mut updates = Vec::new();
    loop {
        tokio::select! {
            biased;
            _ = &mut deadline => break,
            result = results.next() => match result {
                Some(update) => updates.push(update),
                None => break,
            },
        }
    }
    updates
}

fn detail_item_needs_details(item: &TrackItem, fallback_album: &str) -> bool {
    item.duration.unwrap_or(0) == 0
        || item.artists.is_empty()
        || item.cover.is_empty()
        || (fallback_album.trim().is_empty()
            && item
                .album
                .as_ref()
                .is_none_or(|album| album.name.trim().is_empty()))
}

// Detail pages have authoritative occurrence metadata (notably album context).
// Fill missing presentation fields without replacing nonempty list metadata.
fn supplement_detail_item(
    mut item: TrackItem,
    details: TrackItem,
    fallback_album: &str,
) -> TrackItem {
    if item.id != details.id {
        return item;
    }
    if item.name.trim().is_empty() {
        item.name = details.name;
    }
    if item.duration.unwrap_or(0) == 0 {
        item.duration = details.duration;
    }
    if item.cover.is_empty() {
        item.cover = details.cover;
    }
    if item.artists.is_empty() {
        item.artists = details.artists;
    }
    if fallback_album.trim().is_empty()
        && item
            .album
            .as_ref()
            .is_none_or(|album| album.name.trim().is_empty())
    {
        item.album = details.album;
    }
    item
}

struct DetailEnrichment {
    tracks: Vec<PluginTrack>,
    // All optional enrichments either used cached outcomes or completed before
    // the deadline. A partial result is fine for rendering, not for long caching.
    completed: bool,
}

// Unlike search, detail/playlist routes preserve the provider's exact sequence
// and repeated occurrences. Existing public cache entries are usable immediately;
// no background work with account-specific lists survives the HTTP request.
async fn enrich_detail_items_budgeted(
    state: &AppState,
    items: Vec<TrackItem>,
    fallback_album: &str,
) -> DetailEnrichment {
    let mut pending = Vec::new();
    let mut rows = Vec::with_capacity(items.len());
    for (index, item) in items.into_iter().enumerate() {
        let item = if detail_item_needs_details(&item, fallback_album) {
            match track_details_cache_get(state, &item.id) {
                Some(Some(details)) => supplement_detail_item(item, details, fallback_album),
                Some(None) => item,
                None => {
                    // Own inputs so the async stream doesn't borrow the rows it
                    // will update after completed requests have been collected.
                    pending.push((index, item.clone()));
                    item
                }
            }
        } else {
            item
        };
        rows.push(item);
    }

    let mut completed = pending.is_empty();
    if !pending.is_empty() {
        if let Ok(_admission) = state.search_background_slots.try_acquire() {
            let expected = pending.len();
            let results = stream::iter(pending.into_iter().map(|(index, item)| async move {
                fetch_track_details_cached(state, &item.id)
                    .await
                    .map(|details| (index, supplement_detail_item(item, details, fallback_album)))
            }))
            .buffer_unordered(TRACK_DETAILS_CONCURRENCY);
            let updates =
                detail_updates_before(results, tokio::time::sleep(DETAIL_ENRICH_BUDGET)).await;
            completed = updates.len() == expected;
            for (index, track) in updates.into_iter().flatten() {
                rows[index] = track;
            }
        }
    }
    DetailEnrichment {
        tracks: rows
            .iter()
            .map(|row| map_track(state, row, fallback_album))
            .collect(),
        completed,
    }
}

async fn enrich_video_items(state: &Arc<AppState>, videos: Vec<VideoItem>) -> Vec<PluginTrack> {
    let mut rows = stream::iter(videos.into_iter().enumerate().map(|(index, video)| {
        let state = Arc::clone(state);
        async move {
            let fallback = map_video(&state, &video);
            let row = match fetch_track_details_cached(&state, &video.id).await {
                Some(details) => {
                    let mut rich = map_track(&state, &details, "");
                    if details.name.trim().is_empty() {
                        rich.title = fallback.title.clone();
                    }
                    if details.artists.is_empty() {
                        rich.artists = fallback.artists.clone();
                    }
                    if rich.duration_ms == 0 {
                        rich.duration_ms = fallback.duration_ms;
                    }
                    if rich.artwork_url.is_none() {
                        rich.artwork_url = fallback.artwork_url.clone();
                    }
                    rich
                }
                None => fallback,
            };
            (index, row)
        }
    }))
    .buffer_unordered(TRACK_DETAILS_CONCURRENCY)
    .collect::<Vec<_>>()
    .await;
    rows.sort_by_key(|(index, _)| *index);
    rows.into_iter().map(|(_, row)| row).collect()
}

fn sanitize_remote_id(raw: &str) -> Option<&str> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 128
        || !trimmed
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return None;
    }
    Some(trimmed)
}

fn is_valid_media_filename(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 160
        && !name.contains('/')
        && !name.contains('\\')
        && !name.contains("..")
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
}

fn public_host_port(bind_addr: SocketAddr) -> SocketAddr {
    if bind_addr.ip().is_unspecified() {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), bind_addr.port())
    } else {
        bind_addr
    }
}

fn parse_expire_param(url: &str) -> Option<u64> {
    let query = url.split_once('?')?.1;
    for pair in query.split('&') {
        if let Some(value) = pair.strip_prefix("expire=") {
            return value.parse().ok();
        }
    }
    None
}

#[cfg(windows)]
fn hide_console_std(cmd: &mut Command) {
    use std::os::windows::process::CommandExt;
    cmd.creation_flags(0x0800_0000);
}

#[cfg(not(windows))]
fn hide_console_std(_cmd: &mut Command) {}

#[cfg(windows)]
fn hide_console_tokio(cmd: &mut tokio::process::Command) {
    cmd.creation_flags(0x0800_0000);
}

#[cfg(not(windows))]
fn hide_console_tokio(_cmd: &mut tokio::process::Command) {}

fn cursor_from_paginator<T>(paginator: &Paginator<T>, authenticated: bool) -> Option<PageCursor> {
    paginator
        .ctoken
        .as_ref()
        .filter(|ctoken| !ctoken.is_empty())
        .map(|ctoken| PageCursor {
            ctoken: ctoken.clone(),
            endpoint: paginator.endpoint,
            visitor_data: paginator.visitor_data.clone(),
            authenticated,
        })
}

async fn fetch_continuation<T: FromYtItem + Send>(
    rp: &RustyPipe,
    cursor: &PageCursor,
) -> Result<Paginator<T>, rustypipe::error::Error> {
    let query = rp.query();
    let query = if cursor.authenticated {
        query.authenticated()
    } else {
        query.unauthenticated()
    };
    query
        .continuation(
            cursor.ctoken.as_str(),
            cursor.endpoint,
            cursor.visitor_data.as_deref(),
        )
        .await
}

fn store_chain(
    state: &AppState,
    key: String,
    cursors: Vec<Option<PageCursor>>,
    incomplete_at: Option<u32>,
    generation: Option<u64>,
) -> bool {
    let mut cache = state.page_cache.lock().unwrap();
    if generation.is_some_and(|epoch| state.auth_generation.load(Ordering::Acquire) != epoch) {
        return false;
    }
    let now = Instant::now();
    cache.retain(|_, chain| now.duration_since(chain.updated) <= PAGE_CACHE_TTL);
    if cache.len() >= PAGE_CACHE_CAP && !cache.contains_key(&key) {
        if let Some(victim) = cache
            .iter()
            .min_by_key(|(_, chain)| chain.updated)
            .map(|(key, _)| key.clone())
        {
            cache.remove(&victim);
        }
    }
    cache.insert(key, PageChain::new(cursors, incomplete_at, generation));
    true
}

fn reject_repeated_cursor(
    next: Option<PageCursor>,
    seen: &HashSet<String>,
) -> (Option<PageCursor>, bool) {
    if next
        .as_ref()
        .is_some_and(|cursor| seen.contains(&cursor.ctoken))
    {
        (None, true)
    } else {
        (next, false)
    }
}

fn check_page_epoch(state: &AppState, generation: Option<u64>) -> Result<(), ApiError> {
    if generation.is_some_and(|epoch| state.auth_generation.load(Ordering::Acquire) != epoch) {
        Err(ApiError::auth_unavailable())
    } else {
        Ok(())
    }
}

fn account_checked_json<T>(
    state: &AppState,
    generation: Option<u64>,
    payload: T,
) -> Result<Json<T>, ApiError> {
    check_page_epoch(state, generation)?;
    Ok(Json(payload))
}

/// Fetches page `page` (0-based) of a YTM paginator, caching continuation cursors
/// so each subsequent page costs a single request.
async fn paginated_page<T, F, Fut>(
    state: &AppState,
    key: String,
    page: u32,
    authenticated: bool,
    initial: F,
) -> Result<(Vec<T>, Option<u32>), ApiError>
where
    T: FromYtItem + Send,
    F: FnOnce() -> Fut + Send,
    Fut: Future<Output = Result<Paginator<T>, ApiError>> + Send,
{
    paginated_page_with(
        state,
        key,
        page,
        authenticated,
        initial,
        |cursor| async move {
            fetch_continuation::<T>(&state.rp, &cursor)
                .await
                .map_err(|err| ApiError::from_rustypipe(err, upstream_context(authenticated)))
        },
    )
    .await
}

async fn paginated_page_with<T, F, Fut, C, CFut>(
    state: &AppState,
    key: String,
    page: u32,
    authenticated: bool,
    initial: F,
    continuation: C,
) -> Result<(Vec<T>, Option<u32>), ApiError>
where
    T: FromYtItem + Send,
    F: FnOnce() -> Fut + Send,
    Fut: Future<Output = Result<Paginator<T>, ApiError>> + Send,
    C: Fn(PageCursor) -> CFut + Send,
    CFut: Future<Output = Result<Paginator<T>, ApiError>> + Send,
{
    if page > MAX_PAGE {
        return Ok((Vec::new(), None));
    }
    let generation = authenticated.then(|| state.auth_generation.load(Ordering::Acquire));

    if page > 0 {
        let existing = {
            let mut cache = state.page_cache.lock().unwrap();
            let now = Instant::now();
            cache.retain(|_, c| now.duration_since(c.updated) <= PAGE_CACHE_TTL);
            cache
                .get(&key)
                .filter(|chain| chain.auth_generation == generation)
                .and_then(|chain| {
                    chain
                        .cursors
                        .get((page - 1) as usize)
                        .cloned()
                        .or_else(|| matches!(chain.cursors.last(), Some(None)).then_some(None))
                        .map(|cursor| {
                            (
                                chain.revision,
                                cursor,
                                chain
                                    .cursors
                                    .iter()
                                    .take(page as usize)
                                    .flatten()
                                    .map(|cursor| cursor.ctoken.clone())
                                    .collect::<HashSet<_>>(),
                            )
                        })
                })
        };
        if let Some((revision, cursor_opt, seen)) = existing {
            let Some(cursor) = cursor_opt else {
                return Ok((Vec::new(), None));
            };
            let next = match continuation(cursor).await {
                Ok(next) => next,
                Err(err) => {
                    let mut cache = state.page_cache.lock().unwrap();
                    if cache
                        .get(&key)
                        .is_some_and(|chain| chain.revision == revision)
                    {
                        cache.remove(&key);
                    }
                    return Err(err);
                }
            };
            check_page_epoch(state, generation)?;
            let (next_cursor, cycle) =
                reject_repeated_cursor(cursor_from_paginator(&next, authenticated), &seen);
            let has_more = next_cursor.is_some();
            {
                let mut cache = state.page_cache.lock().unwrap();
                if let Some(entry) = cache
                    .get_mut(&key)
                    .filter(|chain| chain.revision == revision)
                {
                    if entry.cursors.len() >= page as usize {
                        // Replaying a page invalidates the cursor chain after it.
                        let replay = entry.cursors.len() > page as usize;
                        entry.cursors.truncate(page as usize);
                        entry.cursors.push(next_cursor);
                        entry.incomplete_at = cycle.then_some(page);
                        if replay {
                            entry.revision = PAGE_CHAIN_REVISION.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    entry.updated = Instant::now();
                }
            }
            return Ok((next.items, if has_more { Some(page + 1) } else { None }));
        }
    }

    // Page 0, or a cache miss: start from the first page and walk to `page`.
    let first = initial().await?;
    check_page_epoch(state, generation)?;
    let first_cursor = cursor_from_paginator(&first, authenticated);
    let mut cursors: Vec<Option<PageCursor>> = vec![first_cursor.clone()];
    if page == 0 {
        let has_more = first_cursor.is_some();
        if !store_chain(state, key, cursors, None, generation) {
            return Err(ApiError::auth_unavailable());
        }
        return Ok((first.items, if has_more { Some(1) } else { None }));
    }

    let mut items = Vec::new();
    let mut cursor = first_cursor;
    let mut seen = HashSet::new();
    let mut incomplete_at = None;
    for current_page in 1..=page {
        let Some(cur) = cursor.clone() else {
            cursors.push(None);
            if !store_chain(state, key, cursors, incomplete_at, generation) {
                return Err(ApiError::auth_unavailable());
            }
            return Ok((Vec::new(), None));
        };
        seen.insert(cur.ctoken.clone());
        let next = continuation(cur).await?;
        check_page_epoch(state, generation)?;
        let (next_cursor, cycle) =
            reject_repeated_cursor(cursor_from_paginator(&next, authenticated), &seen);
        if cycle {
            incomplete_at = Some(current_page);
        }
        cursors.push(next_cursor.clone());
        items = next.items;
        cursor = next_cursor;
        if cursor.is_none() && current_page < page {
            if !store_chain(state, key, cursors, incomplete_at, generation) {
                return Err(ApiError::auth_unavailable());
            }
            return Ok((Vec::new(), None));
        }
    }
    let has_more = cursor.is_some();
    if !store_chain(state, key, cursors, incomplete_at, generation) {
        return Err(ApiError::auth_unavailable());
    }
    Ok((items, if has_more { Some(page + 1) } else { None }))
}

async fn music_playlist_with_session(
    state: &AppState,
    id: &str,
) -> Result<(MusicPlaylist, bool), ApiError> {
    let account_failure = if state.has_session() {
        match state.rp.query().authenticated().music_playlist(id).await {
            Ok(playlist) => return Ok((playlist, true)),
            Err(error) => Some(account_error(error)),
        }
    } else {
        None
    };
    if let Some(error) = account_failure
        .as_ref()
        .filter(|err| err.code == api_error::ApiErrorCode::RateLimited)
    {
        return Err(error.clone());
    }
    state
        .rp
        .query()
        .unauthenticated()
        .music_playlist(id)
        .await
        .map(|p| (p, false))
        .map_err(guest_error)
        .map_err(|error| account_failure.map_or(error.clone(), |old| old.prefer_specific(error)))
}

async fn music_album_with_session(
    state: &AppState,
    id: &str,
) -> Result<(MusicAlbum, bool), ApiError> {
    let account_failure = if state.has_session() {
        match state.rp.query().authenticated().music_album(id).await {
            Ok(album) => return Ok((album, true)),
            Err(error) => Some(account_error(error)),
        }
    } else {
        None
    };
    if let Some(error) = account_failure
        .as_ref()
        .filter(|err| err.code == api_error::ApiErrorCode::RateLimited)
    {
        return Err(error.clone());
    }
    state
        .rp
        .query()
        .unauthenticated()
        .music_album(id)
        .await
        .map(|album| (album, false))
        .map_err(guest_error)
        .map_err(|error| account_failure.map_or(error.clone(), |old| old.prefer_specific(error)))
}

async fn music_artist_with_session(
    state: &AppState,
    id: &str,
) -> Result<(MusicArtist, bool), ApiError> {
    let account_failure = if state.has_session() {
        match state
            .rp
            .query()
            .authenticated()
            .music_artist(id, true)
            .await
        {
            Ok(artist) => return Ok((artist, true)),
            Err(error) => Some(account_error(error)),
        }
    } else {
        None
    };
    if let Some(error) = account_failure
        .as_ref()
        .filter(|err| err.code == api_error::ApiErrorCode::RateLimited)
    {
        return Err(error.clone());
    }
    state
        .rp
        .query()
        .unauthenticated()
        .music_artist(id, true)
        .await
        .map(|artist| (artist, false))
        .map_err(guest_error)
        .map_err(|error| account_failure.map_or(error.clone(), |old| old.prefer_specific(error)))
}

fn canonical_search_kind(raw: &str) -> Option<&'static str> {
    match raw {
        "" | "track" | "tracks" => Some("track"),
        "video" | "videos" => Some("video"),
        "album" | "albums" => Some("album"),
        "artist" | "artists" => Some("artist"),
        "playlist" | "playlists" => Some("playlist"),
        "community_playlist" | "community_playlists" => Some("playlist-community"),
        "main" | "all" => Some("all"),
        _ => None,
    }
}

fn normalized_cache_query(query: &str) -> String {
    query
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

fn search_cache_get(state: &AppState, key: &str) -> Option<PluginSearchResult> {
    let mut cache = state.search_cache.lock().unwrap();
    let now = Instant::now();
    cache.retain(|_, entry| now.duration_since(entry.at) <= entry.ttl);
    cache.get_mut(key).map(|entry| {
        entry.last_used = now;
        entry.result.clone()
    })
}

fn search_cache_put(state: &AppState, key: String, result: &PluginSearchResult) {
    search_cache_put_with_ttl(state, key, result, SEARCH_CACHE_TTL);
}

fn search_cache_put_with_ttl(
    state: &AppState,
    key: String,
    result: &PluginSearchResult,
    ttl: Duration,
) {
    let mut cache = state.search_cache.lock().unwrap();
    let now = Instant::now();
    cache.retain(|_, entry| now.duration_since(entry.at) <= entry.ttl);
    if cache.len() >= SEARCH_CACHE_CAP && !cache.contains_key(&key) {
        if let Some(victim) = cache
            .iter()
            .min_by_key(|(_, entry)| entry.last_used)
            .map(|(key, _)| key.clone())
        {
            cache.remove(&victim);
        }
    }
    cache.insert(
        key,
        CachedSearch {
            result: result.clone(),
            at: now,
            last_used: now,
            ttl,
        },
    );
}

fn home_cache_get(state: &AppState) -> Option<PluginHomeFeed> {
    let mut cache = state.home_cache.lock().unwrap();
    if let Some((generation, entry)) = cache.as_ref() {
        if *generation == state.auth_generation.load(Ordering::Acquire)
            && entry.at.elapsed() <= HOME_CACHE_TTL
        {
            return Some(entry.feed.clone());
        }
    }
    *cache = None;
    None
}

fn home_cache_put(state: &AppState, feed: &PluginHomeFeed, generation: u64) -> bool {
    let mut cache = state.home_cache.lock().unwrap();
    if state.auth_generation.load(Ordering::Acquire) != generation {
        return false;
    }
    *cache = Some((
        generation,
        CachedHome {
            feed: feed.clone(),
            at: Instant::now(),
        },
    ));
    true
}

async fn health(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> (HeaderMap, Json<Value>) {
    let mut body = json!({
        "ok": true,
        "status": "ok",
        "service": "ciacco-ytm-bridge",
        "version": VERSION,
        "authRequired": true,
        "serviceRunning": true,
    });
    // The supervisor may probe before loading its credential. No account details
    // are disclosed to unauthenticated or audio-matching callers.
    if bearer_authorized(&state.bearer_token, &headers) {
        let generation = state.auth_generation.load(Ordering::Acquire);
        let auth = state.auth_status();
        let mut extensions = serde_json::Map::new();
        // A held permit is only transient saturation, not lack of support.
        // Warmup is a separate capability from guest-only Home progress.
        if !state.audio_warmup_slot.is_closed() {
            extensions.insert("streamWarmup".into(), json!(1));
        }
        body["authenticated"] = json!(auth.authenticated);
        body["authMethod"] = json!(auth.method);
        body["ytDlp"] = json!(state.yt_dlp_bin.is_some());
        if !auth.authenticated
            && auth.state != "pending"
            && home_progress::available(&state, generation)
        {
            match home_progress::protocol_requested(&headers) {
                Some(home_progress::PROTOCOL_VERSION) => {
                    extensions.insert(
                        "homeProgress".into(),
                        json!(home_progress::PROTOCOL_VERSION),
                    );
                }
                Some(home_progress::CONDITIONAL_PROTOCOL_VERSION) => {
                    if let Some(token) = home_progress::generation_token(&state, generation) {
                        extensions.insert(
                            "homeProgress".into(),
                            json!(home_progress::CONDITIONAL_PROTOCOL_VERSION),
                        );
                        body["homeGeneration"] = json!(token);
                    }
                }
                _ => {}
            }
        }
        if !extensions.is_empty() {
            body["extensions"] = Value::Object(extensions);
        }
    }
    let mut response_headers = HeaderMap::new();
    response_headers.insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    (response_headers, Json(body))
}

fn clear_personalized_caches(state: &AppState) {
    *state
        .home_cache
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
    *state
        .home_progress_cache
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
    state
        .page_cache
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clear();
}

async fn auth_status(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<Json<AuthStatus>, ApiError> {
    check_auth(&state, &headers)?;
    Ok(Json(state.auth_status()))
}

async fn auth_start_device(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<Json<AuthStatus>, ApiError> {
    check_auth(&state, &headers)?;
    if state.has_session() {
        return Ok(Json(state.auth_status()));
    }
    let (already_pending, starting_epoch) = {
        let mut runtime = state
            .auth
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if runtime.state == "loggingOut" {
            return Err(ApiError::auth_unavailable());
        }
        let already_pending = if runtime.state == "pending" && runtime.user_code.is_some() {
            true
        } else {
            if let Some(task) = runtime.task.take() {
                task.abort();
            }
            false
        };
        (
            already_pending,
            state.auth_generation.load(Ordering::Acquire),
        )
    };
    if already_pending {
        return Ok(Json(state.auth_status()));
    }

    let code = state.rp.user_auth_get_code().await.map_err(account_error)?;
    let verification_url = code.verification_url.clone();
    let user_code = code.user_code.clone();
    let expires_in = code.expires_in;
    let generation = {
        let mut runtime = state
            .auth
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // A device-code request started before logout must never publish a
        // pending login into the logout epoch after its network await.
        if runtime.state == "loggingOut"
            || state.auth_generation.load(Ordering::Acquire) != starting_epoch
        {
            return Err(ApiError::auth_unavailable());
        }
        let generation = state.auth_generation.fetch_add(1, Ordering::SeqCst) + 1;
        *runtime = AuthRuntime {
            state: "pending".to_string(),
            verification_url: Some(verification_url),
            user_code: Some(user_code),
            expires_in: Some(expires_in),
            error: None,
            task: None,
        };
        generation
    };

    let rp = state.rp.clone();
    let worker_state = Arc::clone(&state);
    let task = tokio::spawn(async move {
        let result = rp.user_auth_wait_for_login(&code).await;
        if worker_state.auth_generation.load(Ordering::SeqCst) != generation {
            return;
        }
        let mut runtime = worker_state
            .auth
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if runtime.state != "pending"
            || worker_state.auth_generation.load(Ordering::SeqCst) != generation
        {
            return;
        }
        runtime.task = None;
        match result {
            Ok(()) => {
                worker_state.has_oauth.store(true, Ordering::Release);
                worker_state.auth_generation.fetch_add(1, Ordering::SeqCst);
                *runtime = AuthRuntime::connected();
                drop(runtime);
                clear_personalized_caches(&worker_state);
            }
            Err(_) => {
                runtime.state = "failed".to_string();
                runtime.verification_url = None;
                runtime.user_code = None;
                runtime.expires_in = None;
                runtime.error = Some(
                    "No se completó el inicio de sesión. Genera un código nuevo e inténtalo otra vez."
                        .to_string(),
                );
            }
        }
    });
    {
        let mut runtime = state
            .auth
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if runtime.state == "pending" && state.auth_generation.load(Ordering::Acquire) == generation
        {
            runtime.task = Some(task);
        } else {
            task.abort();
        }
    }
    Ok(Json(state.auth_status()))
}

async fn auth_logout(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<Json<AuthStatus>, ApiError> {
    check_auth(&state, &headers)?;
    let mut transition = LogoutTransition::begin(&state)?;
    // Revoke the restricted token before the first cancellation point.
    let revocation = revoke_compatibility_access(&state);
    let oauth_error = logout_error(state.rp.user_auth_logout().await);
    let cookie_error = logout_error(state.rp.user_auth_remove_cookie().await);
    let copy_removal = remove_cookie_copy(&state.cache_dir);
    transition.settle(
        oauth_error.is_none()
            && cookie_error.is_none()
            && revocation.is_ok()
            && copy_removal.is_ok(),
    );
    if let Some(error) = oauth_error.or(cookie_error) {
        return Err(error);
    }
    revocation.map_err(ApiError::bad_gateway)?;
    copy_removal
        .map_err(|e| ApiError::bad_gateway(format!("Failed removing optional cookie copy: {e}")))?;
    Ok(Json(state.auth_status()))
}

fn logout_error(result: Result<(), rustypipe::error::Error>) -> Option<ApiError> {
    use rustypipe::error::{AuthError, Error};
    match result {
        Ok(()) | Err(Error::Auth(AuthError::NoLogin)) => None,
        Err(error) => Some(account_error(error)),
    }
}

async fn collect_home_paginator<T: FromYtItem + Send>(
    state: &AppState,
    generation: u64,
    first: Paginator<T>,
    limit: usize,
    budget: Duration,
) -> (Vec<T>, Option<ApiError>) {
    collect_home_paginator_with(
        first,
        limit,
        budget,
        || state.auth_generation.load(Ordering::Acquire) == generation,
        |cursor| async move { fetch_continuation::<T>(&state.rp, &cursor).await },
    )
    .await
}

async fn collect_home_paginator_with<T, F, Fut>(
    first: Paginator<T>,
    limit: usize,
    budget: Duration,
    mut current: impl FnMut() -> bool,
    mut fetch: F,
) -> (Vec<T>, Option<ApiError>)
where
    F: FnMut(PageCursor) -> Fut,
    Fut: Future<Output = Result<Paginator<T>, rustypipe::error::Error>>,
{
    let started = Instant::now();
    let mut items = first.items;
    let mut ctoken = first.ctoken;
    let mut visitor = first.visitor_data;
    let endpoint = first.endpoint;
    let mut seen = std::collections::HashSet::new();
    let mut failure = None;
    while items.len() < limit {
        if !current() {
            return (Vec::new(), Some(ApiError::auth_unavailable()));
        }
        let Some(token) = ctoken.take() else {
            break;
        };
        let remaining = budget.saturating_sub(started.elapsed());
        if remaining.is_zero() || !seen.insert(token.clone()) {
            failure = Some(ApiError::upstream_unavailable());
            break;
        }
        let cursor = PageCursor {
            ctoken: token,
            endpoint,
            visitor_data: visitor.clone(),
            authenticated: true,
        };
        match tokio::time::timeout(remaining, fetch(cursor)).await {
            Ok(Ok(page)) => {
                if page.ctoken.as_ref().is_some_and(|next| seen.contains(next)) {
                    failure = Some(ApiError::upstream_unavailable());
                    break;
                }
                items.extend(page.items);
                ctoken = page.ctoken;
                if page.visitor_data.is_some() {
                    visitor = page.visitor_data;
                }
            }
            Ok(Err(err)) => {
                failure = Some(account_error(err));
                break;
            }
            Err(_) => {
                failure = Some(ApiError::upstream_unavailable());
                break;
            }
        }
    }
    if !current() {
        return (Vec::new(), Some(ApiError::auth_unavailable()));
    }
    items.truncate(limit);
    (items, failure)
}

async fn fetch_music_home_shelves(
    state: &Arc<AppState>,
    guest_only: bool,
) -> Result<Vec<PluginHomeShelf>, ApiError> {
    let payload = tokio::time::timeout(MUSIC_HOME_TIMEOUT, async {
        let query = home_catalog_query(&state.rp, guest_only);
        let visitor = match query.get_visitor_data(false).await {
            Ok(value) if !value.is_empty() => value,
            result => {
                if let Err(error) = result {
                    let error = guest_error(error);
                    if error.code == api_error::ApiErrorCode::RateLimited {
                        return Err(error);
                    }
                }
                match visionos_visitor_data(state).await {
                    Ok(visitor) => visitor,
                    Err(error) if error.code == api_error::ApiErrorCode::RateLimited => {
                        return Err(error)
                    }
                    Err(_) => String::new(),
                }
            }
        };
        let user_agent = state
            .rp
            .query()
            .user_agent(ClientType::DesktopMusic)
            .into_owned();
        let body = json!({
            "context": {
                "client": {
                    "clientName": "WEB_REMIX",
                    "clientVersion": WEB_REMIX_CLIENT_VERSION,
                    "platform": "DESKTOP",
                    "originalUrl": "https://music.youtube.com/",
                    "hl": "es",
                    "gl": "US",
                    "visitorData": &visitor,
                },
                "request": { "useSsl": true },
            },
            "browseId": "FEmusic_home",
        });
        let cookie = if !guest_only && state.has_cookie() {
            cookie_header_from_netscape(state)
        } else {
            None
        };
        let context = upstream_context(cookie.is_some());
        let mut request = state
            .http
            .post(MUSIC_HOME_URL)
            .header(header::USER_AGENT, user_agent)
            .header(header::ACCEPT_LANGUAGE, "es-ES,es;q=0.9,en;q=0.6")
            .header("X-YouTube-Client-Name", "67")
            .header("X-YouTube-Client-Version", WEB_REMIX_CLIENT_VERSION)
            .header("X-Goog-Visitor-Id", &visitor)
            .header("Origin", "https://music.youtube.com")
            .header("Referer", "https://music.youtube.com/");
        if let Some(cookie) = cookie {
            request = request
                .header(header::COOKIE, cookie)
                .header("X-Goog-AuthUser", "0");
        }
        let response = request
            .json(&body)
            .send()
            .await
            .map_err(ApiError::bad_gateway)?;
        if !response.status().is_success() {
            eprintln!("music home returned HTTP {}", response.status().as_u16());
            return Err(ApiError::from_upstream_status(
                response.status(),
                response.headers(),
                context,
            ));
        }
        response
            .json::<Value>()
            .await
            .map_err(ApiError::bad_gateway)
    })
    .await
    .map_err(ApiError::bad_gateway)??;
    Ok(parse_music_home_shelves(state, &payload))
}

async fn home_track_rows(
    state: &Arc<AppState>,
    items: Vec<TrackItem>,
    budget: HomeEnrichmentBudget,
) -> Vec<PluginTrack> {
    if items.is_empty() {
        return Vec::new();
    }
    budget
        .enrich_or(
            || enrich_track_items(state, items.clone(), ""),
            || fallback_track_rows(state, &items, ""),
        )
        .await
}

async fn home_video_rows(
    state: &Arc<AppState>,
    items: Vec<VideoItem>,
    budget: HomeEnrichmentBudget,
) -> Vec<PluginTrack> {
    budget
        .enrich_or(
            || enrich_video_items(state, items.clone()),
            || items.iter().map(|video| map_video(state, video)).collect(),
        )
        .await
}

async fn home_discovery_track_rows(
    state: &Arc<AppState>,
    items: Vec<TrackItem>,
    budget: HomeEnrichmentBudget,
    shelf_id: &'static str,
    deferred: &mut Option<Vec<DeferredHomeTracks>>,
) -> Vec<PluginTrack> {
    if let Some(deferred) = deferred {
        let rows = fallback_track_rows(state, &items, "");
        if items.iter().any(track_item_needs_details) {
            deferred.push(DeferredHomeTracks { shelf_id, items });
        }
        rows
    } else {
        home_track_rows(state, items, budget).await
    }
}

async fn recommendation_shelf(
    state: &Arc<AppState>,
    seed_id: Option<String>,
    authenticated: bool,
    enrichment_budget: HomeEnrichmentBudget,
) -> Result<Option<PluginHomeShelf>, ApiError> {
    let query = if authenticated {
        state.rp.query().authenticated()
    } else {
        state.rp.query().unauthenticated()
    };
    recommendation_shelf_with(
        state,
        seed_id,
        authenticated,
        enrichment_budget,
        |seed| async move { query.music_radio_track(seed.as_str()).await },
    )
    .await
}

async fn recommendation_shelf_with<F, Fut>(
    state: &Arc<AppState>,
    seed_id: Option<String>,
    authenticated: bool,
    enrichment_budget: HomeEnrichmentBudget,
    fetch_radio: F,
) -> Result<Option<PluginHomeShelf>, ApiError>
where
    F: FnOnce(String) -> Fut,
    Fut: Future<Output = Result<Paginator<TrackItem>, rustypipe::error::Error>>,
{
    let Some(seed_id) = seed_id else {
        return Ok(None);
    };
    let radio = tokio::time::timeout(HOME_RADIO_TIMEOUT, fetch_radio(seed_id.clone()))
        .await
        .map_err(ApiError::bad_gateway)?
        .map_err(|err| ApiError::from_rustypipe(err, upstream_context(authenticated)))?;
    let mut seen = std::collections::HashSet::new();
    seen.insert(seed_id);
    let tracks: Vec<TrackItem> = radio
        .items
        .into_iter()
        .filter(|track| !track.id.is_empty() && seen.insert(track.id.clone()))
        .take(HOME_RADIO_LIMIT)
        .collect();
    if tracks.is_empty() {
        return Ok(None);
    }
    let rows = home_track_rows(state, tracks, enrichment_budget).await;
    if rows.is_empty() {
        return Ok(None);
    }
    Ok(Some(PluginHomeShelf {
        id: "for-you".into(),
        title: "Para ti".into(),
        subtitle: "Recomendaciones de YouTube Music".into(),
        items: rows.into_iter().map(PluginSearchItem::Track).collect(),
        library: false,
    }))
}

async fn home(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    check_auth(&state, &headers)?;
    if let Some(permit) = home_progress::requested_generation(&state, &headers)? {
        return home_progress::conditional_classic(state, permit).await;
    }
    if let Some(feed) = home_cache_get(&state) {
        return Ok(Json(feed).into_response());
    }
    let generation = state.auth_generation.load(Ordering::Acquire);
    let prepared = build_home(Arc::clone(&state), false).await?;
    if state.auth_generation.load(Ordering::Acquire) != generation
        || (prepared.cacheable && !home_cache_put(&state, &prepared.feed, generation))
    {
        return Err(ApiError::auth_unavailable());
    }
    Ok(Json(prepared.feed).into_response())
}

fn home_catalog_query(rp: &RustyPipe, guest_only: bool) -> rustypipe::client::RustyPipeQuery {
    let query = rp.query();
    if guest_only {
        query.unauthenticated()
    } else {
        query
    }
}

async fn build_home(state: Arc<AppState>, guest_only: bool) -> Result<PreparedHome, ApiError> {
    let generation = state.auth_generation.load(Ordering::Acquire);
    let rp = state.rp.clone();
    let has_cookie = !guest_only && state.has_cookie();
    let charts_query = home_catalog_query(&rp, guest_only);
    let albums_query = home_catalog_query(&rp, guest_only);
    let videos_query = home_catalog_query(&rp, guest_only);
    let auth_queries = async {
        if !has_cookie {
            return None;
        }
        let albums = rp.query().authenticated();
        let playlists = rp.query().authenticated();
        let tracks = rp.query().authenticated();
        let artists = rp.query().authenticated();
        let history = rp.query().authenticated();
        let feed = rp.query().authenticated();
        Some(tokio::join!(
            albums.music_saved_albums(),
            playlists.music_saved_playlists(),
            tracks.music_saved_tracks(),
            artists.music_saved_artists(),
            history.music_history(),
            feed.subscription_feed(),
        ))
    };
    let (charts, new_albums, new_videos, auth_results, music_home_shelves) = tokio::join!(
        charts_query.music_charts(None),
        albums_query.music_new_albums(),
        videos_query.music_new_videos(),
        auth_queries,
        fetch_music_home_shelves(&state, guest_only),
    );
    if state.auth_generation.load(Ordering::Acquire) != generation {
        return Err(ApiError::auth_unavailable());
    }
    let (music_home_shelves, mut first_error) = match music_home_shelves {
        Ok(shelves) => (shelves, None),
        Err(error) => (Vec::new(), Some(error)),
    };
    // Limit only optional details, never the native or fallback shelf fetches.
    let enrichment_budget = HomeEnrichmentBudget::new(HOME_ENRICHMENT_BUDGET);
    // No preview if a fallback must still fetch and place a recommendation shelf.
    let mut deferred = (guest_only && !music_home_shelves.is_empty()).then(Vec::new);
    let mut discovery_shelves = Vec::new();
    let mut guest_seed: Option<String> = None;
    let mut first_new_album_id: Option<String> = None;

    match charts {
        Ok(charts) => {
            if let Some(track) = charts.top_tracks.first() {
                guest_seed.get_or_insert_with(|| track.id.clone());
            }
            if !charts.top_tracks.is_empty() {
                let rows = home_discovery_track_rows(
                    &state,
                    charts.top_tracks.iter().take(12).cloned().collect(),
                    enrichment_budget,
                    "charts-top",
                    &mut deferred,
                )
                .await;
                discovery_shelves.push(PluginHomeShelf {
                    id: "charts-top".into(),
                    title: "Éxitos ahora".into(),
                    subtitle: "Lo más escuchado en YouTube Music".into(),
                    items: rows.into_iter().map(PluginSearchItem::Track).collect(),
                    library: false,
                });
            }
            if !charts.trending_tracks.is_empty() {
                let rows = home_discovery_track_rows(
                    &state,
                    charts.trending_tracks.iter().take(12).cloned().collect(),
                    enrichment_budget,
                    "charts-trending",
                    &mut deferred,
                )
                .await;
                discovery_shelves.push(PluginHomeShelf {
                    id: "charts-trending".into(),
                    title: "Tendencias".into(),
                    subtitle: "Lo que está sonando esta semana".into(),
                    items: rows.into_iter().map(PluginSearchItem::Track).collect(),
                    library: false,
                });
            }
            if !charts.artists.is_empty() {
                discovery_shelves.push(PluginHomeShelf {
                    id: "charts-artists".into(),
                    title: "Artistas destacados".into(),
                    subtitle: "Los más escuchados del momento".into(),
                    items: charts
                        .artists
                        .iter()
                        .take(12)
                        .map(|a| PluginSearchItem::Artist(map_artist_item(&state, a)))
                        .collect(),
                    library: false,
                });
            }
            if !charts.playlists.is_empty() {
                discovery_shelves.push(PluginHomeShelf {
                    id: "charts-playlists".into(),
                    title: "Mezclas por género".into(),
                    subtitle: "Selecciones de YouTube Music".into(),
                    items: charts
                        .playlists
                        .iter()
                        .take(12)
                        .map(|p| PluginSearchItem::Playlist(map_playlist(&state, p)))
                        .collect(),
                    library: false,
                });
            }
        }
        Err(err) => {
            let error = guest_error(err);
            first_error = Some(match first_error.take() {
                Some(old) => old.prefer_specific(error),
                None => error,
            });
        }
    }

    match new_albums {
        Ok(albums) => {
            first_new_album_id = albums.first().map(|album| album.id.clone());
            if !albums.is_empty() {
                discovery_shelves.push(PluginHomeShelf {
                    id: "new-albums".into(),
                    title: "Nuevos álbumes".into(),
                    subtitle: "Lanzamientos recientes".into(),
                    items: albums
                        .iter()
                        .take(12)
                        .map(|a| PluginSearchItem::Album(map_album(&state, a)))
                        .collect(),
                    library: false,
                });
            }
        }
        Err(err) => {
            let error = guest_error(err);
            first_error = Some(
                first_error
                    .take()
                    .map_or(error.clone(), |old| old.prefer_specific(error)),
            );
        }
    }

    match new_videos {
        Ok(videos) => {
            if let Some(video) = videos.first() {
                guest_seed.get_or_insert_with(|| video.id.clone());
            }
            if !videos.is_empty() {
                let rows = home_discovery_track_rows(
                    &state,
                    videos.iter().take(12).cloned().collect(),
                    enrichment_budget,
                    "new-videos",
                    &mut deferred,
                )
                .await;
                discovery_shelves.push(PluginHomeShelf {
                    id: "new-videos".into(),
                    title: "Nuevos videos".into(),
                    subtitle: "Estrenos musicales".into(),
                    items: rows.into_iter().map(PluginSearchItem::Track).collect(),
                    library: false,
                });
            }
        }
        Err(err) => {
            let error = guest_error(err);
            first_error = Some(
                first_error
                    .take()
                    .map_or(error.clone(), |old| old.prefer_specific(error)),
            );
        }
    }

    let mut personal_shelves = Vec::new();
    let mut history_shelf = None;
    let mut saved_track_seed: Option<String> = None;
    let mut history_seed: Option<String> = None;

    if let Some((
        saved_albums,
        saved_playlists,
        saved_tracks,
        saved_artists,
        history,
        subscription_feed,
    )) = auth_results
    {
        let saved_albums = saved_albums.map_err(account_error);
        let saved_playlists = saved_playlists.map_err(account_error);
        let saved_tracks = saved_tracks.map_err(account_error);
        let saved_artists = saved_artists.map_err(account_error);
        let history = history.map_err(account_error);
        let subscription_feed = subscription_feed.map_err(account_error);
        for error in [
            saved_albums.as_ref().err(),
            saved_playlists.as_ref().err(),
            saved_tracks.as_ref().err(),
            saved_artists.as_ref().err(),
            history.as_ref().err(),
            subscription_feed.as_ref().err(),
        ]
        .into_iter()
        .flatten()
        {
            first_error = Some(match first_error.take() {
                Some(old) => old.prefer_specific(error.clone()),
                None => error.clone(),
            });
        }
        let (
            (saved_album_items, album_error),
            (saved_playlist_items, playlist_error),
            (saved_track_items, track_error),
            (saved_artist_items, artist_error),
        ) = tokio::join!(
            async {
                match saved_albums {
                    Ok(page) => {
                        collect_home_paginator(
                            &state,
                            generation,
                            page,
                            LIBRARY_SHELF_LIMIT,
                            LIBRARY_SHELF_BUDGET,
                        )
                        .await
                    }
                    Err(_) => (Vec::new(), None),
                }
            },
            async {
                match saved_playlists {
                    Ok(page) => {
                        collect_home_paginator(
                            &state,
                            generation,
                            page,
                            LIBRARY_SHELF_LIMIT,
                            LIBRARY_SHELF_BUDGET,
                        )
                        .await
                    }
                    Err(_) => (Vec::new(), None),
                }
            },
            async {
                match saved_tracks {
                    Ok(page) => {
                        collect_home_paginator(
                            &state,
                            generation,
                            page,
                            LIBRARY_SHELF_LIMIT,
                            LIBRARY_SHELF_BUDGET,
                        )
                        .await
                    }
                    Err(_) => (Vec::new(), None),
                }
            },
            async {
                match saved_artists {
                    Ok(page) => {
                        collect_home_paginator(
                            &state,
                            generation,
                            page,
                            LIBRARY_SHELF_LIMIT,
                            LIBRARY_SHELF_BUDGET,
                        )
                        .await
                    }
                    Err(_) => (Vec::new(), None),
                }
            },
        );
        for error in [album_error, playlist_error, track_error, artist_error]
            .into_iter()
            .flatten()
        {
            first_error = Some(match first_error.take() {
                Some(old) => old.prefer_specific(error),
                None => error,
            });
        }
        if state.auth_generation.load(Ordering::Acquire) != generation {
            return Err(ApiError::auth_unavailable());
        }
        if !saved_album_items.is_empty() {
            personal_shelves.push(PluginHomeShelf {
                id: "user-albums".into(),
                title: "Tus álbumes".into(),
                subtitle: "Álbumes guardados en tu biblioteca".into(),
                items: saved_album_items
                    .iter()
                    .map(|album| PluginSearchItem::Album(map_album(&state, album)))
                    .collect(),
                library: true,
            });
        }
        if !saved_playlist_items.is_empty() {
            personal_shelves.push(PluginHomeShelf {
                id: "user-playlists".into(),
                title: "Tus listas".into(),
                subtitle: "Playlists guardadas en tu biblioteca".into(),
                items: saved_playlist_items
                    .iter()
                    .map(|playlist| PluginSearchItem::Playlist(map_playlist(&state, playlist)))
                    .collect(),
                library: true,
            });
        }
        if !saved_track_items.is_empty() {
            saved_track_seed = saved_track_items.first().map(|track| track.id.clone());
            let rows = home_track_rows(&state, saved_track_items, enrichment_budget).await;
            if !rows.is_empty() {
                personal_shelves.push(PluginHomeShelf {
                    id: "user-tracks".into(),
                    title: "Tus canciones".into(),
                    subtitle: "Canciones guardadas y Me gusta".into(),
                    items: rows.into_iter().map(PluginSearchItem::Track).collect(),
                    library: true,
                });
            }
        }
        if !saved_artist_items.is_empty() {
            personal_shelves.push(PluginHomeShelf {
                id: "user-artists".into(),
                title: "Tus artistas".into(),
                subtitle: "Artistas que sigues en YouTube Music".into(),
                items: saved_artist_items
                    .iter()
                    .map(|artist| PluginSearchItem::Artist(map_artist_item(&state, artist)))
                    .collect(),
                library: true,
            });
        }
        if let Ok(history) = history {
            let tracks: Vec<TrackItem> =
                history.items.into_iter().map(|entry| entry.item).collect();
            history_seed = tracks.first().map(|track| track.id.clone());
            if !tracks.is_empty() {
                let rows = home_track_rows(
                    &state,
                    tracks.into_iter().take(12).collect(),
                    enrichment_budget,
                )
                .await;
                if !rows.is_empty() {
                    history_shelf = Some(PluginHomeShelf {
                        id: "user-history".into(),
                        title: "Escuchado recientemente".into(),
                        subtitle: "Tu historial en YouTube Music".into(),
                        items: rows.into_iter().map(PluginSearchItem::Track).collect(),
                        library: false,
                    });
                }
            }
        }
        if let Ok(feed) = subscription_feed {
            if !feed.items.is_empty() {
                let rows = home_video_rows(
                    &state,
                    feed.items.iter().take(12).cloned().collect(),
                    enrichment_budget,
                )
                .await;
                if !rows.is_empty() {
                    discovery_shelves.push(PluginHomeShelf {
                        id: "user-subscriptions".into(),
                        title: "Suscripciones".into(),
                        subtitle: "Novedades de tus canales".into(),
                        items: rows.into_iter().map(PluginSearchItem::Track).collect(),
                        library: false,
                    });
                }
            }
        }
    }

    let mut shelves = Vec::new();
    if !music_home_shelves.is_empty() {
        shelves.extend(music_home_shelves);
    } else if first_error
        .as_ref()
        .is_none_or(|error| error.code != api_error::ApiErrorCode::RateLimited)
    {
        let mut recommendation_seed = history_seed.or(saved_track_seed).or(guest_seed);
        if recommendation_seed.is_none() {
            if let Some(album_id) = first_new_album_id {
                let authenticated = !guest_only && state.has_session();
                let query = if authenticated {
                    rp.query().authenticated()
                } else {
                    home_catalog_query(&rp, guest_only)
                };
                let result = tokio::time::timeout(
                    Duration::from_secs(3),
                    query.music_album(album_id.as_str()),
                )
                .await
                .map_err(ApiError::bad_gateway)
                .and_then(|result| {
                    result.map_err(|error| {
                        ApiError::from_rustypipe(error, upstream_context(authenticated))
                    })
                });
                match result {
                    Ok(album) => {
                        recommendation_seed = album.tracks.first().map(|track| track.id.clone())
                    }
                    Err(error) => {
                        first_error = Some(match first_error.take() {
                            Some(old) => old.prefer_specific(error),
                            None => error,
                        });
                    }
                }
            }
        }
        match recommendation_shelf(
            &state,
            recommendation_seed,
            !guest_only && state.has_session(),
            enrichment_budget,
        )
        .await
        {
            Ok(Some(shelf)) => shelves.push(shelf),
            Ok(None) => {}
            Err(error) => {
                first_error = Some(match first_error.take() {
                    Some(old) => old.prefer_specific(error),
                    None => error,
                });
            }
        }
    }
    shelves.extend(personal_shelves);
    if let Some(shelf) = history_shelf {
        shelves.push(shelf);
    }
    shelves.extend(discovery_shelves);

    if state.auth_generation.load(Ordering::Acquire) != generation {
        return Err(ApiError::auth_unavailable());
    }
    PreparedHome::from_sources(
        PluginHomeFeed { shelves },
        deferred.unwrap_or_default(),
        enrichment_budget,
        first_error,
    )
}

async fn search(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(params): Query<SearchParams>,
) -> Result<Json<PluginSearchResult>, ApiError> {
    check_auth(&state, &headers)?;
    let query = params.q.trim().to_string();
    if query.is_empty() {
        return Ok(Json(PluginSearchResult {
            items: Vec::new(),
            next_page: None,
        }));
    }
    if query.chars().count() > MAX_SEARCH_QUERY_CHARS {
        return Err(ApiError::bad_request("Search query too long"));
    }

    let requested_kind = params.kind.trim().to_ascii_lowercase();
    let requested_kind = if requested_kind.is_empty() {
        "track".to_string()
    } else {
        requested_kind
    };
    let kind = canonical_search_kind(&requested_kind).ok_or_else(|| {
        ApiError::bad_request(format!("Unsupported search kind '{requested_kind}'"))
    })?;
    let page = params.page;
    let cache_key = format!("{kind}\x1f{}\x1f{page}", normalized_cache_query(&query));
    if let Some(cached) = search_cache_get(&state, &cache_key) {
        return Ok(Json(cached));
    }

    let (items, next_page) = match kind {
        "track" => {
            let key = format!("search:track:{query}");
            let rp = state.rp.clone();
            let qs = query.clone();
            let (items, next) =
                paginated_page::<TrackItem, _, _>(&state, key, page, false, move || {
                    let rp = rp.clone();
                    async move {
                        rp.query()
                            .music_search_tracks(qs.as_str())
                            .await
                            .map(|res| res.items)
                            .map_err(guest_error)
                    }
                })
                .await?;
            let rows =
                enrich_track_items_budgeted(&state, items, "", Some((cache_key.clone(), next)))
                    .await;
            (
                rows.into_iter().map(PluginSearchItem::Track).collect(),
                next,
            )
        }
        "video" => {
            let key = format!("search:video:{query}");
            let rp = state.rp.clone();
            let qs = query.clone();
            let (items, next) =
                paginated_page::<TrackItem, _, _>(&state, key, page, false, move || {
                    let rp = rp.clone();
                    async move {
                        rp.query()
                            .music_search_videos(qs.as_str())
                            .await
                            .map(|res| res.items)
                            .map_err(guest_error)
                    }
                })
                .await?;
            let rows =
                enrich_track_items_budgeted(&state, items, "", Some((cache_key.clone(), next)))
                    .await;
            (
                rows.into_iter().map(PluginSearchItem::Track).collect(),
                next,
            )
        }
        "album" => {
            let key = format!("search:album:{query}");
            let rp = state.rp.clone();
            let qs = query.clone();
            let (items, next) =
                paginated_page::<AlbumItem, _, _>(&state, key, page, false, move || {
                    let rp = rp.clone();
                    async move {
                        rp.query()
                            .music_search_albums(qs.as_str())
                            .await
                            .map(|res| res.items)
                            .map_err(guest_error)
                    }
                })
                .await?;
            (
                items
                    .iter()
                    .map(|a| PluginSearchItem::Album(map_album(&state, a)))
                    .collect(),
                next,
            )
        }
        "playlist" | "playlist-community" => {
            let community = kind == "playlist-community";
            let key = format!("search:playlist:{community}:{query}");
            let rp = state.rp.clone();
            let qs = query.clone();
            let (items, next) =
                paginated_page::<MusicPlaylistItem, _, _>(&state, key, page, false, move || {
                    let rp = rp.clone();
                    async move {
                        rp.query()
                            .music_search_playlists(qs.as_str(), community)
                            .await
                            .map(|res| res.items)
                            .map_err(guest_error)
                    }
                })
                .await?;
            (
                items
                    .iter()
                    .map(|p| PluginSearchItem::Playlist(map_playlist(&state, p)))
                    .collect(),
                next,
            )
        }
        "artist" => {
            let key = format!("search:artist:{query}");
            let rp = state.rp.clone();
            let qs = query.clone();
            let (items, next) =
                paginated_page::<ArtistItem, _, _>(&state, key, page, false, move || {
                    let rp = rp.clone();
                    async move {
                        rp.query()
                            .music_search_artists(qs.as_str())
                            .await
                            .map(|res| res.items)
                            .map_err(guest_error)
                    }
                })
                .await?;
            (
                items
                    .iter()
                    .map(|a| PluginSearchItem::Artist(map_artist_item(&state, a)))
                    .collect(),
                next,
            )
        }
        "all" => {
            let combined = combined_search(&state, &query, page).await?;
            (combined.items, combined.next_page)
        }
        _ => unreachable!("canonical_search_kind returned an unknown kind"),
    };

    let result = PluginSearchResult {
        items: dedupe_search_items(items),
        next_page,
    };
    if !matches!(kind, "track" | "video" | "all") {
        search_cache_put(&state, cache_key, &result);
    }
    Ok(Json(result))
}

fn dedupe_search_items(items: Vec<PluginSearchItem>) -> Vec<PluginSearchItem> {
    pagination::merge_pages([items])
}

async fn combined_search(
    state: &Arc<AppState>,
    query: &str,
    page: u32,
) -> Result<PluginSearchResult, ApiError> {
    let rp = state.rp.clone();
    let query = query.to_string();

    let tracks_future = {
        let rp = rp.clone();
        let qs = query.clone();
        paginated_page::<TrackItem, _, _>(
            state,
            format!("search:track:{query}"),
            page,
            false,
            move || {
                let rp = rp.clone();
                async move {
                    rp.query()
                        .music_search_tracks(qs.as_str())
                        .await
                        .map(|res| res.items)
                        .map_err(guest_error)
                }
            },
        )
    };
    let albums_future = {
        let rp = rp.clone();
        let qs = query.clone();
        paginated_page::<AlbumItem, _, _>(
            state,
            format!("search:album:{query}"),
            page,
            false,
            move || {
                let rp = rp.clone();
                async move {
                    rp.query()
                        .music_search_albums(qs.as_str())
                        .await
                        .map(|res| res.items)
                        .map_err(guest_error)
                }
            },
        )
    };
    let artists_future = {
        let rp = rp.clone();
        let qs = query.clone();
        paginated_page::<ArtistItem, _, _>(
            state,
            format!("search:artist:{query}"),
            page,
            false,
            move || {
                let rp = rp.clone();
                async move {
                    rp.query()
                        .music_search_artists(qs.as_str())
                        .await
                        .map(|res| res.items)
                        .map_err(guest_error)
                }
            },
        )
    };
    let playlists_future = {
        let qs = query.clone();
        paginated_page::<MusicPlaylistItem, _, _>(
            state,
            format!("search:playlist:false:{query}"),
            page,
            false,
            move || {
                let rp = rp.clone();
                async move {
                    rp.query()
                        .music_search_playlists(qs.as_str(), false)
                        .await
                        .map(|res| res.items)
                        .map_err(guest_error)
                }
            },
        )
    };

    let (tracks, albums, artists, playlists) = tokio::join!(
        tracks_future,
        albums_future,
        artists_future,
        playlists_future
    );

    let cache_key = format!("all\x1f{}\x1f{page}", normalized_cache_query(&query));
    let mut other_items = Vec::new();
    let mut next_page: Option<u32> = None;
    let mut first_error: Option<ApiError> = None;
    let mut succeeded = 0usize;

    macro_rules! collect {
        ($result:expr, $convert:expr) => {
            match $result {
                Ok((rows, next)) => {
                    succeeded += 1;
                    if let Some(next) = next {
                        next_page = Some(next_page.map_or(next, |current| current.max(next)));
                    }
                    for row in rows {
                        other_items.push($convert(row));
                    }
                }
                Err(error) => {
                    first_error = Some(
                        first_error
                            .take()
                            .map_or(error.clone(), |old| old.prefer_specific(error)),
                    );
                }
            }
        };
    }

    collect!(albums, |album| PluginSearchItem::Album(map_album(
        state, &album
    )));
    collect!(artists, |artist| PluginSearchItem::Artist(map_artist_item(
        state, &artist
    )));
    collect!(playlists, |playlist| PluginSearchItem::Playlist(
        map_playlist(state, &playlist)
    ));

    match tracks {
        Ok((rows, next)) => {
            let rows = pagination::dedup_exact_tracks(rows);
            if let Some(next) = next {
                next_page = Some(next_page.map_or(next, |current| current.max(next)));
            }
            let fallback_tracks = fallback_track_rows(state, &rows, "");
            let fallback_items = fallback_tracks
                .into_iter()
                .map(PluginSearchItem::Track)
                .chain(other_items.clone())
                .collect();
            let fallback_result = PluginSearchResult {
                items: dedupe_search_items(fallback_items),
                next_page,
            };
            search_cache_put_with_ttl(
                state,
                cache_key.clone(),
                &fallback_result,
                SEARCH_FALLBACK_TTL,
            );

            let Ok(background_slot) =
                Arc::clone(&state.search_background_slots).try_acquire_owned()
            else {
                return Ok(fallback_result);
            };

            let background_state = Arc::clone(state);
            let background_other = other_items.clone();
            let background_cache_key = cache_key.clone();
            let background_next_page = next_page;
            let mut task = tokio::spawn(async move {
                let _slot = background_slot;
                let enriched = enrich_track_items(&background_state, rows, "").await;
                let items = enriched
                    .into_iter()
                    .map(PluginSearchItem::Track)
                    .chain(background_other)
                    .collect();
                let result = PluginSearchResult {
                    items: dedupe_search_items(items),
                    next_page: background_next_page,
                };
                search_cache_put(&background_state, background_cache_key, &result);
                result.items
            });
            match tokio::time::timeout(SEARCH_ENRICH_BUDGET, &mut task).await {
                Ok(Ok(items)) => {
                    return Ok(PluginSearchResult { items, next_page });
                }
                Ok(Err(_)) => return Ok(fallback_result),
                Err(_) => return Ok(fallback_result),
            }
        }
        Err(error) => {
            first_error = Some(
                first_error
                    .take()
                    .map_or(error.clone(), |old| old.prefer_specific(error)),
            );
        }
    }

    if succeeded == 0 {
        return Err(first_error
            .unwrap_or_else(|| ApiError::bad_gateway("No search provider page succeeded")));
    }

    let result = PluginSearchResult {
        items: dedupe_search_items(other_items),
        next_page,
    };
    search_cache_put(state, cache_key, &result);
    Ok(result)
}

async fn get_album(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<PluginAlbumDetail>, ApiError> {
    check_auth(&state, &headers)?;
    let generation = state.auth_generation.load(Ordering::Acquire);
    let id = sanitize_remote_id(&id).ok_or_else(|| ApiError::bad_request("Invalid album id"))?;
    let (album, used_auth) =
        timed_result("album_catalog", music_album_with_session(&state, id)).await?;
    let generation = used_auth.then_some(generation);
    check_page_epoch(&state, generation)?;

    let album_meta = PluginAlbum {
        remote_id: album.id.clone(),
        title: album.name.clone(),
        artists: album.artists.iter().map(|a| a.name.clone()).collect(),
        year: album.year.map(u32::from),
        artwork_url: artwork_proxy_url(&state, best_thumb(&album.cover)),
    };
    let mut album_tracks = album.tracks;
    // The album cover is authoritative fallback art for rows on this album page.
    for track in &mut album_tracks {
        if track.cover.is_empty() {
            track.cover.clone_from(&album.cover);
        }
    }
    let tracks = timed_value(
        "album_enrich",
        enrich_detail_items_budgeted(&state, album_tracks, &album.name),
    )
    .await;

    account_checked_json(
        &state,
        generation,
        PluginAlbumDetail {
            album: album_meta,
            tracks: tracks.tracks,
        },
    )
}

async fn get_playlist(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<PluginPlaylistDetail>, ApiError> {
    check_auth(&state, &headers)?;
    let generation = state.auth_generation.load(Ordering::Acquire);
    let id = sanitize_remote_id(&id).ok_or_else(|| ApiError::bad_request("Invalid playlist id"))?;
    let catalog_timing = TimingSpan::new("playlist_catalog");
    let (playlist, used_auth) = music_playlist_with_session(&state, id).await?;
    let generation = used_auth.then_some(generation);
    check_page_epoch(&state, generation)?;

    let playlist_meta = PluginPlaylist {
        remote_id: playlist.id.clone(),
        title: playlist.name.clone(),
        track_count: playlist.track_count.and_then(|n| u32::try_from(n).ok()),
        artwork_url: artwork_proxy_url(&state, best_thumb(&playlist.thumbnail)),
    };

    let mut tracks = playlist.tracks.items;
    let mut ctoken = playlist.tracks.ctoken;
    let mut visitor = playlist.tracks.visitor_data;
    let endpoint = playlist.tracks.endpoint;
    let started = Instant::now();
    let mut pages = 0usize;
    let mut incomplete = false;
    let mut seen_tokens = HashSet::new();
    while let Some(token) = ctoken.take() {
        check_page_epoch(&state, generation)?;
        if pages >= MAX_PLAYLIST_PAGES
            || started.elapsed() >= PLAYLIST_TIME_BUDGET
            || !seen_tokens.insert(token.clone())
        {
            incomplete = true;
            break;
        }
        let query = state.rp.query();
        let query = if used_auth {
            query.authenticated()
        } else {
            query
        };
        let remaining = PLAYLIST_TIME_BUDGET.saturating_sub(started.elapsed());
        match tokio::time::timeout(
            remaining,
            query.continuation::<TrackItem, _>(token.as_str(), endpoint, visitor.as_deref()),
        )
        .await
        {
            Ok(Ok(page)) => {
                tracks.extend(page.items);
                ctoken = page.ctoken;
                if page.visitor_data.is_some() {
                    visitor = page.visitor_data;
                }
                pages += 1;
            }
            Ok(Err(err)) => {
                eprintln!("playlist continuation failed for {id}: {err}");
                incomplete = true;
                break;
            }
            Err(_) => {
                incomplete = true;
                break;
            }
        }
    }

    check_page_epoch(&state, generation)?;
    catalog_timing.finish(true);
    let mapped = timed_value(
        "playlist_enrich",
        enrich_detail_items_budgeted(&state, tracks, ""),
    )
    .await;

    account_checked_json(
        &state,
        generation,
        PluginPlaylistDetail {
            playlist: playlist_meta,
            tracks: mapped.tracks,
            incomplete,
        },
    )
}

async fn get_artist(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>, ApiError> {
    check_auth(&state, &headers)?;
    let initial_generation = state.auth_generation.load(Ordering::Acquire);
    let id = sanitize_remote_id(&id).ok_or_else(|| ApiError::bad_request("Invalid artist id"))?;
    let origin = format!("http://{}", public_host_port(state.bind_addr));
    let guest_at_start = disk_guest_current(&state, initial_generation);
    if guest_at_start {
        if let Some(value) = state
            .public_disk
            .get(
                persistent_cache::Kind::Artist,
                id,
                &origin,
                disk_guest_guard(&state, initial_generation),
            )
            .await
        {
            if disk_guest_current(&state, initial_generation) {
                return Ok(Json(value));
            }
        }
    }
    let (artist, used_auth) =
        timed_result("artist_catalog", music_artist_with_session(&state, id)).await?;
    let persist = guest_at_start && !used_auth && artist.id == id;
    let generation = used_auth.then_some(initial_generation);
    check_page_epoch(&state, generation)?;

    let artist_meta = PluginArtist {
        remote_id: artist.id.clone(),
        name: artist.name.clone(),
        artwork_url: artwork_proxy_url(&state, best_thumb(&artist.header_image)),
        subscriber_count: artist.subscriber_count,
    };
    let tracks = timed_value(
        "artist_enrich",
        enrich_detail_items_budgeted(&state, artist.tracks, ""),
    )
    .await;
    let albums: Vec<PluginAlbum> = artist.albums.iter().map(|a| map_album(&state, a)).collect();
    let playlists: Vec<PluginPlaylist> = artist
        .playlists
        .iter()
        .map(|p| map_playlist(&state, p))
        .collect();
    let similar: Vec<PluginArtist> = artist
        .similar_artists
        .iter()
        .map(|a| map_artist_item(&state, a))
        .collect();

    let response = json!({
        "artist": artist_meta,
        "description": artist.description,
        "tracks": tracks.tracks,
        "albums": albums,
        "playlists": playlists,
        "similarArtists": similar,
        "radioId": artist.radio_id,
    });
    // The 15-minute artist disk cache must not pin sparse rows merely because
    // this request exhausted its optional enrichment deadline/admission budget.
    if persist && tracks.completed && disk_guest_current(&state, initial_generation) {
        state.public_disk.put(
            persistent_cache::Kind::Artist,
            id,
            &origin,
            &response,
            disk_guest_guard(&state, initial_generation),
        );
    }
    account_checked_json(&state, generation, response)
}

fn disk_guest_current(state: &AppState, generation: u64) -> bool {
    if state.auth_generation.load(Ordering::Acquire) != generation || state.has_session() {
        return false;
    }
    state.auth.try_lock().is_ok_and(|runtime| {
        runtime.stable_guest()
            && state.auth_generation.load(Ordering::Acquire) == generation
            && !state.has_session()
    })
}

fn disk_guest_guard(state: &Arc<AppState>, generation: u64) -> persistent_cache::Guard {
    let state = Arc::downgrade(state);
    Box::new(move || {
        state
            .upgrade()
            .is_some_and(|state| disk_guest_current(&state, generation))
    })
}

fn artist_tracks_playlist_id(raw: Option<&str>) -> Result<Option<&str>, String> {
    raw.map(|id| {
        // Artist page links use browse IDs, but music_playlist expects a playlist ID.
        let id = id.trim();
        sanitize_remote_id(id.strip_prefix("VL").unwrap_or(id))
            .ok_or_else(|| "Invalid published artist tracks playlist ID".to_string())
    })
    .transpose()
}

fn artist_tracks_continuation(
    coverage: ArtistTracksCoverage,
    next_page: Option<u32>,
) -> (Option<u32>, bool) {
    if coverage == ArtistTracksCoverage::Popular {
        return (None, true);
    }
    let bounded = next_page.filter(|page| *page <= MAX_PAGE);
    (bounded, next_page != bounded)
}

async fn get_artist_tracks(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
    Query(params): Query<PageParams>,
) -> Result<Json<PluginArtistTracksPage>, ApiError> {
    check_auth(&state, &headers)?;
    let id = sanitize_remote_id(&id).ok_or_else(|| ApiError::bad_request("Invalid artist id"))?;
    if params.page > MAX_PAGE {
        return Err(ApiError::bad_request("Artist tracks page out of range"));
    }

    let page = params.page;
    let chain_key = format!("artist:tracks:{id}");
    let cached = tokio::time::timeout(
        ARTIST_TRACKS_TIME_BUDGET,
        state.public_artist_tracks.get_or_load(
            format!("{id}/{page}"),
            id,
            |entry| entry.matches_chain(&state, &chain_key, page),
            || fetch_public_artist_tracks(&state, id, &chain_key, page),
        ),
    )
    .await
    .map_err(|_| ApiError::bad_gateway("Artist tracks request timed out"))??;
    Ok(Json(cached.response))
}

fn artist_page_revision(state: &AppState, key: &str, page: u32) -> Option<u64> {
    state
        .page_cache
        .lock()
        .unwrap()
        .get(key)
        .filter(|chain| {
            chain.updated.elapsed() <= PAGE_CACHE_TTL && chain.cursors.get(page as usize).is_some()
        })
        .map(|chain| chain.revision)
}

async fn fetch_public_artist_tracks(
    state: &AppState,
    id: &str,
    chain_key: &str,
    page: u32,
) -> Result<CachedArtistTracks, ApiError> {
    let mut coverage = ArtistTracksCoverage::Published;
    let (tracks, next_page) =
        paginated_page::<TrackItem, _, _>(state, chain_key.to_owned(), page, false, || async {
            // Always public, even if the player has connected a YouTube account.
            let query = state.rp.query().unauthenticated();
            let artist = query.music_artist(id, false).await.map_err(guest_error)?;
            let Some(playlist_id) = artist_tracks_playlist_id(artist.tracks_playlist_id.as_deref())
                .map_err(ApiError::bad_gateway)?
            else {
                coverage = ArtistTracksCoverage::Popular;
                let mut popular = Paginator::default();
                popular.items = artist.tracks;
                return Ok(popular);
            };
            query
                .music_playlist(playlist_id)
                .await
                .map(|playlist| playlist.tracks)
                .map_err(guest_error)
        })
        .await?;
    let (next_page, incomplete) = artist_tracks_continuation(coverage, next_page);
    let cycle_truncated = state
        .page_cache
        .lock()
        .unwrap()
        .get(chain_key)
        .and_then(|chain| chain.incomplete_at)
        .is_some_and(|truncated_at| page >= truncated_at);
    // List metadata is sufficient; do not issue one enrichment request per song.
    let tracks = tracks
        .iter()
        .map(|track| map_track(state, track, ""))
        .collect();
    Ok(CachedArtistTracks {
        response: PluginArtistTracksPage {
            tracks,
            next_page,
            coverage,
            incomplete: incomplete || cycle_truncated,
        },
        chain_revision: artist_page_revision(state, chain_key, page),
    })
}

async fn get_radio(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath((kind, id)): AxumPath<(String, String)>,
    Query(params): Query<PageParams>,
) -> Result<Json<PluginTracksPage>, ApiError> {
    check_auth(&state, &headers)?;
    let id = sanitize_remote_id(&id).ok_or_else(|| ApiError::bad_request("Invalid radio id"))?;
    let kind = kind.trim().to_ascii_lowercase();
    let key = format!("radio:{kind}:{id}");

    let rp = state.rp.clone();
    let id_owned = id.to_string();
    let (tracks, next_page) = match kind.as_str() {
        "track" => {
            paginated_page::<TrackItem, _, _>(&state, key, params.page, false, move || {
                let rp = rp.clone();
                async move {
                    rp.query()
                        .music_radio_track(id_owned.as_str())
                        .await
                        .map_err(guest_error)
                }
            })
            .await?
        }
        "playlist" => {
            paginated_page::<TrackItem, _, _>(&state, key, params.page, false, move || {
                let rp = rp.clone();
                async move {
                    rp.query()
                        .music_radio_playlist(id_owned.as_str())
                        .await
                        .map_err(guest_error)
                }
            })
            .await?
        }
        "artist" => {
            let artist_id = id.to_string();
            let (tracks, next) =
                paginated_page::<TrackItem, _, _>(&state, key, params.page, false, move || {
                    let rp = rp.clone();
                    let artist_id = artist_id.clone();
                    async move {
                        let artist = rp
                            .query()
                            .music_artist(artist_id.as_str(), false)
                            .await
                            .map_err(guest_error)?;
                        let radio_id = artist
                            .radio_id
                            .ok_or_else(|| ApiError::not_found("Artist has no radio"))?;
                        rp.query()
                            .music_radio(radio_id.as_str())
                            .await
                            .map_err(guest_error)
                    }
                })
                .await?;
            (tracks, next)
        }
        other => {
            return Err(ApiError::bad_request(format!(
                "Unsupported radio kind '{other}' (expected track, playlist or artist)"
            )));
        }
    };

    let tracks = pagination::dedup_exact_tracks(tracks);
    let rows = pagination::merge_pages([enrich_detail_items_budgeted(&state, tracks, "")
        .await
        .tracks]);
    Ok(Json(PluginTracksPage {
        tracks: rows,
        next_page,
    }))
}

async fn get_related(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>, ApiError> {
    check_auth(&state, &headers)?;
    let id = sanitize_remote_id(&id).ok_or_else(|| ApiError::bad_request("Invalid track id"))?;
    let query = state.rp.query();
    let details = query.music_details(id).await.map_err(guest_error)?;
    let related_id = details
        .related_id
        .ok_or_else(|| ApiError::not_found("No related content for this track"))?;
    let related = query
        .music_related(related_id.as_str())
        .await
        .map_err(guest_error)?;
    let (tracks, other_versions) = tokio::join!(
        enrich_detail_items_budgeted(&state, related.tracks, ""),
        enrich_detail_items_budgeted(&state, related.other_versions, ""),
    );
    Ok(Json(json!({
        "tracks": tracks.tracks,
        "otherVersions": other_versions.tracks,
        "albums": related.albums.iter().map(|a| map_album(&state, a)).collect::<Vec<_>>(),
        "artists": related.artists.iter().map(|a| map_artist_item(&state, a)).collect::<Vec<_>>(),
        "playlists": related.playlists.iter().map(|p| map_playlist(&state, p)).collect::<Vec<_>>(),
    })))
}

async fn get_lyrics(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>, ApiError> {
    check_auth(&state, &headers)?;
    let id = sanitize_remote_id(&id).ok_or_else(|| ApiError::bad_request("Invalid track id"))?;
    let generation = state.auth_generation.load(Ordering::Acquire);
    let origin = format!("http://{}", public_host_port(state.bind_addr));
    let response = state
        .public_lyrics
        .get_or_load(id.to_owned(), id, lyrics_fit_cache, || async {
            // Unlike account collections, lyrics are always fetched as a guest.
            if disk_guest_current(&state, generation) {
                if let Some(value) = state
                    .public_disk
                    .get(
                        persistent_cache::Kind::Lyrics,
                        id,
                        &origin,
                        disk_guest_guard(&state, generation),
                    )
                    .await
                {
                    if disk_guest_current(&state, generation) {
                        return Ok(value);
                    }
                }
            }
            let query = state.rp.query().unauthenticated();
            let details = query.music_details(id).await.map_err(guest_error)?;
            let exact = details.track.id == id;
            let lyrics_id = details
                .lyrics_id
                .ok_or_else(|| ApiError::not_found("Track has no lyrics"))?;
            let lyrics = query
                .music_lyrics(lyrics_id.as_str())
                .await
                .map_err(guest_error)?;
            let response = json!({
                "body": lyrics.body,
                "footer": lyrics.footer,
            });
            if exact && disk_guest_current(&state, generation) {
                state.public_disk.put(
                    persistent_cache::Kind::Lyrics,
                    id,
                    &origin,
                    &response,
                    disk_guest_guard(&state, generation),
                );
            }
            Ok::<_, ApiError>(response)
        })
        .await?;
    Ok(Json(response))
}

fn lyrics_fit_cache(value: &Value) -> bool {
    let body = value.get("body").and_then(Value::as_str).unwrap_or("");
    let footer = value.get("footer").and_then(Value::as_str).unwrap_or("");
    !body.trim().is_empty()
        && body.len().saturating_add(footer.len()) <= LYRICS_CACHE_MAX_TEXT_BYTES
}

async fn user_playlists(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(params): Query<PageParams>,
) -> Result<Json<PluginPlaylistsPage>, ApiError> {
    check_auth(&state, &headers)?;
    let generation = Some(state.auth_generation.load(Ordering::Acquire));
    if !state.has_cookie() {
        return Err(ApiError::web_account_required());
    }
    let rp = state.rp.clone();
    let (items, next_page) = paginated_page::<MusicPlaylistItem, _, _>(
        &state,
        "user:playlists".into(),
        params.page,
        true,
        move || {
            let rp = rp.clone();
            async move {
                rp.query()
                    .authenticated()
                    .music_saved_playlists()
                    .await
                    .map_err(account_error)
            }
        },
    )
    .await?;
    account_checked_json(
        &state,
        generation,
        PluginPlaylistsPage {
            playlists: items.iter().map(|p| map_playlist(&state, p)).collect(),
            next_page,
        },
    )
}

async fn user_likes(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(params): Query<PageParams>,
) -> Result<Json<PluginTracksPage>, ApiError> {
    check_auth(&state, &headers)?;
    let generation = Some(state.auth_generation.load(Ordering::Acquire));
    if !state.has_cookie() {
        return Err(ApiError::web_account_required());
    }
    let rp = state.rp.clone();
    let (items, next_page) = paginated_page::<TrackItem, _, _>(
        &state,
        "user:likes".into(),
        params.page,
        true,
        move || {
            let rp = rp.clone();
            async move {
                rp.query()
                    .authenticated()
                    .music_liked_tracks()
                    .await
                    .map(|playlist| playlist.tracks)
                    .map_err(account_error)
            }
        },
    )
    .await?;
    check_page_epoch(&state, generation)?;
    let rows = enrich_track_items(&state, items, "").await;
    account_checked_json(
        &state,
        generation,
        PluginTracksPage {
            tracks: rows,
            next_page,
        },
    )
}

async fn user_subscriptions(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(params): Query<PageParams>,
) -> Result<Json<PluginSubscriptionsPage>, ApiError> {
    check_auth(&state, &headers)?;
    let generation = Some(state.auth_generation.load(Ordering::Acquire));
    if !state.has_cookie() {
        return Err(ApiError::web_account_required());
    }
    let rp = state.rp.clone();
    let artists_rp = rp.clone();
    let ((artists, artists_next), (tracks, tracks_next)) = tokio::try_join!(
        paginated_page::<ArtistItem, _, _>(
            &state,
            "user:artists".into(),
            params.page,
            true,
            move || {
                let rp = artists_rp.clone();
                async move {
                    rp.query()
                        .authenticated()
                        .music_saved_artists()
                        .await
                        .map_err(account_error)
                }
            },
        ),
        paginated_page::<VideoItem, _, _>(
            &state,
            "user:subscriptions".into(),
            params.page,
            true,
            move || {
                let rp = rp.clone();
                async move {
                    rp.query()
                        .authenticated()
                        .subscription_feed()
                        .await
                        .map_err(account_error)
                }
            },
        ),
    )?;
    check_page_epoch(&state, generation)?;
    let rows = enrich_video_items(&state, tracks).await;
    account_checked_json(
        &state,
        generation,
        PluginSubscriptionsPage {
            artists: artists.iter().map(|a| map_artist_item(&state, a)).collect(),
            tracks: rows,
            next_page: tracks_next.or(artists_next),
        },
    )
}

fn media_filename(remote_id: &str, prefer_low: bool) -> String {
    if prefer_low {
        format!("{remote_id}.low.m4a")
    } else {
        format!("{remote_id}.m4a")
    }
}

fn local_media_stream(
    state: &AppState,
    filename: &str,
    prefer_low: bool,
    token: &str,
) -> ResolvedStream {
    let mut headers = HashMap::new();
    headers.insert("Authorization".to_string(), format!("Bearer {token}"));
    ResolvedStream {
        url: format!(
            "http://{}/v1/media/{filename}",
            public_host_port(state.bind_addr)
        ),
        headers,
        mime: Some("audio/mp4".to_string()),
        bitrate: Some(if prefer_low { 64 } else { 128 }),
        loudness_db: None,
        duration_ms: None,
        expires_at: None,
    }
}

fn local_audio_stream(
    state: &AppState,
    remote_id: &str,
    meta: &AudioMeta,
    token: &str,
) -> ResolvedStream {
    let mut headers = HashMap::new();
    headers.insert("Authorization".to_string(), format!("Bearer {token}"));
    ResolvedStream {
        url: format!(
            "http://{}/v1/audio/{remote_id}",
            public_host_port(state.bind_addr)
        ),
        headers,
        mime: Some(meta.mime.clone()),
        bitrate: meta.bitrate,
        loudness_db: meta.loudness_db,
        duration_ms: meta.duration_ms,
        expires_at: None,
    }
}

fn audio_track_for(state: &AppState, remote_id: &str) -> Result<Arc<ProxyTrack>, ApiError> {
    admitted_audio_track(state, remote_id, false)
}

fn audio_proxy_busy() -> ApiError {
    ApiError {
        status: StatusCode::SERVICE_UNAVAILABLE,
        code: api_error::ApiErrorCode::UpstreamUnavailable,
        message: "Audio proxy is busy; retry shortly".into(),
        retry_after_ms: Some(1_000),
    }
}

fn admitted_audio_track(
    state: &AppState,
    remote_id: &str,
    warmup: bool,
) -> Result<Arc<ProxyTrack>, ApiError> {
    let mut map = state.audio_tracks.lock().unwrap();
    if warmup {
        // Preserve one live-track slot for an actual playback request. Never
        // make foreground playback compete with a warmup of the same live track.
        let live = map
            .values()
            .filter(|entry| Arc::strong_count(&entry.track) > 1)
            .count();
        if live >= AUDIO_TRACK_CACHE_CAP - 1
            || map
                .get(remote_id)
                .is_some_and(|entry| Arc::strong_count(&entry.track) > 1)
        {
            return Err(audio_proxy_busy());
        }
    }
    if let Some(entry) = map.get_mut(remote_id) {
        entry.last_used = Instant::now();
        return Ok(Arc::clone(&entry.track));
    }
    if map.len() >= AUDIO_TRACK_CACHE_CAP {
        let oldest = map
            .iter()
            // An in-flight response still owns this track, including its
            // range permits and retry state. Eviction would duplicate them.
            .filter(|(_, entry)| Arc::strong_count(&entry.track) == 1)
            .min_by_key(|(_, entry)| entry.last_used)
            .map(|(key, _)| key.clone())
            .ok_or_else(audio_proxy_busy)?;
        map.remove(&oldest);
    }
    let track = Arc::new(ProxyTrack::new(remote_id));
    map.insert(
        remote_id.to_string(),
        CachedAudioTrack {
            track: Arc::clone(&track),
            last_used: Instant::now(),
        },
    );
    Ok(track)
}

impl ProxyTrack {
    fn new(remote_id: &str) -> Self {
        Self {
            remote_id: remote_id.to_string(),
            desired_itag: AtomicU32::new(PREFERRED_AUDIO_ITAG),
            prefer_secondary: AtomicBool::new(false),
            meta: AsyncRwLock::new(None),
            primary: AsyncRwLock::new(None),
            secondary: AsyncRwLock::new(None),
            resolve: AsyncMutex::new(()),
            primary_failure: AudioRetryGate::default(),
            secondary_failure: AudioRetryGate::default(),
            rate_limit: AudioRetryGate::default(),
            range_slots: tokio::sync::Semaphore::new(AUDIO_RANGE_CONCURRENCY),
            cache: AsyncMutex::new(PrefixCache::default()),
            prefix_fill: AsyncMutex::new(()),
        }
    }

    async fn ready_primary(&self) -> Option<(UpstreamStream, AudioMeta)> {
        let primary = self.primary.read().await.clone()?;
        if !primary.is_valid() {
            return None;
        }
        let meta = self.meta.read().await.clone()?;
        primary.is_compatible_with(&meta).then_some((primary, meta))
    }

    async fn ready_secondary(&self) -> Option<UpstreamStream> {
        let current = self.secondary.read().await.clone()?;
        if !current.is_valid() {
            return None;
        }
        let announced = self.meta.read().await.clone()?;
        let expected_itag = self
            .primary
            .read()
            .await
            .as_ref()
            .and_then(|source| source.itag)
            .unwrap_or_else(|| self.desired_itag.load(Ordering::Acquire));
        if !current.is_compatible_with(&announced) || current.itag != Some(expected_itag) {
            return None;
        }
        Some(current)
    }

    async fn has_ready_secondary(&self) -> bool {
        self.ready_secondary().await.is_some()
    }

    fn remember_rate_limit(&self, error: &ApiError) {
        if error.status == StatusCode::TOO_MANY_REQUESTS {
            self.rate_limit.remember(
                error,
                Duration::from_millis(error.retry_after_ms.unwrap_or(30_000).max(1)),
            );
        }
    }

    async fn resolve_with_backoff<T>(
        &self,
        source: &AudioRetryGate,
        attempt: impl std::future::Future<Output = Result<T, ApiError>>,
    ) -> Result<T, ApiError> {
        self.rate_limit.check()?;
        source.check()?;
        let result = attempt.await;
        if let Err(error) = &result {
            if error.status == StatusCode::TOO_MANY_REQUESTS {
                self.remember_rate_limit(error);
            } else {
                source.remember(error, AUDIO_RESOLUTION_BACKOFF);
            }
        }
        result
    }

    async fn ensure_primary(
        self: &Arc<Self>,
        state: &Arc<AppState>,
    ) -> Result<(UpstreamStream, AudioMeta), ApiError> {
        if let Some(ready) = self.ready_primary().await {
            return Ok(ready);
        }
        let _guard = self.resolve.lock().await;
        if let Some(ready) = self.ready_primary().await {
            return Ok(ready);
        }
        self.resolve_with_backoff(&self.primary_failure, async {
            let announced = self.meta.read().await.clone();
            let wanted = announced
                .as_ref()
                .map(|_| self.desired_itag.load(Ordering::Acquire));
            let (upstream, meta) =
                resolve_primary_with_fallback(state, &self.remote_id, wanted).await?;
            let previous = self.primary.read().await.clone();
            if let Some(announced) = announced.as_ref() {
                let expected = previous.unwrap_or_else(|| UpstreamStream {
                    url: upstream.url.clone(),
                    headers: HashMap::new(),
                    expires_unix: 0,
                    itag: wanted,
                    mime: announced.mime.clone(),
                    total_len: announced.total_len,
                });
                validate_primary_refresh(&expected, announced, &upstream, &meta)
                    .map_err(|_| ApiError::stale_stream())?;
            }
            if let Some(itag) = upstream.itag {
                self.desired_itag.store(itag, Ordering::Release);
            }
            *self.primary.write().await = Some(upstream.clone());
            *self.meta.write().await = Some(meta.clone());
            Ok((upstream, meta))
        })
        .await
    }

    async fn refresh_primary(
        self: &Arc<Self>,
        state: &Arc<AppState>,
        stale_url: &str,
    ) -> Result<UpstreamStream, ApiError> {
        self.refresh_primary_with(stale_url, |wanted| {
            resolve_primary_with_fallback(state, &self.remote_id, wanted)
        })
        .await
    }

    async fn refresh_primary_with<F, Fut>(
        self: &Arc<Self>,
        stale_url: &str,
        resolve: F,
    ) -> Result<UpstreamStream, ApiError>
    where
        F: FnOnce(Option<u32>) -> Fut,
        Fut: std::future::Future<Output = Result<(UpstreamStream, AudioMeta), ApiError>>,
    {
        let _guard = self.resolve.lock().await;
        if let Some(current) = self.primary.read().await.clone() {
            if current.url != stale_url && current.is_valid() {
                return Ok(current);
            }
        }
        let announced = self
            .meta
            .read()
            .await
            .clone()
            .ok_or_else(ApiError::stale_stream)?;
        let previous = self
            .primary
            .read()
            .await
            .clone()
            .unwrap_or_else(|| UpstreamStream {
                url: stale_url.to_string(),
                headers: HashMap::new(),
                expires_unix: 0,
                itag: Some(self.desired_itag.load(Ordering::Acquire)),
                mime: announced.mime.clone(),
                total_len: announced.total_len,
            });
        let wanted = Some(self.desired_itag.load(Ordering::Acquire));
        // A URL rejected by the proxy must never remain eligible in the cache
        // merely because its advertised expiration is in the future.
        if let Some(current) = self.primary.write().await.as_mut() {
            if current.url == stale_url {
                current.expires_unix = 0;
            }
        }
        self.resolve_with_backoff(&self.primary_failure, async {
            let (upstream, meta) = resolve(wanted).await?;
            validate_primary_refresh(&previous, &announced, &upstream, &meta)
                .map_err(|_| ApiError::stale_stream())?;
            if upstream.url == stale_url || !upstream.is_valid() {
                return Err(ApiError::stale_stream());
            }
            *self.primary.write().await = Some(upstream.clone());
            if self.meta.read().await.is_none() {
                *self.meta.write().await = Some(meta);
            }
            Ok(upstream)
        })
        .await
    }

    async fn ensure_secondary(
        self: &Arc<Self>,
        state: &Arc<AppState>,
    ) -> Result<UpstreamStream, ApiError> {
        if let Some(current) = self.ready_secondary().await {
            return Ok(current);
        }
        let _guard = self.resolve.lock().await;
        if let Some(current) = self.ready_secondary().await {
            return Ok(current);
        }
        self.resolve_with_backoff(&self.secondary_failure, async {
            let yt_dlp_bin = state
                .yt_dlp_bin
                .as_ref()
                .ok_or_else(ApiError::upstream_unavailable)?;
            let announced = self.meta.read().await.clone();
            let wanted = self
                .secondary
                .read()
                .await
                .as_ref()
                .and_then(|stream| stream.itag)
                .unwrap_or_else(|| self.desired_itag.load(Ordering::Acquire));
            let (upstream, meta) = resolve_via_yt_dlp(
                state,
                yt_dlp_bin,
                &self.remote_id,
                wanted,
                announced.as_ref().map(|meta| meta.mime.as_str()),
            )
            .await?;
            if announced.is_some() && upstream.itag != Some(wanted) {
                return Err(ApiError::stale_stream());
            }
            validate_audio_representation(announced.as_ref(), upstream.itag, &meta)
                .map_err(|_| ApiError::upstream_unavailable())?;
            if announced.is_none() {
                if let Some(itag) = upstream.itag {
                    self.desired_itag.store(itag, Ordering::Release);
                }
            }
            *self.secondary.write().await = Some(upstream.clone());
            if self.meta.read().await.is_none() {
                *self.meta.write().await = Some(meta);
            }
            Ok(upstream)
        })
        .await
    }

    async fn refresh_secondary(
        self: &Arc<Self>,
        state: &Arc<AppState>,
        stale_url: &str,
    ) -> Result<UpstreamStream, ApiError> {
        let _guard = self.resolve.lock().await;
        if let Some(current) = self.ready_secondary().await {
            if current.url != stale_url {
                return Ok(current);
            }
        }
        // A failed/cancelled refresh must not leave the rejected URL reusable.
        if let Some(current) = self.secondary.write().await.as_mut() {
            if current.url == stale_url {
                current.expires_unix = 0;
            }
        }
        self.resolve_with_backoff(&self.secondary_failure, async {
            let yt_dlp_bin = state
                .yt_dlp_bin
                .as_ref()
                .ok_or_else(ApiError::upstream_unavailable)?;
            let announced = self.meta.read().await.clone();
            let wanted = self
                .secondary
                .read()
                .await
                .as_ref()
                .and_then(|stream| stream.itag)
                .unwrap_or_else(|| self.desired_itag.load(Ordering::Acquire));
            let (upstream, meta) = resolve_via_yt_dlp(
                state,
                yt_dlp_bin,
                &self.remote_id,
                wanted,
                announced.as_ref().map(|meta| meta.mime.as_str()),
            )
            .await?;
            if upstream.url == stale_url
                || !upstream.is_valid()
                || (announced.is_some() && upstream.itag != Some(wanted))
            {
                return Err(ApiError::stale_stream());
            }
            validate_audio_representation(announced.as_ref(), upstream.itag, &meta)
                .map_err(|_| ApiError::upstream_unavailable())?;
            if announced.is_none() {
                if let Some(itag) = upstream.itag {
                    self.desired_itag.store(itag, Ordering::Release);
                }
            }
            *self.secondary.write().await = Some(upstream.clone());
            if self.meta.read().await.is_none() {
                *self.meta.write().await = Some(meta);
            }
            Ok(upstream)
        })
        .await
    }
}

fn parse_youtube_visitor_data(html: &str) -> Option<String> {
    const MARKER: &str = "\"VISITOR_DATA\":";
    let marker_at = html.find(MARKER)? + MARKER.len();
    let rest = html[marker_at..].trim_start();
    if !rest.starts_with('"') {
        return None;
    }
    let mut escaped = false;
    let mut closing = None;
    for (index, character) in rest.char_indices().skip(1) {
        if escaped {
            escaped = false;
            continue;
        }
        if character == '\\' {
            escaped = true;
            continue;
        }
        if character == '"' {
            closing = Some(index);
            break;
        }
    }
    let decoded: String = serde_json::from_str(&rest[..=closing?]).ok()?;
    (!decoded.is_empty() && decoded.len() <= 4096 && !decoded.chars().any(char::is_control))
        .then_some(decoded)
}

async fn visionos_visitor_data(state: &AppState) -> Result<String, ApiError> {
    timed_result("visitor", visionos_visitor_data_inner(state)).await
}

async fn visionos_visitor_data_inner(state: &AppState) -> Result<String, ApiError> {
    let mut cached = state.visitor.lock().await;
    if let Some(entry) = cached.as_ref() {
        if entry.at.elapsed() < VISIONOS_VISITOR_TTL && !entry.value.is_empty() {
            return Ok(entry.value.clone());
        }
    }
    let response = state
        .http
        .get(MUSIC_HOME_PAGE_URL)
        .header(header::USER_AGENT, NAVIGATION_USER_AGENT)
        .header(
            header::ACCEPT,
            "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        )
        .header(header::ACCEPT_LANGUAGE, "en-US,en;q=0.9")
        .send()
        .await
        .map_err(ApiError::bad_gateway)?;
    let status = response.status();
    if !status.is_success() {
        return Err(ApiError::from_upstream_status(
            status,
            response.headers(),
            upstream_context(false),
        ));
    }
    let html = response.text().await.map_err(ApiError::bad_gateway)?;
    let value = parse_youtube_visitor_data(&html).ok_or_else(ApiError::upstream_unavailable)?;
    *cached = Some(CachedVisitor {
        value: value.clone(),
        at: Instant::now(),
    });
    Ok(value)
}

fn spawn_runtime_warmup(state: Arc<AppState>) {
    if std::env::var("YTM_NO_WARMUP").ok().as_deref() == Some("1") {
        return;
    }
    tokio::spawn(async move {
        let visitor_state = Arc::clone(&state);
        let search_state = Arc::clone(&state);
        let _ = tokio::time::timeout(Duration::from_secs(10), async move {
            let query = search_state.rp.query();
            let _ = tokio::join!(
                visionos_visitor_data(&visitor_state),
                query.music_search_tracks("music"),
            );
        })
        .await;
    });
}

fn valid_visionos_audio_url(raw: &str) -> Option<reqwest::Url> {
    let url = reqwest::Url::parse(raw).ok()?;
    if url.scheme() != "https"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || url.port().is_some_and(|port| port != 443)
    {
        return None;
    }
    let host = url.host_str()?.to_ascii_lowercase();
    // Only media CDN hosts and the media endpoint, never a generic Google URL.
    // The shared HTTP client does not follow redirects.
    (host.ends_with(".googlevideo.com")
        && host.split('.').all(|label| {
            !label.is_empty()
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        })
        && (url.path() == "/videoplayback" || url.path().starts_with("/videoplayback/")))
    .then_some(url)
}

fn parse_u64ish(value: Option<&Value>) -> Option<u64> {
    match value? {
        Value::Number(number) => number.as_u64(),
        Value::String(text) => text.trim().parse::<u64>().ok(),
        _ => None,
    }
}

fn parse_f32ish(value: Option<&Value>) -> Option<f32> {
    let parsed = match value? {
        Value::Number(number) => number.as_f64()? as f32,
        Value::String(text) => text.trim().parse::<f32>().ok()?,
        _ => return None,
    };
    parsed.is_finite().then_some(parsed)
}

fn visionos_expires_in_seconds(player: &Value) -> Option<u64> {
    parse_u64ish(player.pointer("/streamingData/expiresInSeconds"))
}

fn parse_visionos_audio_format(
    player: &Value,
    wanted_itag: Option<u32>,
    now: u64,
) -> Result<VisionosAudioFormat, ApiError> {
    let status = player
        .pointer("/playabilityStatus/status")
        .and_then(Value::as_str)
        .unwrap_or("");
    if status != "OK" {
        return Err(if status == "LOGIN_REQUIRED" {
            ApiError::auth_unavailable()
        } else {
            ApiError::upstream_unavailable()
        });
    }
    let formats = player
        .pointer("/streamingData/adaptiveFormats")
        .and_then(Value::as_array)
        .ok_or_else(ApiError::upstream_unavailable)?;
    let expires_in = visionos_expires_in_seconds(player);
    let fallback_duration_ms = parse_u64ish(player.pointer("/videoDetails/lengthSeconds"))
        .and_then(|seconds| seconds.checked_mul(1000));
    let mut candidates: Vec<VisionosAudioFormat> = Vec::new();
    let mut matching_expired = false;
    for format in formats {
        if format
            .get("drmTrackType")
            .is_some_and(|value| !value.is_null())
        {
            continue;
        }
        let Some(raw_url) = format.get("url").and_then(Value::as_str) else {
            continue;
        };
        let Some(url) = valid_visionos_audio_url(raw_url) else {
            continue;
        };
        let mime = format
            .get("mimeType")
            .and_then(Value::as_str)
            .unwrap_or("")
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        if !mime.starts_with("audio/") {
            continue;
        }
        let Some(itag) = format
            .get("itag")
            .and_then(Value::as_u64)
            .and_then(|value| u32::try_from(value).ok())
        else {
            continue;
        };
        let total_len = parse_u64ish(format.get("contentLength"))
            .or_else(|| parse_clen_param(url.as_str()))
            .unwrap_or(0);
        let bitrate = format
            .get("bitrate")
            .and_then(Value::as_u64)
            .and_then(|bps| u32::try_from(bps / 1000).ok())
            .filter(|value| *value > 0);
        let loudness_db = parse_f32ish(format.get("loudnessDb"));
        let duration_ms = parse_u64ish(format.get("approxDurationMs")).or(fallback_duration_ms);
        let expires_unix = parse_expire_param(url.as_str())
            .or_else(|| expires_in.map(|seconds| now.saturating_add(seconds)))
            .unwrap_or_else(|| now.saturating_add(1800))
            .min(now.saturating_add(6 * 3600));
        if expires_unix <= now.saturating_add(30) {
            matching_expired |= wanted_itag.is_none_or(|wanted| itag == wanted);
            continue;
        }
        candidates.push(VisionosAudioFormat {
            url: url.as_str().to_string(),
            mime,
            total_len,
            bitrate,
            loudness_db,
            duration_ms,
            itag,
            expires_unix,
        });
    }
    if candidates.is_empty() {
        return Err(if matching_expired {
            ApiError::stale_stream()
        } else {
            ApiError::upstream_unavailable()
        });
    }
    if let Some(wanted) = wanted_itag {
        return candidates
            .iter()
            .find(|candidate| candidate.itag == wanted)
            .cloned()
            .ok_or_else(|| {
                if matching_expired {
                    ApiError::stale_stream()
                } else {
                    ApiError::upstream_unavailable()
                }
            });
    }
    for preferred in [PREFERRED_AUDIO_ITAG, FALLBACK_AUDIO_ITAG] {
        if let Some(found) = candidates
            .iter()
            .find(|candidate| candidate.itag == preferred)
        {
            return Ok(found.clone());
        }
    }
    candidates
        .iter()
        .filter(|candidate| candidate.mime == "audio/mp4")
        .max_by_key(|candidate| candidate.bitrate.unwrap_or(0))
        .cloned()
        .or_else(|| {
            candidates
                .iter()
                .max_by_key(|candidate| candidate.bitrate.unwrap_or(0))
                .cloned()
        })
        .ok_or_else(ApiError::upstream_unavailable)
}

fn visionos_player_request_body(remote_id: &str, visitor_data: &str) -> Value {
    json!({
        "context": {
            "client": {
                "clientName": VISIONOS_CLIENT_NAME,
                "clientVersion": VISIONOS_CLIENT_VERSION,
                "deviceMake": "Apple",
                "deviceModel": "RealityDevice17,1",
                "userAgent": VISIONOS_USER_AGENT,
                "osName": "visionOS",
                "osVersion": "26.5.23O471",
                "hl": "en",
                "gl": "US",
                "visitorData": visitor_data,
            }
        },
        "videoId": remote_id,
        "contentCheckOk": true,
        "racyCheckOk": true,
    })
}

async fn fetch_visionos_player(state: &AppState, remote_id: &str) -> Result<Value, ApiError> {
    for attempt in 0..2 {
        let visitor = visionos_visitor_data(state).await?;
        let response = state
            .http
            .post(VISIONOS_PLAYER_URL)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::USER_AGENT, VISIONOS_USER_AGENT)
            .header("X-YouTube-Client-Name", VISIONOS_CLIENT_HEADER_NAME)
            .header("X-YouTube-Client-Version", VISIONOS_CLIENT_HEADER_VERSION)
            .header("X-Goog-Visitor-Id", &visitor)
            .json(&visionos_player_request_body(remote_id, &visitor))
            .send()
            .await
            .map_err(ApiError::bad_gateway)?;
        let status = response.status();
        if !status.is_success() {
            if matches!(
                status,
                StatusCode::BAD_REQUEST | StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
            ) {
                let mut cached = state.visitor.lock().await;
                if cached.as_ref().is_some_and(|entry| entry.value == visitor) {
                    *cached = None;
                }
                if attempt == 0 {
                    // Only a one-shot renewal of the anonymous visitor token.
                    continue;
                }
            }
            return Err(ApiError::from_upstream_status(
                status,
                response.headers(),
                upstream_context(false),
            ));
        }
        return response
            .json::<Value>()
            .await
            .map_err(ApiError::bad_gateway);
    }
    Err(ApiError::upstream_unavailable())
}

async fn resolve_via_visionos(
    state: &AppState,
    remote_id: &str,
    wanted_itag: Option<u32>,
) -> Result<(UpstreamStream, AudioMeta), ApiError> {
    let started = Instant::now();
    let player = tokio::time::timeout(
        VISIONOS_PLAYER_TIMEOUT,
        fetch_visionos_player(state, remote_id),
    )
    .await
    .map_err(ApiError::bad_gateway)??;
    let format = parse_visionos_audio_format(&player, wanted_itag, now_unix())?;
    let mut headers = HashMap::new();
    headers.insert("User-Agent".to_string(), VISIONOS_USER_AGENT.to_string());
    let total_len = if format.total_len > 0 {
        format.total_len
    } else {
        probe_stream_total(&state.http, &format.url, &headers).await?
    };
    if total_len == 0 {
        return Err(ApiError::upstream_unavailable());
    }
    eprintln!(
        "audio[{remote_id}]: VISIONOS resolved in {} ms (itag={}, total={} bytes)",
        started.elapsed().as_millis(),
        format.itag,
        total_len
    );
    Ok((
        UpstreamStream {
            url: format.url,
            headers,
            expires_unix: format.expires_unix,
            itag: Some(format.itag),
            mime: format.mime.clone(),
            total_len,
        },
        AudioMeta {
            total_len,
            mime: format.mime,
            bitrate: format.bitrate,
            loudness_db: format.loudness_db,
            duration_ms: format.duration_ms,
        },
    ))
}

async fn resolve_primary_with_fallback(
    state: &AppState,
    remote_id: &str,
    wanted_itag: Option<u32>,
) -> Result<(UpstreamStream, AudioMeta), ApiError> {
    // A loopback fixture can opt out of every real provider request, including
    // on a regression that unexpectedly admits an unseeded track.
    #[cfg(test)]
    if let Some(attempts) = &state.fixture_audio_resolver_attempts {
        attempts.fetch_add(1, Ordering::SeqCst);
        return Err(ApiError::upstream_unavailable());
    }
    match resolve_via_visionos(state, remote_id, wanted_itag).await {
        Ok(result) => Ok(result),
        Err(error) if error.code == api_error::ApiErrorCode::RateLimited => Err(error),
        Err(visionos_error) => {
            eprintln!("audio[{remote_id}]: VISIONOS falló ({visionos_error}); probando RustyPipe");
            resolve_via_rustypipe(state, remote_id, wanted_itag)
                .await
                .map_err(|rustypipe_error| visionos_error.prefer_specific(rustypipe_error))
        }
    }
}

async fn fetch_ios_player(
    rp: &RustyPipe,
    remote_id: &str,
    has_session: bool,
) -> Result<VideoPlayer, ApiError> {
    let clients = [ClientType::Ios];
    let account_failure = if has_session {
        let query = rp.query().authenticated();
        match query.player_from_clients(remote_id, &clients).await {
            Ok(player) => return Ok(player),
            Err(error) => Some(account_error(error)),
        }
    } else {
        None
    };
    if let Some(error) = account_failure
        .as_ref()
        .filter(|err| err.code == api_error::ApiErrorCode::RateLimited)
    {
        return Err(error.clone());
    }
    rp.query()
        .unauthenticated()
        .player_from_clients(remote_id, &clients)
        .await
        .map_err(guest_error)
        .map_err(|error| account_failure.map_or(error.clone(), |old| old.prefer_specific(error)))
}

async fn resolve_via_rustypipe(
    state: &AppState,
    remote_id: &str,
    wanted_itag: Option<u32>,
) -> Result<(UpstreamStream, AudioMeta), ApiError> {
    let player = fetch_ios_player(&state.rp, remote_id, state.has_session()).await?;

    let candidates: Vec<_> = player
        .audio_streams
        .iter()
        .filter(|s| s.drm_track_type.is_none() && valid_visionos_audio_url(&s.url).is_some())
        .collect();
    let stream = if let Some(itag) = wanted_itag {
        candidates
            .iter()
            .copied()
            .find(|s| s.itag == itag)
            .ok_or_else(ApiError::upstream_unavailable)?
    } else {
        [PREFERRED_AUDIO_ITAG, FALLBACK_AUDIO_ITAG]
            .into_iter()
            .find_map(|itag| candidates.iter().copied().find(|s| s.itag == itag))
            .or_else(|| {
                candidates
                    .iter()
                    .copied()
                    .filter(|s| s.format == AudioFormat::M4a)
                    .max_by_key(|s| s.bitrate)
            })
            .or_else(|| candidates.iter().copied().max_by_key(|s| s.bitrate))
            .ok_or_else(ApiError::upstream_unavailable)?
    };

    let query = state.rp.query();
    let mut headers = HashMap::new();
    headers.insert(
        "User-Agent".to_string(),
        query.user_agent(player.client_type).into_owned(),
    );
    let mime = stream
        .mime
        .split(';')
        .next()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("audio/mp4")
        .to_string();
    let now = now_unix();
    let valid_until = player.valid_until.unix_timestamp();
    let expires_unix = parse_expire_param(&stream.url)
        .unwrap_or(u64::MAX)
        .min(u64::try_from(valid_until).unwrap_or(0))
        .min(now.saturating_add(6 * 3600));
    if expires_unix <= now.saturating_add(30) {
        return Err(ApiError::stale_stream());
    }
    let mut total_len = stream.size;
    if total_len == 0 {
        total_len = probe_stream_total(&state.http, &stream.url, &headers).await?;
    }
    if total_len == 0 {
        return Err(ApiError::upstream_unavailable());
    }
    Ok((
        UpstreamStream {
            url: stream.url.clone(),
            headers,
            expires_unix,
            itag: Some(stream.itag),
            mime: mime.clone(),
            total_len,
        },
        AudioMeta {
            total_len,
            mime,
            bitrate: Some((stream.bitrate / 1000).max(1)),
            loudness_db: stream.loudness_db.filter(|value| value.is_finite()),
            duration_ms: stream.duration_ms.map(u64::from),
        },
    ))
}

async fn probe_stream_total(
    http: &reqwest::Client,
    url: &str,
    headers: &HashMap<String, String>,
) -> Result<u64, ApiError> {
    let mut request = http
        .get(url)
        .header(header::RANGE, "bytes=0-0")
        .header(header::ACCEPT_ENCODING, "identity");
    for (name, value) in headers {
        if let (Ok(name), Ok(value)) = (
            reqwest::header::HeaderName::from_bytes(name.as_bytes()),
            reqwest::header::HeaderValue::from_str(value),
        ) {
            request = request.header(name, value);
        }
    }
    let response = request
        .send()
        .await
        .map_err(|_| ApiError::upstream_unavailable())?;
    if response.status() != StatusCode::PARTIAL_CONTENT {
        return Err(ApiError::from_upstream_status(
            response.status(),
            response.headers(),
            api_error::UpstreamContext::SignedStream,
        ));
    }
    if response
        .headers()
        .get_all(header::CONTENT_RANGE)
        .iter()
        .count()
        != 1
        || response
            .headers()
            .get_all(header::CONTENT_ENCODING)
            .iter()
            .any(|value| {
                !value
                    .to_str()
                    .is_ok_and(|raw| raw.trim().eq_ignore_ascii_case("identity"))
            })
    {
        return Err(ApiError::upstream_unavailable());
    }
    let content_range = response
        .headers()
        .get(header::CONTENT_RANGE)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(ApiError::upstream_unavailable)?;
    let (start, end, total) = upstream_content_range(content_range)
        .filter(|(start, end, _)| *start == 0 && *end == 0)
        .ok_or_else(ApiError::upstream_unavailable)?;
    debug_assert_eq!((start, end), (0, 0));
    if response.content_length().is_some_and(|length| length != 1) {
        return Err(ApiError::upstream_unavailable());
    }
    // Drain one-byte probes so HTTP/1.1 connections can be reused.
    read_bounded_upstream_body(response, 1)
        .await
        .map_err(|err| err.api)?;
    Ok(total)
}

fn header_map_from_ytdlp(meta: &Value) -> HashMap<String, String> {
    let mut headers = HashMap::new();
    if let Some(obj) = meta.get("http_headers").and_then(Value::as_object) {
        for (key, value) in obj {
            if let Some(val) = value.as_str() {
                if matches!(
                    key.to_ascii_lowercase().as_str(),
                    "user-agent" | "accept" | "accept-language" | "referer" | "origin"
                ) && val.len() < 1024
                    && header::HeaderValue::from_str(val).is_ok()
                {
                    headers.insert(key.clone(), val.to_string());
                }
            }
        }
    }
    headers
}

fn parse_clen_param(url: &str) -> Option<u64> {
    reqwest::Url::parse(url).ok().and_then(|parsed| {
        parsed
            .query_pairs()
            .find(|(key, _)| key == "clen")
            .and_then(|(_, value)| value.parse::<u64>().ok())
            .filter(|value| *value > 0)
    })
}

fn ytdlp_format_selector(wanted_itag: u32, announced_mime: Option<&str>) -> String {
    match announced_mime {
        Some("audio/webm") => format!("{wanted_itag}/bestaudio[ext=webm]"),
        Some("audio/mp4") => format!("{wanted_itag}/bestaudio[ext=m4a]"),
        _ => wanted_itag.to_string(),
    }
}

fn ytdlp_format_itag(meta: &Value) -> Result<u32, String> {
    meta.get("format_id")
        .and_then(Value::as_str)
        .ok_or_else(|| "yt-dlp did not report format_id".to_string())?
        .trim()
        .parse::<u32>()
        .map_err(|_| "yt-dlp reported a non-numeric format_id".to_string())
}

fn ytdlp_audio_mime(meta: &Value) -> Option<&'static str> {
    match meta.get("ext").and_then(Value::as_str) {
        Some("m4a") => Some("audio/mp4"),
        Some("webm") => Some("audio/webm"),
        _ => None,
    }
}

async fn resolve_via_yt_dlp(
    state: &AppState,
    yt_dlp_bin: &Path,
    remote_id: &str,
    wanted_itag: u32,
    announced_mime: Option<&str>,
) -> Result<(UpstreamStream, AudioMeta), ApiError> {
    let format_sel = ytdlp_format_selector(wanted_itag, announced_mime);
    let mut cmd = tokio::process::Command::new(yt_dlp_bin);
    cmd.kill_on_drop(true);
    cmd.args([
        "--ignore-config",
        "--skip-download",
        "--extractor-args",
        "youtube:player_client=visionos",
        "--no-playlist",
        "--no-warnings",
        "--no-progress",
        "-f",
        &format_sel,
        "-j",
    ]);
    let cookies_path = state.cache_dir.join("cookies.txt");
    if state.has_cookie() && cookies_path.is_file() {
        cmd.arg("--cookies").arg(&cookies_path);
    }
    cmd.arg(format!("https://www.youtube.com/watch?v={remote_id}"));
    hide_console_tokio(&mut cmd);

    let output = tokio::time::timeout(YTDLP_RESOLVE_TIMEOUT, cmd.output())
        .await
        .map_err(|_| ApiError::upstream_unavailable())?
        .map_err(|_| ApiError::upstream_unavailable())?;
    if !output.status.success() {
        return Err(ApiError::upstream_unavailable());
    }
    let meta: Value =
        serde_json::from_slice(&output.stdout).map_err(|_| ApiError::upstream_unavailable())?;
    let url = meta
        .get("url")
        .and_then(Value::as_str)
        .filter(|u| valid_visionos_audio_url(u).is_some())
        .ok_or_else(ApiError::upstream_unavailable)?
        .to_string();
    let headers = header_map_from_ytdlp(&meta);
    let format_itag = ytdlp_format_itag(&meta).map_err(|_| ApiError::upstream_unavailable())?;
    let mime = ytdlp_audio_mime(&meta)
        .ok_or_else(ApiError::upstream_unavailable)?
        .to_string();
    let bitrate = meta
        .get("abr")
        .and_then(Value::as_f64)
        .filter(|b| *b > 0.0)
        .map(|b| b.round() as u32);
    let loudness_db = meta
        .get("loudness")
        .and_then(Value::as_f64)
        .filter(|value| value.is_finite())
        .map(|value| value as f32);
    let duration_ms = meta
        .get("duration")
        .and_then(Value::as_f64)
        .filter(|value| *value > 0.0)
        .map(|value| (value * 1000.0).round() as u64);
    let meta_len = meta
        .get("filesize")
        .and_then(Value::as_u64)
        .or_else(|| parse_clen_param(&url))
        .unwrap_or(0);
    let total_len = if meta_len > 0 {
        meta_len
    } else {
        probe_stream_total(&state.http, &url, &headers).await?
    };
    if total_len == 0 {
        return Err(ApiError::upstream_unavailable());
    }
    let now = now_unix();
    let expires_unix = parse_expire_param(&url)
        .map(|expire| expire.min(now + 6 * 3600))
        .unwrap_or(now + 1800);
    if expires_unix <= now.saturating_add(30) {
        return Err(ApiError::stale_stream());
    }
    Ok((
        UpstreamStream {
            url,
            headers,
            expires_unix,
            itag: Some(format_itag),
            mime: mime.clone(),
            total_len,
        },
        AudioMeta {
            total_len,
            mime,
            bitrate,
            loudness_db,
            duration_ms,
        },
    ))
}

#[derive(Debug)]
struct UpstreamRangeError {
    message: String,
    refresh: bool,
    api: ApiError,
}

impl std::fmt::Display for UpstreamRangeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

fn upstream_content_range(raw: &str) -> Option<(u64, u64, u64)> {
    let (range, total) = raw.trim().strip_prefix("bytes ")?.split_once('/')?;
    let (start, end) = range.split_once('-')?;
    let start = start.trim().parse::<u64>().ok()?;
    let end = end.trim().parse::<u64>().ok()?;
    let total = total.trim().parse::<u64>().ok()?;
    (start <= end && end < total).then_some((start, end, total))
}

fn upstream_mime_matches(headers: &HeaderMap, expected: &str) -> bool {
    let Some(content_type) = headers.get(header::CONTENT_TYPE) else {
        return true;
    };
    content_type
        .to_str()
        .ok()
        .and_then(|raw| raw.split(';').next())
        .is_some_and(|raw| raw.trim().eq_ignore_ascii_case(expected))
}

fn full_body_can_complete_range(
    start: u64,
    end: u64,
    total: u64,
    content_length: Option<u64>,
) -> bool {
    total <= AUDIO_FULL_BODY_MAX_BYTES
        && end.checked_add(1) == Some(total)
        && start <= end
        && content_length == Some(total)
}

async fn read_bounded_upstream_body(
    mut response: reqwest::Response,
    expected: u64,
) -> Result<Vec<u8>, UpstreamRangeError> {
    let capacity = usize::try_from(expected).map_err(|_| UpstreamRangeError {
        message: "tamaño de respuesta upstream inválido".to_string(),
        refresh: false,
        api: ApiError::upstream_unavailable(),
    })?;
    let mut bytes = Vec::with_capacity(capacity);
    loop {
        let next = response.chunk().await.map_err(|_| UpstreamRangeError {
            message: "lectura incompleta del rango upstream".to_string(),
            // Network errors do not prove the URL has expired. Retain its
            // representation and let the transport retry on a later request.
            refresh: false,
            api: ApiError::upstream_unavailable(),
        })?;
        let Some(chunk) = next else {
            break;
        };
        if bytes.len().saturating_add(chunk.len()) > capacity {
            return Err(UpstreamRangeError {
                message: "la respuesta upstream excede el rango solicitado".to_string(),
                refresh: false,
                api: ApiError::upstream_unavailable(),
            });
        }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.len() as u64 != expected {
        return Err(UpstreamRangeError {
            message: format!(
                "rango upstream incompleto: {} de {expected} bytes",
                bytes.len()
            ),
            refresh: false,
            api: ApiError::upstream_unavailable(),
        });
    }
    Ok(bytes)
}

async fn fetch_upstream_range(
    http: &reqwest::Client,
    source: &UpstreamStream,
    start: u64,
    end: u64,
) -> Result<Vec<u8>, UpstreamRangeError> {
    if start > end || end >= source.total_len {
        return Err(UpstreamRangeError {
            message: "invalid upstream audio chunk bounds".into(),
            refresh: false,
            api: ApiError::upstream_unavailable(),
        });
    }
    let expected = end - start + 1;
    let ranged = format!("bytes={start}-{end}");
    let mut request = http
        .get(&source.url)
        .header(header::RANGE, ranged.as_str())
        .header(header::ACCEPT_ENCODING, "identity");
    for (name, value) in &source.headers {
        if let (Ok(name), Ok(value)) = (
            reqwest::header::HeaderName::from_bytes(name.as_bytes()),
            reqwest::header::HeaderValue::from_str(value),
        ) {
            request = request.header(name, value);
        }
    }
    let response = request.send().await.map_err(|err| UpstreamRangeError {
        message: if err.is_timeout() {
            "timeout leyendo el rango upstream".to_string()
        } else {
            "error de transporte leyendo el rango upstream".to_string()
        },
        refresh: false,
        api: ApiError::upstream_unavailable(),
    })?;
    let status = response.status();
    if !status.is_success() {
        let refresh = matches!(
            status,
            StatusCode::UNAUTHORIZED
                | StatusCode::FORBIDDEN
                | StatusCode::GONE
                | StatusCode::RANGE_NOT_SATISFIABLE
        );
        let api = if refresh {
            ApiError::stale_stream()
        } else {
            ApiError::from_upstream_status(
                status,
                response.headers(),
                api_error::UpstreamContext::SignedStream,
            )
        };
        return Err(UpstreamRangeError {
            message: format!(
                "upstream respondió {} al rango {start}-{end}",
                status.as_u16()
            ),
            refresh,
            api,
        });
    }
    if !upstream_mime_matches(response.headers(), &source.mime) {
        return Err(UpstreamRangeError {
            message: "upstream cambió el Content-Type del audio".to_string(),
            refresh: true,
            api: ApiError::upstream_unavailable(),
        });
    }
    if response
        .headers()
        .get_all(header::CONTENT_ENCODING)
        .iter()
        .any(|value| {
            !value
                .to_str()
                .is_ok_and(|raw| raw.trim().eq_ignore_ascii_case("identity"))
        })
    {
        return Err(UpstreamRangeError {
            message: "upstream returned an encoded byte range".into(),
            refresh: false,
            api: ApiError::upstream_unavailable(),
        });
    }
    if status == StatusCode::OK {
        if !full_body_can_complete_range(start, end, source.total_len, response.content_length()) {
            return Err(UpstreamRangeError {
                message: format!(
                    "upstream 200 no permite un rango limitado y coherente de {} bytes",
                    source.total_len
                ),
                refresh: false,
                api: ApiError::upstream_unavailable(),
            });
        }
        let body = read_bounded_upstream_body(response, source.total_len).await?;
        return Ok(body[start as usize..].to_vec());
    }

    if status != StatusCode::PARTIAL_CONTENT {
        return Err(UpstreamRangeError {
            message: format!(
                "upstream respondió {} al rango {start}-{end}",
                status.as_u16()
            ),
            refresh: false,
            api: ApiError::upstream_unavailable(),
        });
    }
    let content_range = response
        .headers()
        .get(header::CONTENT_RANGE)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| UpstreamRangeError {
            message: "upstream 206 no devolvió Content-Range".to_string(),
            refresh: true,
            api: ApiError::upstream_unavailable(),
        })?;
    if response
        .headers()
        .get_all(header::CONTENT_RANGE)
        .iter()
        .count()
        != 1
    {
        return Err(UpstreamRangeError {
            message: "upstream returned multiple Content-Range values".into(),
            refresh: true,
            api: ApiError::upstream_unavailable(),
        });
    }
    if upstream_content_range(content_range) != Some((start, end, source.total_len)) {
        return Err(UpstreamRangeError {
            message: "Content-Range inesperado".into(),
            refresh: true,
            api: ApiError::upstream_unavailable(),
        });
    }
    if response
        .content_length()
        .is_some_and(|length| length != expected)
    {
        return Err(UpstreamRangeError {
            message: "Content-Length no coincide con Content-Range".into(),
            refresh: true,
            api: ApiError::upstream_unavailable(),
        });
    }
    if expected > AUDIO_CHUNK_BYTES {
        return Err(UpstreamRangeError {
            message: "upstream range exceeds the chunk budget".into(),
            refresh: false,
            api: ApiError::upstream_unavailable(),
        });
    }
    read_bounded_upstream_body(response, expected).await
}

async fn fetch_primary_range(
    track: &Arc<ProxyTrack>,
    state: &Arc<AppState>,
    start: u64,
    end: u64,
) -> Result<Vec<u8>, ApiError> {
    let (source, _) = track.ensure_primary(state).await?;
    match fetch_upstream_range(&state.http, &source, start, end).await {
        Ok(bytes) => Ok(bytes),
        Err(err) if err.refresh => {
            if track.has_ready_secondary().await {
                if let Some(current) = track.primary.write().await.as_mut() {
                    if current.url == source.url {
                        current.expires_unix = 0;
                    }
                }
                return Err(err.api);
            }
            eprintln!(
                "audio[{}]: refreshing primary audio URL after {}",
                track.remote_id, err.message
            );
            let refreshed = track
                .refresh_primary(state, &source.url)
                .await
                .map_err(|refresh_err| err.api.prefer_specific(refresh_err))?;
            match fetch_upstream_range(&state.http, &refreshed, start, end).await {
                Ok(bytes) => Ok(bytes),
                Err(err) => {
                    if err.refresh {
                        if let Some(current) = track.primary.write().await.as_mut() {
                            if current.url == refreshed.url {
                                current.expires_unix = 0;
                            }
                        }
                    }
                    Err(err.api)
                }
            }
        }
        Err(err) => Err(err.api),
    }
}

async fn fetch_secondary_range(
    track: &Arc<ProxyTrack>,
    state: &Arc<AppState>,
    start: u64,
    end: u64,
) -> Result<Vec<u8>, ApiError> {
    let source = track.ensure_secondary(state).await?;
    match fetch_upstream_range(&state.http, &source, start, end).await {
        Ok(bytes) => Ok(bytes),
        Err(err) if err.refresh => {
            eprintln!(
                "audio[{}]: refreshing yt-dlp URL after {}",
                track.remote_id, err.message
            );
            let refreshed = track
                .refresh_secondary(state, &source.url)
                .await
                .map_err(|refresh_err| err.api.prefer_specific(refresh_err))?;
            match fetch_upstream_range(&state.http, &refreshed, start, end).await {
                Ok(bytes) => Ok(bytes),
                Err(err) => {
                    if err.refresh {
                        if let Some(current) = track.secondary.write().await.as_mut() {
                            if current.url == refreshed.url {
                                current.expires_unix = 0;
                            }
                        }
                    }
                    Err(err.api)
                }
            }
        }
        Err(err) => Err(err.api),
    }
}

async fn fetch_audio_chunk(
    track: &Arc<ProxyTrack>,
    state: &Arc<AppState>,
    pos: u64,
    end: u64,
) -> Result<Vec<u8>, ApiError> {
    // Bound active requests per track even when a player issues many overlapping
    // seeks. The permit drops with the request future on cancellation.
    let _slot = track
        .range_slots
        .acquire()
        .await
        .map_err(|_| ApiError::upstream_unavailable())?;
    track.rate_limit.check()?;
    let desired_end = end.min(pos.saturating_add(AUDIO_CHUNK_BYTES - 1));
    let result = if track.prefer_secondary.load(Ordering::Acquire) {
        fetch_secondary_range(track, state, pos, desired_end).await
    } else {
        match fetch_primary_range(track, state, pos, desired_end).await {
            Ok(bytes) => Ok(bytes),
            Err(primary_err) => {
                if state.yt_dlp_bin.is_none() || primary_err.status == StatusCode::TOO_MANY_REQUESTS
                {
                    Err(primary_err)
                } else {
                    eprintln!(
                "audio[{}]: primary range {pos}-{desired_end} failed ({primary_err}); switching to yt-dlp fallback for this track",
                track.remote_id
            );
                    let result = fetch_secondary_range(track, state, pos, desired_end)
                        .await
                        .map_err(|secondary_err| primary_err.prefer_specific(secondary_err));
                    if result.is_ok() {
                        track.prefer_secondary.store(true, Ordering::Release);
                    }
                    result
                }
            }
        }
    };
    if let Err(error) = &result {
        track.remember_rate_limit(error);
    }
    result
}

async fn cached_audio_chunk(track: &ProxyTrack, pos: u64, end: u64) -> Option<(Bytes, u64)> {
    let cache = track.cache.lock().await;
    let cached_len = cache.bytes.len() as u64;
    if pos >= cached_len {
        return None;
    }
    let take_end = end
        .min(cached_len - 1)
        .min(pos.saturating_add(AUDIO_CHUNK_BYTES - 1));
    let start_idx = usize::try_from(pos).ok()?;
    let end_idx = usize::try_from(take_end).ok()?;
    let bytes = Bytes::copy_from_slice(&cache.bytes[start_idx..=end_idx]);
    Some((bytes, take_end + 1))
}

async fn next_audio_chunk(
    track: &Arc<ProxyTrack>,
    state: &Arc<AppState>,
    pos: u64,
    end: u64,
) -> Result<Option<(Bytes, u64)>, ApiError> {
    loop {
        if let Some(hit) = cached_audio_chunk(track, pos, end).await {
            return Ok(Some(hit));
        }
        let cached_len = track.cache.lock().await.bytes.len() as u64;
        if pos == cached_len && cached_len < AUDIO_PREFIX_CACHE_BYTES as u64 {
            let _fill = track.prefix_fill.lock().await;
            if let Some(hit) = cached_audio_chunk(track, pos, end).await {
                return Ok(Some(hit));
            }
            let cached_len = track.cache.lock().await.bytes.len() as u64;
            if pos == cached_len && cached_len < AUDIO_PREFIX_CACHE_BYTES as u64 {
                let data = fetch_audio_chunk(track, state, pos, end).await?;
                if data.is_empty() {
                    return Err(ApiError::upstream_unavailable());
                }
                let next_pos = pos.saturating_add(data.len() as u64);
                if cached_len.saturating_add(data.len() as u64) <= AUDIO_PREFIX_CACHE_BYTES as u64 {
                    track.cache.lock().await.bytes.extend_from_slice(&data);
                }
                return Ok(Some((Bytes::from(data), next_pos)));
            }
            continue;
        }
        let data = fetch_audio_chunk(track, state, pos, end).await?;
        if data.is_empty() {
            return Err(ApiError::upstream_unavailable());
        }
        let next_pos = pos.saturating_add(data.len() as u64);
        return Ok(Some((Bytes::from(data), next_pos)));
    }
}

async fn resolve_track_meta(
    track: &Arc<ProxyTrack>,
    state: &Arc<AppState>,
    force_refresh: bool,
) -> Result<AudioMeta, ApiError> {
    // Snapshot the old URL without retaining the RwLock across resolution.
    // A concurrent successful refresh is reused by the per-source resolve lock.
    let prefer_secondary = track.prefer_secondary.load(Ordering::Acquire);
    let primary = async {
        if force_refresh {
            let stale = track
                .primary
                .read()
                .await
                .as_ref()
                .map(|source| source.url.clone());
            if let Some(stale) = stale {
                track.refresh_primary(state, &stale).await?;
                return Ok(());
            }
        }
        track.ensure_primary(state).await.map(|_| ())
    };
    let secondary = async {
        if force_refresh {
            let stale = track
                .secondary
                .read()
                .await
                .as_ref()
                .map(|source| source.url.clone());
            if let Some(stale) = stale {
                return track.refresh_secondary(state, &stale).await.map(|_| ());
            }
        }
        track.ensure_secondary(state).await.map(|_| ())
    };
    if prefer_secondary {
        secondary.await?;
    } else if let Err(primary_err) = primary.await {
        if state.yt_dlp_bin.is_none() || primary_err.status == StatusCode::TOO_MANY_REQUESTS {
            return Err(primary_err);
        }
        secondary
            .await
            .map_err(|secondary_err| primary_err.prefer_specific(secondary_err))?;
        track.prefer_secondary.store(true, Ordering::Release);
    }
    let meta = track.meta.read().await.clone();
    meta.ok_or_else(ApiError::upstream_unavailable)
}

async fn resolve_stream(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<ResolveRequest>,
) -> Result<Json<ResolvedStream>, ApiError> {
    let (scope, token) = resolve_caller(&state, &headers)?;
    let remote_id = sanitize_remote_id(&req.remote_id)
        .ok_or_else(|| ApiError::bad_request("Invalid remoteId"))?;
    let prefer_low = req
        .quality
        .as_deref()
        .is_some_and(|q| q.eq_ignore_ascii_case("low"));

    let filename = media_filename(remote_id, prefer_low);
    let cached_path = state.cache_dir.join("media").join(&filename);
    if scope == caller_auth::AccessScope::Manage
        && tokio::fs::metadata(&cached_path)
            .await
            .is_ok_and(|m| m.is_file() && m.len() > 0)
    {
        return Ok(Json(local_media_stream(
            &state, &filename, prefer_low, &token,
        )));
    }

    let track = audio_track_for(&state, remote_id)?;
    let resolved_at = Instant::now();
    let meta = resolve_track_meta(&track, &state, req.force_refresh).await?;
    eprintln!(
        "resolve[{remote_id}]: local proxy ready in {} ms (total={} bytes, mime={}, bitrate={:?})",
        resolved_at.elapsed().as_millis(),
        meta.total_len,
        meta.mime,
        meta.bitrate
    );
    Ok(Json(local_audio_stream(&state, remote_id, &meta, &token)))
}

async fn warmup_stream(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<WarmupRequest>,
) -> Result<Json<WarmupResponse>, ApiError> {
    let (scope, _) = resolve_caller(&state, &headers)?;
    if scope != caller_auth::AccessScope::Manage {
        return Err(ApiError::forbidden(
            "Only the management credential permits stream warmup",
        ));
    }
    let remote_id = sanitize_remote_id(&req.remote_id)
        .ok_or_else(|| ApiError::bad_request("Invalid remoteId"))?;
    let prefer_low = req
        .quality
        .as_deref()
        .is_some_and(|q| q.eq_ignore_ascii_case("low"));
    let filename = media_filename(remote_id, prefer_low);
    let cached_path = state.cache_dir.join("media").join(filename);
    if tokio::fs::metadata(&cached_path)
        .await
        .is_ok_and(|m| m.is_file() && m.len() > 0)
    {
        return Ok(Json(WarmupResponse {
            ok: true,
            warmed_bytes: 0,
        }));
    }
    // No queue, no detached task: cancellation of the HTTP request drops the
    // whole operation, including the warmup, resolve and per-range permits.
    let _slot = state
        .audio_warmup_slot
        .try_acquire()
        .map_err(|_| audio_proxy_busy())?;
    let track = admitted_audio_track(&state, remote_id, true)?;
    let warmed_bytes = tokio::time::timeout(AUDIO_WARMUP_TIMEOUT, async {
        let meta = resolve_track_meta(&track, &state, false).await?;
        let target = meta.total_len.min(AUDIO_CHUNK_BYTES);
        if target == 0 {
            return Err(ApiError::upstream_unavailable());
        }
        loop {
            let cached = track.cache.lock().await.bytes.len() as u64;
            if cached >= target {
                return Ok(target);
            }
            // Same validated range and prefix fill path as playback. Only a
            // complete bounded range may enter the shared RAM prefix.
            next_audio_chunk(&track, &state, cached, target - 1)
                .await?
                .ok_or_else(ApiError::upstream_unavailable)?;
        }
    })
    .await
    .map_err(|_| ApiError::upstream_unavailable())??;
    Ok(Json(WarmupResponse {
        ok: true,
        warmed_bytes,
    }))
}

fn parse_byte_range(raw: &str, total: u64) -> Result<(u64, u64), ()> {
    if total == 0 {
        return Err(());
    }
    let spec = raw
        .trim()
        .strip_prefix("bytes=")
        .ok_or(())?
        .split(',')
        .next()
        .unwrap_or("")
        .trim();
    let (start_str, end_str) = spec.split_once('-').ok_or(())?;
    if start_str.is_empty() {
        let suffix: u64 = end_str.trim().parse().map_err(|_| ())?;
        if suffix == 0 {
            return Err(());
        }
        let start = total.saturating_sub(suffix);
        return Ok((start, total - 1));
    }

    let start: u64 = start_str.trim().parse().map_err(|_| ())?;
    if start >= total {
        return Err(());
    }
    let end = if end_str.trim().is_empty() {
        total - 1
    } else {
        let parsed: u64 = end_str.trim().parse().map_err(|_| ())?;
        if parsed < start {
            return Err(());
        }
        parsed.min(total - 1)
    };
    Ok((start, end))
}

async fn serve_media(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath(filename): AxumPath<String>,
) -> Result<Response, ApiError> {
    check_auth(&state, &headers)?;
    if !is_valid_media_filename(&filename) {
        return Err(ApiError::bad_request("Invalid media filename"));
    }

    let path = state.cache_dir.join("media").join(&filename);
    let mut file = tokio::fs::File::open(&path)
        .await
        .map_err(|_| ApiError::not_found("Cached media file not found"))?;
    let total = file.metadata().await.map_err(ApiError::bad_gateway)?.len();

    let range_header = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
    let (status, start, end) = match range_header {
        Some(raw) => match parse_byte_range(raw, total) {
            Ok((start, end)) => (StatusCode::PARTIAL_CONTENT, start, end),
            Err(()) => {
                return Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header(header::ACCEPT_RANGES, "bytes")
                    .header(header::CONTENT_RANGE, format!("bytes */{total}"))
                    .body(Body::empty())
                    .map_err(ApiError::bad_gateway);
            }
        },
        None => (StatusCode::OK, 0, total.saturating_sub(1)),
    };

    let len = if total == 0 { 0 } else { end - start + 1 };
    if len > 0 {
        file.seek(SeekFrom::Start(start))
            .await
            .map_err(ApiError::bad_gateway)?;
    }

    let mut builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "audio/mp4")
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_LENGTH, len.to_string());
    if status == StatusCode::PARTIAL_CONTENT {
        builder = builder.header(
            header::CONTENT_RANGE,
            format!("bytes {start}-{end}/{total}"),
        );
    }
    builder
        .body(Body::from_stream(ReaderStream::new(file.take(len))))
        .map_err(ApiError::bad_gateway)
}

fn safe_image_mime(raw: &str) -> Option<String> {
    let base = raw.split(';').next()?.trim().to_ascii_lowercase();
    let normalized = match base.as_str() {
        "image/jpeg" | "image/jpg" => "image/jpeg",
        "image/png" => "image/png",
        "image/webp" => "image/webp",
        "image/gif" => "image/gif",
        "image/avif" => "image/avif",
        _ => return None,
    };
    Some(normalized.to_string())
}

fn artwork_paths(state: &AppState, id: &str) -> (PathBuf, PathBuf) {
    let dir = state
        .cache_dir
        .join(format!("artwork-v{ARTWORK_CACHE_VERSION}"));
    (
        dir.join(format!("{id}.bin")),
        dir.join(format!("{id}.type")),
    )
}

fn artwork_memory_get(state: &AppState, id: &str) -> Option<CachedArtwork> {
    let mut cache = state.artwork_memory.lock().unwrap();
    if cache
        .get(id)
        .is_some_and(|entry| entry.at.elapsed() > ARTWORK_CACHE_TTL)
    {
        cache.remove(id);
        return None;
    }
    cache.get_mut(id).map(|entry| {
        entry.last_used = Instant::now();
        entry.clone()
    })
}

fn artwork_memory_put(state: &AppState, id: &str, entry: CachedArtwork) {
    let mut cache = state.artwork_memory.lock().unwrap();
    let now = Instant::now();
    cache.retain(|_, cached| now.duration_since(cached.at) <= ARTWORK_CACHE_TTL);
    cache.remove(id);
    if entry.bytes.len() > ARTWORK_MEMORY_BYTES {
        return;
    }
    let mut retained_bytes: usize = cache.values().map(|cached| cached.bytes.len()).sum();
    while cache.len() >= ARTWORK_MEMORY_CAP
        || retained_bytes + entry.bytes.len() > ARTWORK_MEMORY_BYTES
    {
        let Some(victim) = cache
            .iter()
            .min_by_key(|(_, cached)| cached.last_used)
            .map(|(key, _)| key.clone())
        else {
            break;
        };
        retained_bytes -= cache.remove(&victim).unwrap().bytes.len();
    }
    cache.insert(id.to_string(), entry);
}

async fn artwork_disk_get(state: &AppState, id: &str) -> Option<CachedArtwork> {
    let (bytes_path, mime_path) = artwork_paths(state, id);
    let metadata = tokio::fs::metadata(&bytes_path).await.ok()?;
    if !metadata.is_file() || metadata.len() == 0 || metadata.len() > ARTWORK_MAX_BYTES as u64 {
        return None;
    }
    if metadata
        .modified()
        .ok()
        .and_then(|modified| SystemTime::now().duration_since(modified).ok())
        .is_some_and(|age| age > ARTWORK_CACHE_TTL)
    {
        return None;
    }
    let bytes = tokio::fs::read(&bytes_path).await.ok()?;
    if bytes.is_empty() || bytes.len() > ARTWORK_MAX_BYTES {
        return None;
    }
    let mime = safe_image_mime(&tokio::fs::read_to_string(&mime_path).await.ok()?)?;
    Some(CachedArtwork {
        bytes: Bytes::from(bytes),
        mime,
        at: Instant::now(),
        last_used: Instant::now(),
    })
}

async fn artwork_disk_put(state: &AppState, id: &str, entry: &CachedArtwork) {
    let (bytes_path, mime_path) = artwork_paths(state, id);
    let Some(dir) = bytes_path.parent() else {
        return;
    };
    if tokio::fs::create_dir_all(dir).await.is_err() {
        return;
    }
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let tmp_mime = dir.join(format!(".{id}.{}.{nonce}.type.tmp", std::process::id()));
    let tmp_bytes = dir.join(format!(".{id}.{}.{nonce}.bin.tmp", std::process::id()));
    let mime_ok = tokio::fs::write(&tmp_mime, &entry.mime).await.is_ok()
        && tokio::fs::rename(&tmp_mime, &mime_path).await.is_ok();
    if !mime_ok {
        let _ = tokio::fs::remove_file(&tmp_mime).await;
        return;
    }
    let bytes_ok = tokio::fs::write(&tmp_bytes, entry.bytes.as_ref())
        .await
        .is_ok()
        && tokio::fs::rename(&tmp_bytes, &bytes_path).await.is_ok();
    if !bytes_ok {
        let _ = tokio::fs::remove_file(&tmp_bytes).await;
    }
}

async fn fetch_artwork_upstream(
    state: &AppState,
    id: &str,
    upstream: &str,
) -> Result<CachedArtwork, ApiError> {
    let url = valid_artwork_upstream(upstream)
        .ok_or_else(|| ApiError::bad_gateway("Upstream artwork URL is not allowed"))?;
    let request = state.http.get(url).header(
        header::ACCEPT,
        "image/avif,image/webp,image/png,image/jpeg,image/*;q=0.8",
    );
    let mut response = tokio::time::timeout(ARTWORK_FETCH_TIMEOUT, request.send())
        .await
        .map_err(|_| ApiError::bad_gateway(format!("Artwork fetch timed out for {id}")))?
        .map_err(|_| ApiError::bad_gateway(format!("Artwork fetch failed for {id}")))?;
    if !response.status().is_success() {
        return Err(ApiError::from_upstream_status(
            response.status(),
            response.headers(),
            upstream_context(false),
        ));
    }
    if response
        .content_length()
        .is_some_and(|len| len > ARTWORK_MAX_BYTES as u64)
    {
        return Err(ApiError::bad_gateway("Artwork exceeds the size limit"));
    }
    let mime = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(safe_image_mime)
        .ok_or_else(|| ApiError::bad_gateway("Artwork upstream returned a non-image type"))?;
    let mut bytes = Vec::new();
    loop {
        let next = tokio::time::timeout(ARTWORK_FETCH_TIMEOUT, response.chunk())
            .await
            .map_err(|_| ApiError::bad_gateway(format!("Artwork read timed out for {id}")))?
            .map_err(|_| ApiError::bad_gateway(format!("Artwork read failed for {id}")))?;
        let Some(chunk) = next else {
            break;
        };
        if bytes.len().saturating_add(chunk.len()) > ARTWORK_MAX_BYTES {
            return Err(ApiError::bad_gateway("Artwork exceeds the size limit"));
        }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.is_empty() {
        return Err(ApiError::bad_gateway(
            "Artwork upstream returned an empty body",
        ));
    }
    Ok(CachedArtwork {
        bytes: Bytes::from(bytes),
        mime,
        at: Instant::now(),
        last_used: Instant::now(),
    })
}

fn artwork_http_response(entry: CachedArtwork) -> Result<Response, ApiError> {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, entry.mime)
        .header(header::CONTENT_LENGTH, entry.bytes.len().to_string())
        .header(header::CACHE_CONTROL, "public, max-age=604800, immutable")
        .body(Body::from(entry.bytes))
        .map_err(ApiError::bad_gateway)
}

async fn serve_artwork(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Response, ApiError> {
    if !state.bind_addr.ip().is_loopback() {
        check_auth(&state, &headers)?;
    }
    if !valid_artwork_id(&id) {
        return Err(ApiError::bad_request("Invalid artwork id"));
    }
    if let Some(entry) = artwork_memory_get(&state, &id) {
        return artwork_http_response(entry);
    }
    let _guard = state.artwork_locks.lock(&id).await;
    if let Some(entry) = artwork_memory_get(&state, &id) {
        return artwork_http_response(entry);
    }
    if let Some(entry) = artwork_disk_get(&state, &id).await {
        artwork_memory_put(&state, &id, entry.clone());
        return artwork_http_response(entry);
    }
    let upstream = artwork_upstream_for(&state, &id)
        .ok_or_else(|| ApiError::not_found("Artwork not found"))?;
    let mut last_error = None;
    let mut entry = None;
    for candidate in artwork_upstream_candidates(&upstream) {
        match fetch_artwork_upstream(&state, &id, &candidate).await {
            Ok(fetched) => {
                entry = Some(fetched);
                break;
            }
            Err(error) if error.code == api_error::ApiErrorCode::RateLimited => return Err(error),
            Err(error) => last_error = Some(error),
        }
    }
    let entry = entry.ok_or_else(|| {
        last_error
            .unwrap_or_else(|| ApiError::bad_gateway(format!("Artwork fetch failed for {id}")))
    })?;
    artwork_memory_put(&state, &id, entry.clone());
    artwork_disk_put(&state, &id, &entry).await;
    artwork_http_response(entry)
}

async fn serve_audio(
    State(state): State<Arc<AppState>>,
    method: axum::http::Method,
    headers: HeaderMap,
    AxumPath(remote_id): AxumPath<String>,
) -> Result<Response, ApiError> {
    check_auth(&state, &headers)?;
    let remote_id =
        sanitize_remote_id(&remote_id).ok_or_else(|| ApiError::bad_request("Invalid remoteId"))?;
    let track = audio_track_for(&state, remote_id)?;
    let meta = resolve_track_meta(&track, &state, false).await?;
    let total = meta.total_len;
    if total == 0 {
        return Err(ApiError::bad_gateway("El audio remoto no tiene tamaño"));
    }

    let range_header = headers.get(header::RANGE).map(|v| v.to_str().unwrap_or(""));
    let (status, start, end) = match range_header {
        Some(raw) => match parse_byte_range(raw, total) {
            Ok((start, end)) => (StatusCode::PARTIAL_CONTENT, start, end),
            Err(()) => {
                return Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header(header::ACCEPT_RANGES, "bytes")
                    .header(header::CONTENT_RANGE, format!("bytes */{total}"))
                    .body(Body::empty())
                    .map_err(ApiError::bad_gateway);
            }
        },
        None => (StatusCode::OK, 0, total.saturating_sub(1)),
    };
    let len = if total == 0 { 0 } else { end - start + 1 };

    let mut builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, meta.mime)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_LENGTH, len.to_string());
    if status == StatusCode::PARTIAL_CONTENT {
        builder = builder.header(
            header::CONTENT_RANGE,
            format!("bytes {start}-{end}/{total}"),
        );
    }
    if method == axum::http::Method::HEAD {
        return builder.body(Body::empty()).map_err(ApiError::bad_gateway);
    }
    let request_started = Instant::now();
    // Obtain exactly one bounded chunk before committing headers: a signed URL
    // failure or 429 can still be returned as a typed HTTP error. Subsequent
    // errors necessarily terminate the response body rather than fabricate bytes.
    let (first_bytes, next_pos) = timed_result("first_chunk", async {
        next_audio_chunk(&track, &state, start, end)
            .await?
            .ok_or_else(ApiError::upstream_unavailable)
    })
    .await?;
    eprintln!(
        "audio[{}]: first audio chunk in {} ms (serving {}-{})",
        track.remote_id,
        request_started.elapsed().as_millis(),
        start,
        end
    );
    let cursor = RangeStreamCursor {
        state: Arc::clone(&state),
        track: Arc::clone(&track),
        pos: next_pos,
        end,
        done: false,
    };
    let body_stream = stream::unfold(cursor, |mut cursor| async move {
        if cursor.done || cursor.pos > cursor.end {
            return None;
        }
        let chunk_start = cursor.pos;
        match next_audio_chunk(&cursor.track, &cursor.state, cursor.pos, cursor.end).await {
            Ok(Some((bytes, next_pos))) => {
                cursor.pos = next_pos;
                Some((Ok::<Bytes, std::io::Error>(bytes), cursor))
            }
            Ok(None) => None,
            Err(err) => {
                eprintln!(
                    "audio[{}]: streaming range {chunk_start}-{} failed: {err}",
                    cursor.track.remote_id, cursor.end
                );
                cursor.done = true;
                Some((Err(std::io::Error::other(err)), cursor))
            }
        }
    });

    builder
        .body(Body::from_stream(
            stream::iter([Ok(first_bytes)]).chain(body_stream),
        ))
        .map_err(ApiError::bad_gateway)
}

fn exe_dir() -> Option<PathBuf> {
    std::env::current_exe()
        .ok()
        .and_then(|p| p.parent().map(Path::to_path_buf))
}

fn nonempty_path(value: Option<std::ffi::OsString>) -> Option<PathBuf> {
    value.filter(|v| !v.is_empty()).map(PathBuf::from)
}

fn path_env(key: &str) -> Option<PathBuf> {
    nonempty_path(std::env::var_os(key))
}

fn absolute_path(value: Option<std::ffi::OsString>) -> Option<PathBuf> {
    nonempty_path(value).filter(|path| path.is_absolute())
}

fn resolve_cache_dir() -> Result<PathBuf, String> {
    if let Some(dir) = path_env("YTM_BRIDGE_CACHE_DIR") {
        return Ok(dir);
    }
    if let Some(dir) = path_env("CIACCO_PLUGIN_DATA_DIR") {
        return Ok(dir.join("cache"));
    }
    if cfg!(target_os = "android") {
        return Err("Android requires YTM_BRIDGE_CACHE_DIR or CIACCO_PLUGIN_DATA_DIR in app-private storage".into());
    }
    let legacy = exe_dir().map(|dir| dir.join(".rustypipe-cache"));
    if let Some(existing) = legacy.as_ref().filter(|path| path.exists()) {
        // Do not relocate existing standalone sessions.
        return Ok(existing.clone());
    }
    if let Some(root) = default_plugins_root() {
        return Ok(root.join(PLUGIN_ID).join("cache"));
    }
    legacy.ok_or_else(|| {
        "Set YTM_BRIDGE_CACHE_DIR: no user data or executable directory found".into()
    })
}

fn default_plugins_root() -> Option<PathBuf> {
    #[cfg(windows)]
    if let Some(local) = absolute_path(std::env::var_os("LOCALAPPDATA")) {
        return Some(local.join("ciacco").join("plugins"));
    }
    let base = absolute_path(std::env::var_os("XDG_DATA_HOME")).or_else(|| {
        absolute_path(std::env::var_os("HOME")).map(|home| home.join(".local").join("share"))
    })?;
    Some(base.join("ciacco").join("plugins"))
}

/// Plugin-owned directory shared with Ciacco's HTTP plugin host. The host
/// discovers `<plugins-root>/<plugin-id>/sidecar.json`; `CIACCO_PLUGIN_TOKEN_DIR`
/// overrides the root, while `YTM_BRIDGE_TOKEN_DIR` overrides this plugin's dir.
fn resolve_plugin_data_dir() -> Result<PathBuf, String> {
    if let Some(dir) = path_env("YTM_BRIDGE_TOKEN_DIR") {
        return Ok(dir);
    }
    if let Some(root) = path_env("CIACCO_PLUGIN_TOKEN_DIR") {
        return Ok(root.join(PLUGIN_ID));
    }
    if !cfg!(target_os = "android") {
        if let Some(root) = default_plugins_root() {
            return Ok(root.join(PLUGIN_ID));
        }
    }
    Ok(resolve_cache_dir()?.join("credentials").join(PLUGIN_ID))
}

fn sidecar_file(plugin_dir: &Path) -> PathBuf {
    plugin_dir.join("sidecar.json")
}

fn origin_for_addr(bind_addr: SocketAddr) -> String {
    format!("http://{}", public_host_port(bind_addr))
}

fn generate_token() -> Result<String, String> {
    let mut bytes = [0u8; 32];
    getrandom::getrandom(&mut bytes).map_err(|e| format!("No se pudo generar el token: {e}"))?;
    let mut token = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut token, "{byte:02x}");
    }
    Ok(token)
}

fn generate_compatibility_token() -> Result<String, String> {
    generate_token().map(|hex| format!("ytm_{hex}"))
}

fn read_sidecar_credential(path: &Path) -> Result<Option<SidecarCredential>, String> {
    let Some(bytes) = credential::read_bounded_credential_file(path)? else {
        return Ok(None);
    };
    let record: SidecarCredential = serde_json::from_slice(&bytes)
        .map_err(|_| format!("Invalid management sidecar {}", path.display()))?;
    let token = record.token.trim();
    if record.plugin_id != PLUGIN_ID
        || token.len() < 16
        || token.chars().any(char::is_control)
        || credential::validate_origin(&record.origin).is_err()
    {
        return Err(format!("Invalid management sidecar {}", path.display()));
    }
    Ok(Some(SidecarCredential {
        plugin_id: record.plugin_id,
        origin: record.origin,
        token: token.to_string(),
    }))
}

fn write_private_file(path: &Path, payload: &[u8], replace: bool) -> std::io::Result<()> {
    let guard =
        credential::PublicationGuard::acquire(path, credential::PublicationPolicy::for_target())?;
    write_private_file_locked(path, payload, replace, &guard)
}

fn write_private_file_locked(
    path: &Path,
    payload: &[u8],
    replace: bool,
    guard: &credential::PublicationGuard,
) -> std::io::Result<()> {
    use std::io::{Error, ErrorKind, Write};
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        credential::create_private_dir(parent).map_err(Error::other)?;
    }
    // Never follow an existing symlink or replace a directory.
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if !metadata.file_type().is_file() => {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "Not a regular secret file",
            ));
        }
        Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let tmp = path.with_extension(format!(
        "tmp.{}.{}",
        std::process::id(),
        generate_token().map_err(Error::other)?
    ));
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&tmp)?;
    let result = (|| {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        }
        file.write_all(payload)?;
        file.sync_all()
    })();
    drop(file);
    let result = result.and_then(|_| {
        if replace {
            std::fs::rename(&tmp, path)
        } else {
            guard.publish_new(&tmp, path)
        }
    });
    let _ = std::fs::remove_file(&tmp);
    result
}

fn remove_cookie_copy(cache_dir: &Path) -> std::io::Result<bool> {
    let path = cache_dir.join("cookies.txt");
    let _guard =
        credential::PublicationGuard::acquire(&path, credential::PublicationPolicy::for_target())?;
    match std::fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err),
    }
}

// The optional Netscape mirror must never outlive a successful account
// replacement. Withdraw it before changing RustyPipe's canonical cookie,
// and allow restoration only if the setter rejected the new account.
struct CookieCopyWithdrawal {
    original: PathBuf,
    inactive: Option<PathBuf>,
    publication: credential::PublicationGuard,
}

impl CookieCopyWithdrawal {
    fn restore(mut self) -> std::io::Result<()> {
        if let Some(inactive) = self.inactive.take() {
            // Called only when the setter explicitly rejects the new cookie.
            // Never clobber a newly published copy; retain the inactive file
            // for recovery if the filesystem prevents restoration.
            self.publication.restore_new(&inactive, &self.original)?;
        }
        Ok(())
    }

    fn discard(mut self) -> std::io::Result<()> {
        // On successful account replacement, even a failed unlink must not
        // restore the inactive old account on Drop.
        if let Some(inactive) = self.inactive.take() {
            std::fs::remove_file(inactive)?;
        }
        Ok(())
    }
}

impl Drop for CookieCopyWithdrawal {
    fn drop(&mut self) {
        // Cancellation may arrive after the canonical cookie changed but
        // before its setter returned. Never republish an ambiguous old copy.
        if let Some(inactive) = self.inactive.take() {
            let _ = std::fs::remove_file(inactive);
        }
    }
}

fn withdraw_cookie_copy(cache_dir: &Path) -> std::io::Result<CookieCopyWithdrawal> {
    withdraw_cookie_copy_with_policy(cache_dir, credential::PublicationPolicy::for_target())
}

fn withdraw_cookie_copy_with_policy(
    cache_dir: &Path,
    policy: credential::PublicationPolicy,
) -> std::io::Result<CookieCopyWithdrawal> {
    use std::io::{Error, ErrorKind};
    let original = cache_dir.join("cookies.txt");
    let publication = credential::PublicationGuard::acquire(&original, policy)?;
    match std::fs::symlink_metadata(&original) {
        Err(err) if err.kind() == ErrorKind::NotFound => {
            return Ok(CookieCopyWithdrawal {
                original,
                inactive: None,
                publication,
            })
        }
        Err(err) => return Err(err),
        Ok(meta) if !meta.file_type().is_file() => {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "Optional cookie copy is not a regular file",
            ));
        }
        Ok(_) => {}
    }
    let inactive = original.with_extension(format!(
        "inactive.{}",
        generate_token().map_err(Error::other)?
    ));
    // Same-volume no-clobber move. The Android guard stays held through the
    // setter and its explicit rollback/discard; never link app_data_file.
    publication.move_new(&original, &inactive)?;
    Ok(CookieCopyWithdrawal {
        original,
        inactive: Some(inactive),
        publication,
    })
}

fn load_or_create_credential(
    plugin_dir: &Path,
    env_token: Option<&str>,
    origin: &str,
) -> Result<String, String> {
    load_or_create_credential_with_policy(
        plugin_dir,
        env_token,
        origin,
        credential::PublicationPolicy::for_target(),
    )
}

fn load_or_create_credential_with_policy(
    plugin_dir: &Path,
    env_token: Option<&str>,
    origin: &str,
    policy: credential::PublicationPolicy,
) -> Result<String, String> {
    if let Some(token) = env_token.map(str::trim).filter(|s| !s.is_empty()) {
        if token.chars().any(char::is_control) {
            return Err("YTM_BRIDGE_TOKEN contiene caracteres de control".into());
        }
        // An explicit environment secret never gets copied to disk.
        return Ok(token.to_string());
    }
    credential::validate_origin(origin)?;
    let path = sidecar_file(plugin_dir);
    let guard = credential::PublicationGuard::acquire(&path, policy)
        .map_err(|err| format!("Cannot lock management credential: {err}"))?;
    for _ in 0..4 {
        let previous = read_sidecar_credential(&path)?;
        let token = match &previous {
            Some(record) => record.token.clone(),
            None => generate_token()?,
        };
        let record = SidecarCredential {
            plugin_id: PLUGIN_ID.to_string(),
            origin: origin.to_string(),
            token: token.clone(),
        };
        let payload = serde_json::to_vec(&record)
            .map_err(|_| "Cannot serialize management credential".to_string())?;
        match write_private_file_locked(&path, &payload, previous.is_some(), &guard) {
            Ok(()) => return Ok(token),
            Err(err) if previous.is_none() && err.kind() == std::io::ErrorKind::AlreadyExists => {
                continue
            }
            Err(err) => {
                return Err(format!(
                    "Cannot publish management credential {}: {err}",
                    path.display()
                ))
            }
        }
    }
    Err("Management credential changed repeatedly".into())
}

fn bin_works(bin: impl AsRef<std::ffi::OsStr>) -> bool {
    let mut cmd = Command::new(bin);
    cmd.arg("--version")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    hide_console_std(&mut cmd);
    let Ok(mut child) = cmd.spawn() else {
        return false;
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return status.success(),
            Ok(None) if std::time::Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(10));
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return false;
            }
        }
    }
}

fn sibling_binary(name: &str) -> Option<PathBuf> {
    Some(exe_dir()?.join(format!("{name}{}", std::env::consts::EXE_SUFFIX)))
}

fn path_binary(name: &str) -> Option<PathBuf> {
    let path = std::env::var_os("PATH")?;
    let file = format!("{name}{}", std::env::consts::EXE_SUFFIX);
    std::env::split_paths(&path)
        .filter(|dir| dir.is_absolute())
        .map(|dir| dir.join(&file))
        .find(|candidate| candidate.is_file())
        .filter(|candidate| bin_works(candidate))
}

fn detect_botguard() -> Option<PathBuf> {
    sibling_binary("rustypipe-botguard")
        .filter(|path| path.is_file() && bin_works(path))
        .or_else(|| path_binary("rustypipe-botguard"))
}

fn detect_yt_dlp() -> Option<PathBuf> {
    if std::env::var_os("YTM_BRIDGE_DISABLE_YT_DLP").is_some_and(|v| v == "1") {
        return None;
    }
    if let Some(sibling) = sibling_binary("yt-dlp").filter(|path| path.is_file() && bin_works(path))
    {
        return Some(sibling);
    }
    if std::env::var_os("YTM_BRIDGE_ALLOW_YT_DLP_PATH").is_some_and(|v| v == "1") {
        return path_binary("yt-dlp");
    }
    None
}

fn build_with_optional_botguard<T, E>(
    botguard_bin: Option<&Path>,
    mut build: impl FnMut(Option<&Path>) -> Result<T, E>,
) -> Result<(T, bool), E> {
    if let Some(bin) = botguard_bin {
        // RustyPipe verifies the API version during construction, not just
        // the helper's exit status. A mismatched optional helper must not
        // prevent the whole bridge from starting.
        if let Ok(client) = build(Some(bin)) {
            return Ok((client, true));
        }
    }
    build(None).map(|client| (client, false))
}

fn build_rustypipe() -> Result<(RustyPipe, bool, PathBuf), String> {
    let cache_dir = resolve_cache_dir()?;
    credential::create_private_dir(&cache_dir)?;

    let botguard_bin = detect_botguard();
    let (rp, botguard_available) = build_with_optional_botguard(botguard_bin.as_deref(), |bin| {
        let builder = RustyPipe::builder()
            .storage_dir(&cache_dir)
            .po_token_cache()
            .no_reporter();
        let builder = match bin {
            Some(bin) => builder.botguard_bin(bin.as_os_str()),
            None => builder.no_botguard(),
        };
        builder.build_with_client(reqwest::Client::builder().pool_max_idle_per_host(8))
    })
    .map_err(|e| format!("Failed initializing RustyPipe: {e}"))?;
    Ok((rp, botguard_available, cache_dir))
}

fn text_env(key: &str) -> Result<Option<String>, String> {
    match std::env::var(key) {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => Err(format!("{key} must be valid UTF-8")),
    }
}

fn requested_bind_address() -> Result<SocketAddr, String> {
    parse_bind_address(
        &text_env("YTM_BRIDGE_BIND")?
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| MANIFEST_ORIGIN.trim_start_matches("http://").to_string()),
    )
}

fn management_token_for_cli(
    plugin_dir: &Path,
    env_token: Option<&str>,
    requested_bind: SocketAddr,
) -> Result<String, String> {
    if env_token.is_some_and(|value| !value.trim().is_empty()) {
        // An explicit secret is returned but never persisted.
        return load_or_create_credential(plugin_dir, env_token, &origin_for_addr(requested_bind));
    }
    if let Some(record) = read_sidecar_credential(&sidecar_file(plugin_dir))? {
        // Reading the token must not change a live bridge's published origin.
        return Ok(record.token);
    }
    if requested_bind.port() == 0 {
        return Err(
            "Start the bridge before requesting its token when YTM_BRIDGE_BIND uses port 0".into(),
        );
    }
    load_or_create_credential(plugin_dir, None, &origin_for_addr(requested_bind))
}

fn print_help() {
    println!(
        "\
ciacco-ytm-bridge {VERSION} — Sidecar HTTP externo (GPL-3.0-or-later) para Ciacco v5

USO:
  ciacco-ytm-bridge [serve]        Arranca el servidor HTTP
  ciacco-ytm-bridge token          Muestra el token Bearer (lo crea si no existe)
  ciacco-ytm-bridge login-oauth    Inicia sesion YouTube via OAuth device flow
  ciacco-ytm-bridge set-cookies <archivo>
                                       Importa cookies Netscape cookies.txt o header Cookie
  ciacco-ytm-bridge auth-status    Muestra el estado de cookies, OAuth y dependencias
  ciacco-ytm-bridge logout         Cierra la sesion almacenada (cookies y OAuth)
  ciacco-ytm-bridge --version      Muestra la version
  ciacco-ytm-bridge --help         Muestra esta ayuda

VARIABLES DE ENTORNO:
  YTM_BRIDGE_BIND       127.0.0.1:puerto o [::1]:puerto (predeterminado 127.0.0.1:47910; :0 libre)
  YTM_BRIDGE_DISABLE_YT_DLP  1 desactiva el respaldo opcional yt-dlp
  YTM_BRIDGE_ALLOW_YT_DLP_PATH  1 permite buscar yt-dlp en PATH si no hay un binario vecino valido
  YTM_BRIDGE_TOKEN      Token Bearer explicito; si se define no se escribe en disco
  CIACCO_PLUGIN_TOKEN_DIR  Raiz de credenciales del host (LOCALAPPDATA/ciacco/plugins o XDG/HOME)
  CIACCO_PLUGIN_DATA_DIR  Directorio de datos del servicio; la cache va en <dir>/cache
  YTM_BRIDGE_TOKEN_DIR  Directorio propio de yt-music (sobrescribe la raiz; contiene sidecar.json)
  YTM_BRIDGE_CACHE_DIR  Directorio de cache/sesion (sobrescribe CIACCO_PLUGIN_DATA_DIR)"
    );
}

async fn run_cli_subcommand(cmd: &str, args: &[std::ffi::OsString]) -> Result<i32, String> {
    if matches!(cmd, "--help" | "-h" | "help") {
        print_help();
        return Ok(0);
    }
    if matches!(cmd, "--version" | "-V") {
        println!("ciacco-ytm-bridge {VERSION}");
        return Ok(0);
    }
    if cmd == "token" {
        let env_token = text_env("YTM_BRIDGE_TOKEN")?;
        let token = management_token_for_cli(
            &resolve_plugin_data_dir()?,
            env_token.as_deref(),
            requested_bind_address()?,
        )?;
        println!("{token}");
        return Ok(0);
    }

    if !matches!(
        cmd,
        "login-oauth" | "set-cookies" | "auth-status" | "logout"
    ) {
        eprintln!("Unknown command: {cmd}");
        print_help();
        return Ok(2);
    }
    let (rp, botguard_available, cache_dir) = build_rustypipe()?;
    match cmd {
        "login-oauth" => {
            let code = rp
                .user_auth_get_code()
                .await
                .map_err(|e| format!("Error obteniendo codigo OAuth: {e}"))?;
            println!("Abre: {}", code.verification_url);
            println!("Introduce el codigo: {}", code.user_code);
            println!(
                "Esperando autorizacion (expira en {} s)...",
                code.expires_in
            );
            rp.user_auth_wait_for_login(&code)
                .await
                .map_err(|e| format!("Error completando login OAuth: {e}"))?;
            println!(
                "Sesion OAuth guardada correctamente en {}",
                cache_dir.display()
            );
            Ok(0)
        }
        "set-cookies" => {
            let Some(path) = args.get(1) else {
                eprintln!("Uso: ciacco-ytm-bridge set-cookies <archivo>");
                return Ok(2);
            };
            let path = Path::new(path);
            let raw = std::fs::read_to_string(path)
                .map_err(|e| format!("Cannot read {}: {e}", path.display()))?;
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err("El archivo de cookies esta vacio".into());
            }

            let is_netscape =
                trimmed.contains("# Netscape") || trimmed.lines().any(|l| l.contains('\t'));
            let withdrawn = withdraw_cookie_copy(&cache_dir)
                .map_err(|e| format!("Cannot withdraw previous optional cookie copy: {e}"))?;
            let imported = if is_netscape {
                rp.user_auth_set_cookie_txt(trimmed)
                    .await
                    .map_err(|e| format!("Error importando cookies Netscape: {e}"))
            } else {
                let header_val = trimmed
                    .strip_prefix("Cookie:")
                    .or_else(|| trimmed.strip_prefix("cookie:"))
                    .unwrap_or(trimmed)
                    .trim();
                rp.user_auth_set_cookie(header_val)
                    .await
                    .map_err(|e| format!("Error importando cookie header: {e}"))
            };
            if let Err(error) = imported {
                withdrawn.restore().map_err(|restore| {
                    format!("{error}; could not restore optional cookie copy: {restore}")
                })?;
                return Err(error);
            }
            withdrawn
                .discard()
                .map_err(|e| format!("Cannot discard inactive cookie copy: {e}"))?;

            rp.user_auth_check_cookie()
                .await
                .map_err(|e| format!("Cookies guardadas pero la validacion fallo: {e}"))?;
            if is_netscape {
                let cookies_copy = cache_dir.join("cookies.txt");
                write_private_file(&cookies_copy, trimmed.as_bytes(), true)
                    .map_err(|e| format!("Cannot store private cookie copy: {e}"))?;
            }
            println!("Cookies importadas y validadas en {}", cache_dir.display());
            Ok(0)
        }
        "auth-status" => {
            let cookie_res = rp.user_auth_check_cookie().await;
            let oauth_res = rp.user_auth_check_login().await;
            let yt_dlp_available = detect_yt_dlp().is_some();
            println!("Cache dir : {}", cache_dir.display());
            println!(
                "Credencial: {}",
                sidecar_file(&resolve_plugin_data_dir()?).display()
            );
            println!(
                "yt-dlp    : {}",
                if yt_dlp_available {
                    "disponible"
                } else {
                    "no encontrado"
                }
            );
            println!(
                "BotGuard  : {}",
                if botguard_available {
                    "disponible"
                } else {
                    "no encontrado"
                }
            );
            match cookie_res {
                Ok(()) => println!("Cookies   : activa (sesion valida)"),
                Err(e) => println!("Cookies   : inactiva ({e})"),
            }
            match oauth_res {
                Ok(()) => println!("OAuth     : activo (sesion valida)"),
                Err(e) => println!("OAuth     : inactivo ({e})"),
            }
            Ok(0)
        }
        "logout" => {
            let mut cleared = Vec::new();
            let removed_cookies = rp.user_auth_remove_cookie().await.is_ok();
            let copy_removal = remove_cookie_copy(&cache_dir);
            if removed_cookies || copy_removal.as_ref().is_ok_and(|removed| *removed) {
                cleared.push("cookies");
            }
            if rp.user_auth_logout().await.is_ok() {
                cleared.push("OAuth");
            }
            credential::revoke_compat_credential(&compatibility_sidecar_path()?)?;
            copy_removal.map_err(|e| format!("Failed removing optional cookie copy: {e}"))?;
            if cleared.is_empty() {
                println!("No habia sesion activa guardada.");
            } else {
                println!("Sesion cerrada ({})", cleared.join(" + "));
            }
            Ok(0)
        }
        _ => {
            eprintln!("Subcomando desconocido: {cmd}");
            print_help();
            Ok(2)
        }
    }
}

#[tokio::main]
async fn main() {
    let args: Vec<std::ffi::OsString> = std::env::args_os().skip(1).collect();
    if let Some(cmd) = args.first() {
        let Some(cmd) = cmd.to_str() else {
            eprintln!("Invalid CLI command");
            std::process::exit(2);
        };
        if cmd != "serve" {
            match run_cli_subcommand(cmd, &args).await {
                Ok(0) => return,
                Ok(code) => std::process::exit(code),
                Err(err) => {
                    eprintln!("{err}");
                    std::process::exit(1);
                }
            }
        }
    }

    if let Err(err) = serve_bridge().await {
        eprintln!("{err}");
        std::process::exit(1);
    }
}

// Only static stage names and elapsed milliseconds are emitted to this numeric
// channel. Android can capture these exact lines without relaying other stderr.
struct TimingSpan {
    stage: &'static str,
    started: Instant,
    reported: bool,
}

impl TimingSpan {
    fn new(stage: &'static str) -> Self {
        Self {
            stage,
            started: Instant::now(),
            reported: false,
        }
    }

    fn report(&self, ok: bool) {
        eprintln!(
            "CIACCO_TIMING stage={} ms={} outcome={}",
            self.stage,
            self.started.elapsed().as_millis(),
            if ok { "ok" } else { "error" },
        );
    }

    fn finish(mut self, ok: bool) {
        self.reported = true;
        self.report(ok);
    }
}

impl Drop for TimingSpan {
    fn drop(&mut self) {
        if !self.reported {
            self.report(false);
        }
    }
}

async fn timed_result<T, E>(
    stage: &'static str,
    future: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    let timing = TimingSpan::new(stage);
    let result = future.await;
    timing.finish(result.is_ok());
    result
}

async fn timed_value<T>(stage: &'static str, future: impl Future<Output = T>) -> T {
    let timing = TimingSpan::new(stage);
    let result = future.await;
    timing.finish(true);
    result
}

fn route_timing_stage(matched: &str) -> Option<&'static str> {
    match matched {
        "/v1/search" => Some("search"),
        "/v1/artists/{id}" => Some("artist"),
        "/v1/artists/{id}/tracks" => Some("artist_tracks"),
        "/v1/albums/{id}" => Some("album"),
        "/v1/playlists/{id}" => Some("playlist"),
        "/v1/streams/resolve" => Some("resolve"),
        "/v1/streams/warmup" => Some("warmup"),
        "/v1/related/{id}" => Some("related"),
        "/v1/radio/{kind}/{id}" => Some("radio"),
        _ => None,
    }
}

async fn time_routes(request: axum::extract::Request, next: axum::middleware::Next) -> Response {
    let timing = request
        .extensions()
        .get::<axum::extract::MatchedPath>()
        .and_then(|path| route_timing_stage(path.as_str()))
        .map(TimingSpan::new);
    let response = next.run(request).await;
    if let Some(timing) = timing {
        timing.finish(response.status().is_success());
    }
    response
}

async fn serve_bridge() -> Result<(), String> {
    let requested_bind = requested_bind_address()?;

    let listener = tokio::net::TcpListener::bind(requested_bind)
        .await
        .map_err(|e| format!("Failed binding HTTP bridge address: {e}"))?;
    let bind_addr = listener
        .local_addr()
        .map_err(|e| format!("Failed reading HTTP bridge address: {e}"))?;
    let plugin_dir = resolve_plugin_data_dir()?;
    let env_token = text_env("YTM_BRIDGE_TOKEN")?;
    let explicit_token = env_token
        .as_deref()
        .map(str::trim)
        .is_some_and(|token| !token.is_empty());
    let bearer_token = load_or_create_credential(
        &plugin_dir,
        env_token.as_deref(),
        &origin_for_addr(bind_addr),
    )
    .map_err(|e| format!("Failed initializing bearer credential: {e}"))?;
    let consumer = Some(
        credential::ensure_compatible(
            &compatibility_sidecar_path()?,
            &origin_for_addr(bind_addr),
            generate_compatibility_token,
        )
        .map_err(|e| format!("Failed initializing audio-matching compatibility credential: {e}"))?,
    );
    if consumer.as_deref() == Some(bearer_token.as_str()) {
        return Err("Management and compatibility credentials must be distinct".into());
    }
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .pool_max_idle_per_host(8)
        .timeout(Duration::from_secs(12))
        .build()
        .map_err(|e| format!("Failed initializing HTTP client: {e}"))?;

    let (rp, botguard_available, cache_dir) = build_rustypipe()?;
    let has_cookie = rp.user_auth_check_cookie().await.is_ok();
    let has_oauth = rp.user_auth_check_login().await.is_ok();
    let yt_dlp_bin = detect_yt_dlp();

    let state = Arc::new(AppState {
        rp,
        bearer_token,
        consumer_token: Mutex::new(consumer),
        has_cookie: AtomicBool::new(has_cookie),
        has_oauth: AtomicBool::new(has_oauth),
        auth_generation: AtomicU64::new(0),
        home_generation: home_progress::GenerationToken::default(),
        auth: Mutex::new(if has_oauth || has_cookie {
            AuthRuntime::connected()
        } else {
            AuthRuntime::idle()
        }),
        yt_dlp_bin: yt_dlp_bin.clone(),
        http,
        cache_dir: cache_dir.clone(),
        bind_addr,
        audio_tracks: Mutex::new(HashMap::new()),
        audio_warmup_slot: tokio::sync::Semaphore::new(1),
        #[cfg(test)]
        fixture_audio_resolver_attempts: None,
        page_cache: Mutex::new(HashMap::new()),
        public_artist_tracks: PublicResponses::new(
            ARTIST_TRACKS_CACHE_TTL,
            ARTIST_TRACKS_CACHE_CAP,
        ),
        public_lyrics: PublicResponses::new(LYRICS_CACHE_TTL, LYRICS_CACHE_CAP),
        public_disk: persistent_cache::PublicDisk::new(&cache_dir),
        search_cache: Mutex::new(HashMap::new()),
        home_cache: Mutex::new(None),
        home_progress_enabled: std::env::var("YTM_HOME_PROGRESS").ok().as_deref() == Some("1"),
        home_progress_cache: Mutex::new(None),
        artwork_urls: Mutex::new(HashMap::new()),
        artwork_memory: Mutex::new(HashMap::new()),
        artwork_locks: Flights::new(),
        visitor: AsyncMutex::new(None),
        track_details_cache: Mutex::new(HashMap::new()),
        track_details_flights: Flights::new(),
        track_details_slots: tokio::sync::Semaphore::new(TRACK_DETAILS_CONCURRENCY),
        search_background_slots: Arc::new(tokio::sync::Semaphore::new(SEARCH_BACKGROUND_CAP)),
    });
    spawn_runtime_warmup(Arc::clone(&state));

    let app = Router::new()
        .route("/v1/health", get(health))
        .route("/v1/auth/status", get(auth_status))
        .route("/v1/auth/device", post(auth_start_device))
        .route("/v1/auth/logout", post(auth_logout))
        .route("/v1/home", get(home))
        .route("/v1/home/progress", get(home_progress::handle))
        .route("/v1/search", get(search))
        .route("/v1/artwork/{id}", get(serve_artwork))
        .route("/v1/streams/resolve", post(resolve_stream))
        .route("/v1/streams/warmup", post(warmup_stream))
        .route("/v1/audio/{remote_id}", get(serve_audio))
        .route("/v1/media/{filename}", get(serve_media))
        .route("/v1/albums/{id}", get(get_album))
        .route("/v1/playlists/{id}", get(get_playlist))
        .route("/v1/artists/{id}", get(get_artist))
        .route("/v1/artists/{id}/tracks", get(get_artist_tracks))
        .route("/v1/radio/{kind}/{id}", get(get_radio))
        .route("/v1/related/{id}", get(get_related))
        .route("/v1/lyrics/{id}", get(get_lyrics))
        .route("/v1/user/playlists", get(user_playlists))
        .route("/v1/user/likes", get(user_likes))
        .route("/v1/user/subscriptions", get(user_subscriptions))
        .route_layer(axum::middleware::from_fn(time_routes))
        .with_state(state.clone())
        .layer(axum::middleware::from_fn_with_state(
            Arc::clone(&state),
            restrict_consumer,
        ));

    println!(
        "ciacco-ytm-bridge {VERSION} listening on http://{bind_addr} (yt_dlp={}, botguard={botguard_available}, cookieAuth={has_cookie}, oauthAuth={has_oauth})",
        yt_dlp_bin.is_some()
    );
    if explicit_token {
        println!("Bearer credential: YTM_BRIDGE_TOKEN");
    } else {
        println!("Bearer credential: {}", sidecar_file(&plugin_dir).display());
    }
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
    let server = async {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = stop_rx.await;
            })
            .await
    };
    tokio::pin!(server);
    tokio::select! {
        result = &mut server => {
            result.map_err(|e| format!("Bridge HTTP server failed: {e}"))
        }
        result = shutdown_signal() => {
            result?;
            let _ = stop_tx.send(());
            // Drain short requests, but never hang shutdown on an active stream.
            match tokio::time::timeout(Duration::from_secs(3), &mut server).await {
                Ok(result) => result.map_err(|e| format!("Bridge HTTP server failed: {e}")),
                Err(_) => Ok(()),
            }
        },
    }
}

async fn shutdown_signal() -> Result<(), String> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut terminate = signal(SignalKind::terminate())
            .map_err(|e| format!("Failed registering SIGTERM handler: {e}"))?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result.map_err(|e| format!("Failed registering Ctrl-C handler: {e}")),
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c()
            .await
            .map_err(|e| format!("Failed registering Ctrl-C handler: {e}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn detail_deadline_keeps_completed_updates_and_cancels_pending_work() {
        struct DropSignal(Arc<AtomicBool>);
        impl Drop for DropSignal {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }

        // Trigger the deadline from the next pending poll, not a wall-clock
        // sleep. Two out-of-order completions have already been delivered.
        let (deadline_tx, deadline_rx) = tokio::sync::oneshot::channel();
        let dropped = Arc::new(AtomicBool::new(false));
        let drop_signal = Arc::clone(&dropped);
        let results = stream::iter([(2usize, "rich duplicate"), (0, "rich first")]).chain(
            stream::once(async move {
                let _cancel = DropSignal(drop_signal);
                deadline_tx.send(()).unwrap();
                std::future::pending::<(usize, &str)>().await
            }),
        );
        let updates = detail_updates_before(results, async {
            deadline_rx.await.unwrap();
        })
        .await;

        let mut rows = ["first", "fallback", "duplicate"];
        for (index, value) in updates {
            rows[index] = value;
        }
        assert_eq!(rows, ["rich first", "fallback", "rich duplicate"]);
        assert!(dropped.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn detail_enrichment_preserves_repeated_occurrences_and_cached_fallback() {
        fn sparse_track(id: &str, name: &str, duration: Option<u32>) -> TrackItem {
            serde_json::from_value(json!({
                "id": id,
                "name": name,
                "duration": duration,
                "cover": [],
                "artists": [],
                "artist_id": null,
                "album": null,
                "view_count": null,
                "track_type": "track",
                "track_nr": null,
                "by_va": false
            }))
            .unwrap()
        }

        let directory = std::env::temp_dir().join(format!(
            "ytm-bridge-detail-cached-{}-{}",
            std::process::id(),
            PAGE_CHAIN_REVISION.fetch_add(1, Ordering::Relaxed),
        ));
        let state = test_app_state(reqwest::Client::new(), directory.clone());
        // Saturate optional enrichment admission. This fixture cannot issue
        // upstream requests, yet the existing cache must still be consulted.
        let _slots = state
            .search_background_slots
            .acquire_many(SEARCH_BACKGROUND_CAP as u32)
            .await
            .unwrap();
        let mut details = sparse_track("repeat", "Other title from details", Some(93));
        details.album = serde_json::from_value(json!({
            "id": "other",
            "name": "Wrong album context"
        }))
        .unwrap();
        track_details_cache_put(&state, "repeat", Some(details));
        let mapped = enrich_detail_items_budgeted(
            &state,
            vec![
                sparse_track("repeat", "Occurrence 1", None),
                sparse_track("unmatched", "Fallback", Some(12)),
                sparse_track("repeat", "Occurrence 2", Some(77)),
            ],
            "Album page",
        )
        .await;
        assert!(
            !mapped.completed,
            "unresolved rows under saturation are not persistable"
        );
        let mapped = mapped.tracks;
        assert_eq!(mapped.len(), 3);
        assert_eq!(
            mapped
                .iter()
                .map(|row| row.remote_id.as_str())
                .collect::<Vec<_>>(),
            ["repeat", "unmatched", "repeat"]
        );
        assert_eq!(
            mapped
                .iter()
                .map(|row| row.title.as_str())
                .collect::<Vec<_>>(),
            ["Occurrence 1", "Fallback", "Occurrence 2"]
        );
        assert_eq!(
            mapped.iter().map(|row| row.duration_ms).collect::<Vec<_>>(),
            [93_000, 12_000, 77_000]
        );
        assert!(mapped.iter().all(|row| row.album == "Album page"));

        // Both known positive (even if the provider omitted some fields) and
        // known negative cache entries count as completed optional work. The
        // admission is still saturated so this path cannot reach the network.
        track_details_cache_put(&state, "unmatched", None);
        let cached = enrich_detail_items_budgeted(
            &state,
            vec![
                sparse_track("repeat", "Occurrence 3", None),
                sparse_track("unmatched", "Cached negative", None),
            ],
            "Album page",
        )
        .await;
        assert!(cached.completed);
        assert_eq!(cached.tracks.len(), 2);
        assert_eq!(cached.tracks[0].duration_ms, 93_000);
        assert_eq!(cached.tracks[1].duration_ms, 0);
        let _ = std::fs::remove_dir_all(directory);
    }

    #[test]
    fn timing_stages_are_static_route_templates_only() {
        assert_eq!(
            route_timing_stage("/v1/artists/{id}/tracks"),
            Some("artist_tracks")
        );
        assert_eq!(route_timing_stage("/v1/artists/{id}"), Some("artist"));
        assert_eq!(route_timing_stage("/v1/streams/resolve"), Some("resolve"));
        assert_eq!(route_timing_stage("/v1/artists/private-id"), None);
        assert_eq!(route_timing_stage("/v1/auth/status"), None);
    }

    #[test]
    fn listener_accepts_only_literal_loopback_and_formats_ipv6() {
        assert_eq!(
            origin_for_addr(parse_bind_address("127.0.0.1:47910").unwrap()),
            "http://127.0.0.1:47910"
        );
        assert_eq!(
            origin_for_addr(parse_bind_address("[::1]:47910").unwrap()),
            "http://[::1]:47910"
        );
        assert_eq!(parse_bind_address("[::1]:0").unwrap().port(), 0);
        for addr in [
            "0.0.0.0:47910",
            "[::]:47910",
            "127.0.0.2:47910",
            "192.168.1.2:47910",
            "[::ffff:127.0.0.1]:47910",
            "[::1%2]:47910",
            "localhost:47910",
            "invalid",
        ] {
            assert!(parse_bind_address(addr).is_err(), "{addr}");
        }
    }

    #[test]
    fn startup_compatibility_token_has_the_required_prefix_and_entropy() {
        let first = generate_compatibility_token().unwrap();
        let second = generate_compatibility_token().unwrap();
        assert_eq!(first.len(), 68);
        assert!(first.starts_with("ytm_"));
        assert!(first[4..]
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)));
        assert_ne!(first, second);
    }

    #[test]
    fn optional_binary_sibling_uses_the_target_suffix() {
        assert_eq!(
            sibling_binary("yt-dlp").unwrap().file_name().unwrap(),
            std::ffi::OsString::from(format!("yt-dlp{}", std::env::consts::EXE_SUFFIX))
        );
    }

    #[test]
    fn optional_botguard_failure_falls_back_once_and_reports_actual_availability() {
        let helper = Some(Path::new("synthetic-helper"));
        let mut attempts = Vec::new();
        let result = build_with_optional_botguard(helper, |bin| {
            attempts.push(bin.is_some());
            if bin.is_some() {
                Err("incompatible helper")
            } else {
                Ok("base client")
            }
        });
        assert_eq!(result, Ok(("base client", false)));
        assert_eq!(attempts, [true, false]);

        let result = build_with_optional_botguard(helper, |bin| {
            if bin.is_some() {
                Ok("helper client")
            } else {
                Err("unexpected fallback")
            }
        });
        assert_eq!(result, Ok(("helper client", true)));

        let result: Result<((), bool), _> = build_with_optional_botguard(helper, |bin| {
            Err(if bin.is_some() {
                "helper error"
            } else {
                "base error"
            })
        });
        assert_eq!(result, Err("base error"));
    }

    #[test]
    fn manifest_is_complete_and_requires_token() {
        let manifest: Value =
            serde_json::from_str(include_str!("../plugin/manifest.json")).unwrap();
        assert_eq!(manifest["id"], "yt-music");
        assert_eq!(manifest["name"], "Streaming — YouTube Music");
        assert_eq!(manifest["version"], VERSION);
        assert_eq!(manifest["runtime"], "http");
        assert_eq!(manifest["allowLocalhost"], true);
        assert_eq!(manifest["license"], "GPL-3.0-or-later");
        assert!(!manifest["description"].as_str().unwrap_or("").is_empty());
        let caps = manifest["capabilities"].as_array().unwrap();
        for cap in [
            "home",
            "health",
            "search",
            "artist_tracks",
            "lyrics",
            "stream",
            "download",
            "import_playlists",
            "import_likes",
            "import_subscriptions",
            "auth",
        ] {
            assert!(caps.iter().any(|c| c == cap), "missing capability {cap}");
        }
        let token = manifest["configSchema"]
            .as_array()
            .unwrap()
            .iter()
            .find(|f| f["key"] == "bearerToken")
            .expect("bearerToken field");
        assert_eq!(token["required"], false);
        assert_eq!(token["secret"], true);
    }

    #[test]
    fn artist_tracks_uses_the_published_playlist_id() {
        assert_eq!(
            artist_tracks_playlist_id(Some("VLOLAK5uy_artist")),
            Ok(Some("OLAK5uy_artist"))
        );
        assert_eq!(
            artist_tracks_playlist_id(Some("OLAK5uy_artist")),
            Ok(Some("OLAK5uy_artist"))
        );
        assert_eq!(artist_tracks_playlist_id(None), Ok(None));
        assert!(artist_tracks_playlist_id(Some("VL")).is_err());
        assert!(artist_tracks_playlist_id(Some("https://example.org/playlist")).is_err());
    }

    #[test]
    fn artist_tracks_distinguishes_available_continuations_from_a_partial_list() {
        assert_eq!(
            artist_tracks_continuation(ArtistTracksCoverage::Published, Some(1)),
            (Some(1), false)
        );
        assert_eq!(
            artist_tracks_continuation(ArtistTracksCoverage::Published, None),
            (None, false)
        );
        assert_eq!(
            artist_tracks_continuation(ArtistTracksCoverage::Published, Some(MAX_PAGE + 1)),
            (None, true)
        );
        assert_eq!(
            artist_tracks_continuation(ArtistTracksCoverage::Popular, None),
            (None, true)
        );
    }

    #[test]
    fn artist_tracks_response_uses_the_versioned_route_contract() {
        let result = PluginArtistTracksPage {
            tracks: Vec::new(),
            next_page: Some(2),
            coverage: ArtistTracksCoverage::Published,
            incomplete: false,
        };
        assert_eq!(
            serde_json::to_value(result).unwrap(),
            json!({
                "tracks": [], "nextPage": 2, "coverage": "published", "incomplete": false,
            })
        );
    }

    #[test]
    fn byte_range_parsing_covers_edge_cases() {
        assert_eq!(parse_byte_range("bytes=0-99", 1000), Ok((0, 99)));
        assert_eq!(parse_byte_range("bytes=100-", 1000), Ok((100, 999)));
        assert_eq!(parse_byte_range("bytes=-100", 1000), Ok((900, 999)));
        assert_eq!(parse_byte_range("bytes=900-5000", 1000), Ok((900, 999)));
        assert_eq!(parse_byte_range("bytes=0-0,10-20", 1000), Ok((0, 0)));
        assert!(parse_byte_range("bytes=1000-", 1000).is_err());
        assert!(parse_byte_range("bytes=500-100", 1000).is_err());
        assert!(parse_byte_range("bytes=-0", 1000).is_err());
        assert!(parse_byte_range("items=0-10", 1000).is_err());
        assert!(parse_byte_range("bytes=0-10", 0).is_err());
    }

    #[test]
    fn bearer_auth_requires_exact_token() {
        let mut headers = HeaderMap::new();
        assert!(!bearer_authorized("secret-token", &headers));
        headers.insert(
            header::AUTHORIZATION,
            "Bearer secret-token".parse().unwrap(),
        );
        assert!(bearer_authorized("secret-token", &headers));
        assert!(!bearer_authorized("other-token", &headers));
        assert!(!bearer_authorized("", &headers));
        headers.insert(header::AUTHORIZATION, "Basic secret-token".parse().unwrap());
        assert!(!bearer_authorized("secret-token", &headers));
        headers.insert(
            header::AUTHORIZATION,
            "bearer secret-token".parse().unwrap(),
        );
        assert!(bearer_authorized("secret-token", &headers));
    }

    #[test]
    fn remote_ids_and_media_filenames_are_sanitized() {
        assert_eq!(sanitize_remote_id(" khnokW3Mw24 "), Some("khnokW3Mw24"));
        assert_eq!(sanitize_remote_id("PL_abc-123"), Some("PL_abc-123"));
        assert_eq!(sanitize_remote_id("../etc"), None);
        assert_eq!(sanitize_remote_id(""), None);
        assert_eq!(sanitize_remote_id(&"a".repeat(129)), None);
        assert!(is_valid_media_filename("khnokW3Mw24.m4a"));
        assert!(is_valid_media_filename("khnokW3Mw24.low.m4a"));
        assert!(!is_valid_media_filename("../secret.m4a"));
        assert!(!is_valid_media_filename("a\\b.m4a"));
        assert!(!is_valid_media_filename(""));
    }

    #[test]
    fn expire_query_param_is_parsed() {
        let url = "https://rr2.googlevideo.com/videoplayback?id=1&expire=1797369020&itag=140";
        assert_eq!(parse_expire_param(url), Some(1797369020));
        assert_eq!(parse_expire_param("https://example.com/x"), None);
    }

    #[tokio::test]
    async fn mapping_never_invents_youtube_music_metadata() {
        let cache_dir = std::env::temp_dir().join(format!(
            "ytm-bridge-metadata-test-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let state = test_app_state(reqwest::Client::new(), cache_dir.clone());

        let track: TrackItem = serde_json::from_value(json!({
            "id": "track-id",
            "name": "Tema sin album",
            "duration": 123,
            "cover": [],
            "artists": [],
            "artist_id": null,
            "album": null,
            "view_count": null,
            "track_type": "video",
            "track_nr": null,
            "by_va": false
        }))
        .unwrap();
        let mapped = map_track(&state, &track, "");
        assert_eq!(mapped.album, "");
        assert!(mapped.artists.is_empty());
        assert_eq!(mapped.title, "Tema sin album");
        assert_eq!(mapped.duration_ms, 123_000);

        let rich_track: TrackItem = serde_json::from_value(json!({
            "id": "rich-track",
            "name": "Tema real",
            "duration": 200,
            "cover": [],
            "artists": [{ "id": null, "name": "Artista real" }],
            "artist_id": null,
            "album": { "id": "MPREb_test", "name": "Album real" },
            "view_count": null,
            "track_type": "track",
            "track_nr": 2,
            "by_va": false
        }))
        .unwrap();
        let mapped = map_track(&state, &rich_track, "");
        assert_eq!(mapped.album, "Album real");
        assert_eq!(mapped.artists, vec!["Artista real"]);

        let video: VideoItem = serde_json::from_value(json!({
            "id": "video-id",
            "name": "Videoclip",
            "duration": 95,
            "thumbnail": [],
            "channel": null,
            "publish_date": null,
            "publish_date_txt": null,
            "view_count": null,
            "is_live": false,
            "is_short": false,
            "is_upcoming": false,
            "short_description": null
        }))
        .unwrap();
        let mapped = map_video(&state, &video);
        assert_eq!(mapped.album, "");
        assert!(mapped.artists.is_empty());

        let channel_video: VideoItem = serde_json::from_value(json!({
            "id": "video-channel",
            "name": "Videoclip con canal",
            "duration": 95,
            "thumbnail": [],
            "channel": {
                "id": "UC123",
                "name": "Canal real",
                "avatar": [],
                "verification": "none",
                "subscriber_count": null
            },
            "publish_date": null,
            "publish_date_txt": null,
            "view_count": null,
            "is_live": false,
            "is_short": false,
            "is_upcoming": false,
            "short_description": null
        }))
        .unwrap();
        let mapped = map_video(&state, &channel_video);
        assert_eq!(mapped.album, "");
        assert_eq!(mapped.artists, vec!["Canal real"]);

        // A spent Home budget keeps the source rows in their original order;
        // a field not supplied by a provider stays empty rather than fabricated.
        let spent = HomeEnrichmentBudget::new(Duration::ZERO);
        let catalog = home_track_rows(&state, vec![rich_track, track], spent).await;
        assert_eq!(catalog.len(), 2);
        assert_eq!(catalog[0].remote_id, "rich-track");
        assert_eq!(catalog[0].title, "Tema real");
        assert_eq!(catalog[0].artists, ["Artista real"]);
        assert_eq!(catalog[0].album, "Album real");
        assert_eq!(catalog[0].duration_ms, 200_000);
        assert_eq!(catalog[1].remote_id, "track-id");
        assert_eq!(catalog[1].title, "Tema sin album");
        assert_eq!(catalog[1].album, "");
        assert!(catalog[1].artwork_url.is_none());

        let subscriptions = home_video_rows(&state, vec![channel_video, video], spent).await;
        assert_eq!(subscriptions.len(), 2);
        assert_eq!(subscriptions[0].remote_id, "video-channel");
        assert_eq!(subscriptions[0].artists, ["Canal real"]);
        assert_eq!(subscriptions[0].duration_ms, 95_000);
        assert_eq!(subscriptions[1].remote_id, "video-id");
        assert_eq!(subscriptions[1].title, "Videoclip");
        assert!(subscriptions[1].artists.is_empty());
        let _ = std::fs::remove_dir_all(&cache_dir);
    }

    #[test]
    fn path_configuration_preserves_os_strings_and_requires_absolute_defaults() {
        use std::ffi::OsString;
        assert_eq!(
            nonempty_path(Some(OsString::from(" folder "))),
            Some(PathBuf::from(" folder "))
        );
        assert!(nonempty_path(Some(OsString::new())).is_none());
        assert!(absolute_path(Some(OsString::from("relative"))).is_none());
        assert_eq!(
            absolute_path(Some(std::env::temp_dir().into_os_string())),
            Some(std::env::temp_dir())
        );
        #[cfg(unix)]
        {
            use std::os::unix::ffi::OsStringExt;
            let bytes = OsString::from_vec(vec![b'x', 0xff]);
            assert_eq!(
                nonempty_path(Some(bytes.clone())).unwrap().into_os_string(),
                bytes
            );
        }
    }

    #[test]
    fn invalid_management_credentials_are_preserved_without_leaking_contents() {
        let directory = std::env::temp_dir().join(format!(
            "ytm-bridge-invalid-sidecar-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&directory).unwrap();
        let path = sidecar_file(&directory);
        let invalid = [
            br#"{"pluginId":"other","origin":"http://127.0.0.1:47910","token":"secret-fixture-only"}"#.to_vec(),
            br#"{"pluginId":"yt-music","origin":"https://foreign.example:443","token":"secret-fixture-only"}"#.to_vec(),
            br#"{"pluginId":"yt-music","origin":"http://127.0.0.1:47910/path","token":"secret-fixture-only"}"#.to_vec(),
            br#"{"pluginId":"yt-music","origin":"http://[::1]:0","token":"secret-fixture-only"}"#.to_vec(),
            br#"{"pluginId":"yt-music","origin":"http://127.0.0.1:47910","token":{"secret-fixture-only":true}}"#.to_vec(),
            vec![b'x'; 16 * 1024 + 1],
        ];
        for data in invalid {
            std::fs::write(&path, &data).unwrap();
            let error = load_or_create_credential(&directory, None, MANIFEST_ORIGIN).unwrap_err();
            assert!(!error.contains("secret-fixture-only"));
            assert_eq!(std::fs::read(&path).unwrap(), data);
        }
        std::fs::remove_file(path).unwrap();
        std::fs::remove_dir(directory).unwrap();
    }

    #[test]
    fn android_locked_rename_primary_and_optional_cookie_on_host() {
        use credential::PublicationPolicy;
        let directory = std::env::temp_dir().join(format!(
            "ytm-bridge-android-publication-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let policy = PublicationPolicy::LockedRename;
        let primary = sidecar_file(&directory);
        let first =
            load_or_create_credential_with_policy(&directory, None, MANIFEST_ORIGIN, policy)
                .unwrap();
        let moved = load_or_create_credential_with_policy(
            &directory,
            None,
            "http://127.0.0.1:50001",
            policy,
        )
        .unwrap();
        assert_eq!(first, moved);
        let record = read_sidecar_credential(&primary).unwrap().unwrap();
        assert_eq!(record.origin, "http://127.0.0.1:50001");
        assert_eq!(record.token, first);
        let guard = credential::PublicationGuard::acquire(&primary, policy).unwrap();
        assert_eq!(
            write_private_file_locked(&primary, b"not a credential", false, &guard)
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::AlreadyExists
        );
        drop(guard);
        assert_eq!(
            read_sidecar_credential(&primary).unwrap().unwrap().token,
            first
        );

        let cookie = directory.join("cookies.txt");
        let guard = credential::PublicationGuard::acquire(&cookie, policy).unwrap();
        write_private_file_locked(&cookie, b"synthetic old mirror", false, &guard).unwrap();
        drop(guard);
        let withdrawn = withdraw_cookie_copy_with_policy(&directory, policy).unwrap();
        let inactive = withdrawn.inactive.as_ref().unwrap().clone();
        assert!(!cookie.exists() && inactive.exists());
        withdrawn.restore().unwrap();
        assert_eq!(std::fs::read(&cookie).unwrap(), b"synthetic old mirror");
        assert!(!inactive.exists());

        let withdrawn = withdraw_cookie_copy_with_policy(&directory, policy).unwrap();
        let inactive = withdrawn.inactive.as_ref().unwrap().clone();
        drop(withdrawn); // ambiguous cancellation must discard, never restore
        assert!(!cookie.exists() && !inactive.exists());
        assert!(directory.join("sidecar.json.lock").is_file());
        assert!(directory.join("cookies.txt.lock").is_file());
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn optional_cookie_copy_is_withdrawn_restored_or_discarded_without_stale_data() {
        let directory = std::env::temp_dir().join(format!(
            "ytm-bridge-cookie-copy-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&directory).unwrap();
        let path = directory.join("cookies.txt");
        assert!(withdraw_cookie_copy(&directory).unwrap().inactive.is_none());
        assert!(!remove_cookie_copy(&directory).unwrap());

        write_private_file(&path, b"synthetic-cookie-one", true).unwrap();
        let withdrawn = withdraw_cookie_copy(&directory).unwrap();
        let inactive = withdrawn.inactive.as_ref().unwrap().clone();
        assert!(!path.exists());
        assert_eq!(std::fs::read(&inactive).unwrap(), b"synthetic-cookie-one");
        // Setter failed: recover without changing the previous mirror.
        withdrawn.restore().unwrap();
        assert!(!inactive.exists());
        assert_eq!(std::fs::read(&path).unwrap(), b"synthetic-cookie-one");

        let withdrawn = withdraw_cookie_copy(&directory).unwrap();
        let inactive = withdrawn.inactive.as_ref().unwrap().clone();
        drop(withdrawn); // cancellation at an unknown point in the setter
        assert!(!inactive.exists());
        assert!(
            !path.exists(),
            "ambiguous cancellation must not restore stale credentials"
        );

        write_private_file(&path, b"synthetic-cookie-one", true).unwrap();
        let withdrawn = withdraw_cookie_copy(&directory).unwrap();
        let inactive = withdrawn.inactive.as_ref().unwrap().clone();
        // Setter succeeded: no old mirror can survive a subsequent validation failure.
        withdrawn.discard().unwrap();
        assert!(!inactive.exists());
        assert!(!path.exists());

        write_private_file(&path, b"synthetic-cookie-two", true).unwrap();
        assert!(remove_cookie_copy(&directory).unwrap());
        assert!(!remove_cookie_copy(&directory).unwrap());
        std::fs::create_dir(&path).unwrap();
        assert!(remove_cookie_copy(&directory).is_err());
        assert!(withdraw_cookie_copy(&directory).is_err());
        assert!(path.is_dir());
        std::fs::remove_dir(path).unwrap();
        std::fs::remove_dir(directory).unwrap();
    }

    #[test]
    fn token_command_preserves_live_origin_and_secret_files() {
        let directory = std::env::temp_dir().join(format!(
            "ytm-bridge-token-cli-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let ephemeral = parse_bind_address("[::1]:0").unwrap();
        assert!(management_token_for_cli(&directory, None, ephemeral).is_err());
        assert!(!directory.exists());
        let actual = "http://[::1]:54000";
        let token = load_or_create_credential(&directory, None, actual).unwrap();
        let path = sidecar_file(&directory);
        let before = std::fs::read(&path).unwrap();
        assert_eq!(
            management_token_for_cli(&directory, None, ephemeral).unwrap(),
            token
        );
        assert_eq!(
            management_token_for_cli(
                &directory,
                None,
                parse_bind_address("127.0.0.1:47910").unwrap()
            )
            .unwrap(),
            token
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
        let secret_copy = directory.join("synthetic-cookie.txt");
        write_private_file(&secret_copy, b"first", true).unwrap();
        write_private_file(&secret_copy, b"second", true).unwrap();
        assert_eq!(std::fs::read(&secret_copy).unwrap(), b"second");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for secret_path in [&path, &secret_copy] {
                assert_eq!(
                    std::fs::metadata(secret_path).unwrap().permissions().mode() & 0o777,
                    0o600
                );
            }
            assert_eq!(
                std::fs::metadata(&directory).unwrap().permissions().mode() & 0o077,
                0
            );
            let alias = directory.join("alias");
            std::os::unix::fs::symlink(&secret_copy, &alias).unwrap();
            assert!(write_private_file(&alias, b"overwritten", true).is_err());
            assert_eq!(std::fs::read(&secret_copy).unwrap(), b"second");
            std::fs::remove_file(alias).unwrap();
        }
        std::fs::remove_file(secret_copy).unwrap();
        std::fs::remove_file(path).unwrap();
        std::fs::remove_dir(directory).unwrap();
    }

    #[test]
    fn sidecar_credential_is_created_reused_and_persisted() {
        let dir = std::env::temp_dir().join(format!(
            "ytm-bridge-credential-test-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let token1 = load_or_create_credential(&dir, None, MANIFEST_ORIGIN).unwrap();
        assert_eq!(token1.len(), 64);
        let path = sidecar_file(&dir);
        assert_eq!(path, dir.join("sidecar.json"));
        let record: SidecarCredential =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(record.plugin_id, PLUGIN_ID);
        assert_eq!(record.origin, MANIFEST_ORIGIN);
        assert_eq!(record.token, token1);

        let token2 = load_or_create_credential(&dir, None, "http://127.0.0.1:50000").unwrap();
        assert_eq!(token1, token2);
        let moved: SidecarCredential =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(moved.origin, "http://127.0.0.1:50000");
        let persisted = std::fs::read(&path).unwrap();
        assert_eq!(
            load_or_create_credential(&dir, Some("  env-token  "), MANIFEST_ORIGIN).unwrap(),
            "env-token"
        );
        assert_eq!(std::fs::read(&path).unwrap(), persisted);
        let _ = std::fs::remove_dir_all(&dir);
    }

    async fn spawn_range_server(
        data: Arc<Vec<u8>>,
        max_inclusive: Option<u64>,
    ) -> (String, Arc<std::sync::atomic::AtomicUsize>) {
        use axum::extract::State as AxumState;

        #[derive(Clone)]
        struct MockState {
            data: Arc<Vec<u8>>,
            max_inclusive: Option<u64>,
            hits: Arc<std::sync::atomic::AtomicUsize>,
        }

        async fn handler(AxumState(state): AxumState<MockState>, headers: HeaderMap) -> Response {
            state
                .hits
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let total = state.data.len() as u64;
            let raw = headers
                .get(header::RANGE)
                .and_then(|value| value.to_str().ok())
                .unwrap_or("");
            let Ok((start, end)) = parse_byte_range(raw, total) else {
                return Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header(header::CONTENT_RANGE, format!("bytes */{total}"))
                    .body(Body::empty())
                    .unwrap();
            };
            if state.max_inclusive.is_some_and(|max| end > max) {
                return Response::builder()
                    .status(StatusCode::FORBIDDEN)
                    .body(Body::empty())
                    .unwrap();
            }
            let bytes = state.data[start as usize..=end as usize].to_vec();
            Response::builder()
                .status(StatusCode::PARTIAL_CONTENT)
                .header(header::ACCEPT_RANGES, "bytes")
                .header(
                    header::CONTENT_RANGE,
                    format!("bytes {start}-{end}/{total}"),
                )
                .header(header::CONTENT_LENGTH, bytes.len().to_string())
                .header(header::CONTENT_TYPE, "audio/mp4")
                .body(Body::from(bytes))
                .unwrap()
        }

        let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let app = Router::new()
            .route("/audio", get(handler))
            .with_state(MockState {
                data,
                max_inclusive,
                hits: Arc::clone(&hits),
            });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (format!("http://{addr}/audio"), hits)
    }

    pub(super) fn test_app_state(http: reqwest::Client, cache_dir: PathBuf) -> Arc<AppState> {
        let rp = RustyPipe::builder()
            .storage_dir(cache_dir.join("rp"))
            .no_reporter()
            .build()
            .unwrap();
        Arc::new(AppState {
            rp,
            bearer_token: "test-token".into(),
            consumer_token: Mutex::new(None),
            has_cookie: AtomicBool::new(false),
            has_oauth: AtomicBool::new(false),
            auth_generation: AtomicU64::new(0),
            home_generation: home_progress::GenerationToken::default(),
            auth: Mutex::new(AuthRuntime::idle()),
            yt_dlp_bin: None,
            http,
            cache_dir,
            bind_addr: "127.0.0.1:47910".parse().unwrap(),
            audio_tracks: Mutex::new(HashMap::new()),
            audio_warmup_slot: tokio::sync::Semaphore::new(1),
            fixture_audio_resolver_attempts: None,
            page_cache: Mutex::new(HashMap::new()),
            public_artist_tracks: PublicResponses::new(
                ARTIST_TRACKS_CACHE_TTL,
                ARTIST_TRACKS_CACHE_CAP,
            ),
            public_lyrics: PublicResponses::new(LYRICS_CACHE_TTL, LYRICS_CACHE_CAP),
            public_disk: persistent_cache::PublicDisk::disabled(),
            search_cache: Mutex::new(HashMap::new()),
            home_cache: Mutex::new(None),
            home_progress_enabled: false,
            home_progress_cache: Mutex::new(None),
            artwork_urls: Mutex::new(HashMap::new()),
            artwork_memory: Mutex::new(HashMap::new()),
            artwork_locks: Flights::new(),
            visitor: AsyncMutex::new(None),
            track_details_cache: Mutex::new(HashMap::new()),
            track_details_flights: Flights::new(),
            track_details_slots: tokio::sync::Semaphore::new(TRACK_DETAILS_CONCURRENCY),
            search_background_slots: Arc::new(tokio::sync::Semaphore::new(SEARCH_BACKGROUND_CAP)),
        })
    }

    #[tokio::test]
    async fn artwork_memory_budget_evicts_cold_entries_without_reducing_images() {
        let dir =
            std::env::temp_dir().join(format!("ytm-bridge-art-budget-{}", std::process::id()));
        let state = test_app_state(reqwest::Client::new(), dir.clone());
        let now = Instant::now();
        let image = CachedArtwork {
            bytes: Bytes::from(vec![0; ARTWORK_MAX_BYTES]),
            mime: "image/png".into(),
            at: now,
            last_used: now,
        };
        for id in ["hot", "cold", "other1", "other2"] {
            artwork_memory_put(&state, id, image.clone());
        }
        state
            .artwork_memory
            .lock()
            .unwrap()
            .get_mut("cold")
            .unwrap()
            .last_used -= Duration::from_secs(1);
        assert_eq!(
            artwork_memory_get(&state, "hot").unwrap().bytes.len(),
            ARTWORK_MAX_BYTES
        );
        artwork_memory_put(&state, "new", image);
        let cache = state.artwork_memory.lock().unwrap();
        assert_eq!(
            cache.values().map(|entry| entry.bytes.len()).sum::<usize>(),
            ARTWORK_MEMORY_BYTES
        );
        assert!(cache.contains_key("hot"));
        assert!(!cache.contains_key("cold"));
        drop(cache);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn page_cache_evicts_one_chain_instead_of_flushing_all() {
        let dir =
            std::env::temp_dir().join(format!("ytm-bridge-page-budget-{}", std::process::id()));
        let state = test_app_state(reqwest::Client::new(), dir.clone());
        for idx in 0..PAGE_CACHE_CAP {
            assert!(store_chain(&state, idx.to_string(), vec![None], None, None));
        }
        state
            .page_cache
            .lock()
            .unwrap()
            .get_mut("0")
            .unwrap()
            .updated -= Duration::from_secs(1);
        assert!(store_chain(
            &state,
            "replacement".into(),
            vec![None],
            None,
            None
        ));
        let cache = state.page_cache.lock().unwrap();
        assert_eq!(cache.len(), PAGE_CACHE_CAP);
        assert!(!cache.contains_key("0"));
        assert!(cache.contains_key("1"));
        assert!(cache.contains_key("replacement"));
        drop(cache);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn repeating_continuations_stop_cached_and_cold_walks() {
        fn fixture(token: &str) -> Paginator<TrackItem> {
            let mut page = Paginator::default();
            page.ctoken = Some(token.into());
            page.endpoint = ContinuationEndpoint::MusicSearch;
            page
        }
        let dir =
            std::env::temp_dir().join(format!("ytm-bridge-page-cycle-{}", std::process::id()));
        let state = test_app_state(reqwest::Client::new(), dir.clone());
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let continue_cycle = |cursor: PageCursor| {
            calls.fetch_add(1, Ordering::Relaxed);
            std::future::ready(Ok(fixture(if cursor.ctoken == "a" { "b" } else { "a" })))
        };
        let initial = || std::future::ready(Ok(fixture("a")));
        let (_, next) =
            paginated_page_with(&state, "cold".into(), 2, false, initial, continue_cycle)
                .await
                .unwrap();
        assert_eq!(next, None);
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        assert_eq!(
            state.page_cache.lock().unwrap()["cold"].incomplete_at,
            Some(2)
        );
        let mut warm_revision = None;
        for (page, expected) in [(0, Some(1)), (1, Some(2)), (2, None), (3, None), (4, None)] {
            let (_, next) =
                paginated_page_with(&state, "warm".into(), page, false, initial, continue_cycle)
                    .await
                    .unwrap();
            assert_eq!(next, expected);
            let revision = state.page_cache.lock().unwrap()["warm"].revision;
            if let Some(first_revision) = warm_revision {
                assert_eq!(revision, first_revision);
            } else {
                warm_revision = Some(revision);
            }
        }
        assert_eq!(calls.load(Ordering::Relaxed), 4);
        // Replaying a previous page replaces its later continuation sequence.
        let (_, next) =
            paginated_page_with(&state, "warm".into(), 1, false, initial, continue_cycle)
                .await
                .unwrap();
        assert_eq!(next, Some(2));
        assert_ne!(
            Some(state.page_cache.lock().unwrap()["warm"].revision),
            warm_revision
        );
        let (_, next) = paginated_page_with(&state, "self".into(), 1, false, initial, |cursor| {
            std::future::ready(Ok(fixture(&cursor.ctoken)))
        })
        .await
        .unwrap();
        assert_eq!(next, None);
        assert_eq!(
            state.page_cache.lock().unwrap()["self"].incomplete_at,
            Some(1)
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn home_fallback_rate_limit_is_not_an_empty_success() {
        let dir = std::env::temp_dir().join(format!(
            "ytm-home-fallback-{}-{}",
            std::process::id(),
            PAGE_CHAIN_REVISION.fetch_add(1, Ordering::Relaxed),
        ));
        let state = test_app_state(reqwest::Client::new(), dir.clone());
        let budget = HomeEnrichmentBudget::new(Duration::ZERO);
        let error = recommendation_shelf_with(
            &state,
            Some("seed".into()),
            false,
            budget,
            |seed| async move {
                assert_eq!(seed, "seed");
                Err(rustypipe::error::Error::HttpStatus(429, "synthetic".into()))
            },
        )
        .await
        .err()
        .expect("429 must stay typed");
        assert_eq!(error.code, api_error::ApiErrorCode::RateLimited);
        assert_eq!(error.retry_after_ms, Some(30_000));
        let result = PreparedHome::from_sources(
            PluginHomeFeed {
                shelves: Vec::new(),
            },
            Vec::new(),
            budget,
            Some(error.clone()),
        );
        assert_eq!(result.err().unwrap(), error);
        let partial = PreparedHome::from_sources(
            PluginHomeFeed {
                shelves: vec![PluginHomeShelf {
                    id: "available".into(),
                    title: "Available".into(),
                    subtitle: String::new(),
                    items: vec![PluginSearchItem::Track(PluginTrack {
                        remote_id: "other".into(),
                        title: "Other track".into(),
                        artists: vec![],
                        album: String::new(),
                        duration_ms: 1,
                        artwork_url: None,
                        mime_type: None,
                        bitrate: None,
                        lossless: None,
                    })],
                    library: false,
                }],
            },
            Vec::new(),
            budget,
            Some(error),
        )
        .unwrap();
        assert!(!partial.cacheable);
        assert!(
            recommendation_shelf_with(&state, None, false, budget, |_| async {
                panic!("missing seed must not request radio")
            })
            .await
            .unwrap()
            .is_none()
        );
        drop(state);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn home_library_continuation_keeps_partial_rows_on_timeout_and_drops_stale_epochs() {
        use rustypipe::error::Error;
        use std::cell::Cell;

        fn first_page() -> Paginator<u8> {
            let mut first = Paginator::default();
            first.items = vec![1];
            first.ctoken = Some("cursor".into());
            first
        }
        let dropped = Cell::new(false);
        struct DropSignal<'a>(&'a Cell<bool>);
        impl Drop for DropSignal<'_> {
            fn drop(&mut self) {
                self.0.set(true);
            }
        }
        let (rows, error) = collect_home_paginator_with(
            first_page(),
            4,
            Duration::from_millis(30),
            || true,
            |_| async {
                let _guard = DropSignal(&dropped);
                std::future::pending::<Result<Paginator<u8>, Error>>().await
            },
        )
        .await;
        assert_eq!(rows, vec![1]);
        assert!(dropped.get());
        assert_eq!(
            error.unwrap().code,
            api_error::ApiErrorCode::UpstreamUnavailable
        );

        let current = Cell::new(true);
        let (rows, error) = collect_home_paginator_with(
            first_page(),
            4,
            Duration::from_secs(1),
            || current.get(),
            |_| async {
                current.set(false);
                let mut next = Paginator::default();
                next.items = vec![2];
                Ok(next)
            },
        )
        .await;
        assert!(rows.is_empty());
        assert_eq!(
            error.unwrap().code,
            api_error::ApiErrorCode::AuthUnavailable
        );

        let calls = Cell::new(0);
        let (rows, error) = collect_home_paginator_with(
            first_page(),
            4,
            Duration::from_secs(1),
            || true,
            |_| async {
                calls.set(calls.get() + 1);
                Ok(first_page())
            },
        )
        .await;
        assert_eq!(calls.get(), 1);
        assert_eq!(rows, vec![1]);
        assert_eq!(
            error.unwrap().code,
            api_error::ApiErrorCode::UpstreamUnavailable
        );
    }

    #[tokio::test]
    async fn persistent_guest_guard_is_revoked_on_session_or_epoch_change() {
        let dir = std::env::temp_dir().join(format!(
            "ytm-public-guard-test-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir(&dir).unwrap();
        let state = test_app_state(reqwest::Client::new(), dir.clone());
        let epoch = state.auth_generation.load(Ordering::Acquire);
        let guard = disk_guest_guard(&state, epoch);
        assert!(guard());
        state.auth_generation.fetch_add(1, Ordering::SeqCst);
        assert!(!guard());
        let current = disk_guest_guard(&state, state.auth_generation.load(Ordering::Acquire));
        assert!(current());
        state.auth.lock().unwrap().state = "pending".into();
        assert!(!current());
        state.auth.lock().unwrap().state = "idle".into();
        state.has_cookie.store(true, Ordering::Release);
        assert!(!current());
        drop(state);
        assert!(!current());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn account_generation_rejects_stale_home_and_cursor_publication() {
        let dir =
            std::env::temp_dir().join(format!("ytm-bridge-page-epoch-{}", std::process::id()));
        let state = test_app_state(reqwest::Client::new(), dir.clone());
        let current = state.auth_generation.load(Ordering::Acquire);
        assert!(home_cache_put(
            &state,
            &PluginHomeFeed {
                shelves: Vec::new()
            },
            current
        ));
        assert!(home_cache_get(&state).is_some());
        assert!(account_checked_json(&state, Some(current), "current synthetic account").is_ok());
        state.auth_generation.fetch_add(1, Ordering::SeqCst);
        assert!(account_checked_json(&state, Some(current), "old synthetic account").is_err());
        assert_eq!(
            account_checked_json(&state, None, "guest synthetic response")
                .unwrap()
                .0,
            "guest synthetic response"
        );
        assert!(home_cache_get(&state).is_none());
        assert!(!home_cache_put(
            &state,
            &PluginHomeFeed {
                shelves: Vec::new()
            },
            current
        ));
        assert!(!store_chain(
            &state,
            "stale".into(),
            vec![None],
            None,
            Some(current)
        ));
        assert!(!state.page_cache.lock().unwrap().contains_key("stale"));
        let result = paginated_page_with::<TrackItem, _, _, _, _>(
            &state,
            "inflight".into(),
            0,
            true,
            || {
                state.auth_generation.fetch_add(1, Ordering::SeqCst);
                std::future::ready(Ok(Paginator::default()))
            },
            |_| std::future::ready(Ok(Paginator::default())),
        )
        .await;
        assert!(result.is_err());
        assert!(!state.page_cache.lock().unwrap().contains_key("inflight"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn logout_gate_blocks_guest_generation_until_cleanup_and_cancellation_is_failed_closed() {
        let dir = std::env::temp_dir().join(format!(
            "ytm-logout-epoch-{}-{}",
            std::process::id(),
            PAGE_CHAIN_REVISION.fetch_add(1, Ordering::Relaxed)
        ));
        let mut state = test_app_state(reqwest::Client::new(), dir.clone());
        Arc::get_mut(&mut state).unwrap().home_progress_enabled = true;
        let initial = state.auth_generation.load(Ordering::Acquire);
        let original_token = home_progress::generation_token(&state, initial).unwrap();
        assert!(disk_guest_current(&state, initial));
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            header::HeaderValue::from_static("Bearer test-token"),
        );
        headers.insert(
            home_progress::PROTOCOL_HEADER,
            header::HeaderValue::from_static("2"),
        );

        let cancelled = LogoutTransition::begin(&state).unwrap();
        let transition_epoch = state.auth_generation.load(Ordering::Acquire);
        assert!(transition_epoch > initial);
        assert_eq!(state.auth_status().state, "loggingOut");
        assert!(!disk_guest_current(&state, transition_epoch));
        assert!(home_progress::generation_token(&state, transition_epoch).is_none());
        let (_, Json(during)) = health(State(state.clone()), headers.clone()).await;
        assert!(during.get("homeGeneration").is_none());
        assert!(LogoutTransition::begin(&state).err().is_some());
        assert_eq!(
            auth_start_device(State(state.clone()), headers.clone())
                .await
                .err()
                .unwrap()
                .code,
            api_error::ApiErrorCode::AuthUnavailable
        );
        drop(cancelled);
        let failed_epoch = state.auth_generation.load(Ordering::Acquire);
        assert!(failed_epoch > transition_epoch);
        assert_eq!(state.auth_status().state, "failed");
        assert!(!disk_guest_current(&state, failed_epoch));
        assert!(home_progress::generation_token(&state, failed_epoch).is_none());

        // Retry cleanup explicitly; only a confirmed close becomes a stable new guest.
        let mut retry = LogoutTransition::begin(&state).unwrap();
        assert!(home_progress::generation_token(
            &state,
            state.auth_generation.load(Ordering::Acquire)
        )
        .is_none());
        retry.settle(true);
        drop(retry);
        let stable = state.auth_generation.load(Ordering::Acquire);
        assert_eq!(state.auth_status().state, "idle");
        assert!(disk_guest_current(&state, stable));
        let token = home_progress::generation_token(&state, stable).unwrap();
        assert_ne!(token, original_token);
        let (_, Json(health)) = health(State(state.clone()), headers).await;
        assert_eq!(health["homeGeneration"], token);
        assert!(logout_error(Err(rustypipe::error::Error::Auth(
            rustypipe::error::AuthError::NoLogin
        )))
        .is_none());
        drop(state);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn health_extension_is_management_only_for_enabled_stable_guest() {
        let dir = std::env::temp_dir().join(format!(
            "ytm-health-capability-{}-{}",
            std::process::id(),
            PAGE_CHAIN_REVISION.fetch_add(1, Ordering::Relaxed)
        ));
        let mut state = test_app_state(reqwest::Client::new(), dir.clone());
        *state.consumer_token.lock().unwrap() = Some("matching-only".into());
        let contract: Value =
            serde_json::from_str(include_str!("../fixtures/bridge-v1-contract.json")).unwrap();
        let request_headers = |token: Option<&str>| {
            let mut headers = HeaderMap::new();
            if let Some(token) = token {
                headers.insert(
                    header::AUTHORIZATION,
                    format!("Bearer {token}").parse().unwrap(),
                );
            }
            headers
        };
        let manager = request_headers(Some("test-token"));
        let expected_warmup = &contract["streamWarmup"]["managementExtensions"];
        let (_, Json(disabled)) = health(State(state.clone()), manager.clone()).await;
        assert_eq!(disabled["extensions"], *expected_warmup);
        let held = state.audio_warmup_slot.try_acquire().unwrap();
        let (_, Json(busy)) = health(State(state.clone()), manager.clone()).await;
        assert_eq!(busy["extensions"], *expected_warmup);
        drop(held);
        Arc::get_mut(&mut state).unwrap().home_progress_enabled = true;
        for token in [None, Some("matching-only"), Some("invalid")] {
            let mut response = health(State(state.clone()), request_headers(token))
                .await
                .1
                 .0;
            assert_eq!(response["version"], VERSION);
            response.as_object_mut().unwrap().remove("version");
            assert_eq!(response, contract["health"]["public"]);
        }
        let guest = health(State(state.clone()), manager.clone()).await.1 .0;
        assert_eq!(
            guest["extensions"],
            contract["health"]["managementGuestExtensions"]
        );
        assert_eq!(guest["authenticated"], false);
        assert_eq!(guest["ytDlp"], false);
        assert!(guest.get("homeGeneration").is_none());
        let mut v2 = manager.clone();
        v2.insert(
            home_progress::PROTOCOL_HEADER,
            header::HeaderValue::from_static("2"),
        );
        let (headers, Json(versioned)) = health(State(state.clone()), v2.clone()).await;
        assert_eq!(headers[header::CACHE_CONTROL], "no-store");
        assert_eq!(
            versioned["extensions"],
            contract["homeGenerationV2"]["managementGuestExtensions"]
        );
        let generation = versioned["homeGeneration"].as_str().unwrap();
        assert_eq!(generation.len(), 64);
        assert!(!generation.contains("test-token"));
        let (_, Json(same)) = health(State(state.clone()), v2.clone()).await;
        assert_eq!(same["homeGeneration"], versioned["homeGeneration"]);
        for token in [None, Some("matching-only"), Some("invalid")] {
            let mut headers = request_headers(token);
            headers.insert(
                home_progress::PROTOCOL_HEADER,
                header::HeaderValue::from_static("2"),
            );
            let (_, Json(body)) = health(State(state.clone()), headers).await;
            assert!(body.get("extensions").is_none());
            assert!(body.get("homeGeneration").is_none());
        }
        let mut malformed = v2.clone();
        malformed.append(
            home_progress::PROTOCOL_HEADER,
            header::HeaderValue::from_static("2"),
        );
        let (_, Json(body)) = health(State(state.clone()), malformed).await;
        assert_eq!(body["extensions"], *expected_warmup);
        assert!(body.get("homeGeneration").is_none());

        state.auth.lock().unwrap().state = "pending".into();
        let (_, Json(pending_legacy)) = health(State(state.clone()), manager.clone()).await;
        assert_eq!(pending_legacy["extensions"], *expected_warmup);
        let (_, Json(pending)) = health(State(state.clone()), v2).await;
        assert_eq!(pending["extensions"], *expected_warmup);
        assert!(pending.get("homeGeneration").is_none());
        state.auth.lock().unwrap().state = "idle".into();
        state.has_oauth.store(true, Ordering::Release);
        let oauth = health(State(state.clone()), manager.clone()).await.1 .0;
        assert_eq!(oauth["authMethod"], "oauth");
        assert_eq!(oauth["extensions"], *expected_warmup);
        state.has_oauth.store(false, Ordering::Release);
        state.has_cookie.store(true, Ordering::Release);
        let cookie = health(State(state.clone()), manager.clone()).await.1 .0;
        assert_eq!(cookie["authMethod"], "cookies");
        assert_eq!(cookie["extensions"], *expected_warmup);
        state.audio_warmup_slot.close();
        let (_, Json(unavailable)) = health(State(state.clone()), manager.clone()).await;
        assert!(unavailable.get("extensions").is_none());
        // Closing the warmup worker does not disable independent Home v1.
        state.has_cookie.store(false, Ordering::Release);
        let (_, Json(home_only)) = health(State(state.clone()), manager).await;
        assert_eq!(home_only["extensions"], json!({"homeProgress": 1}));
        drop(state);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn scoped_health_and_auth_handlers_do_not_disclose_account_or_manager_credentials() {
        let dir = std::env::temp_dir().join(format!(
            "ytm-contract-test-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let state = test_app_state(reqwest::Client::new(), dir.clone());
        *state.consumer_token.lock().unwrap() = Some("matching-only".into());
        state.has_oauth.store(true, Ordering::Release);
        let app = Router::new()
            .route("/v1/health", get(health))
            .route("/v1/auth/status", get(auth_status))
            // With OAuth only, account imports must fail before any network attempt.
            .route("/v1/user/playlists", get(user_playlists))
            .route("/v1/user/likes", get(user_likes))
            .route("/v1/user/subscriptions", get(user_subscriptions))
            // A dummy lyrics handler exercises the restriction without network access.
            .route("/v1/lyrics/{id}", get(|| async { StatusCode::NO_CONTENT }))
            .with_state(state.clone())
            .layer(axum::middleware::from_fn_with_state(
                state.clone(),
                restrict_consumer,
            ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = reqwest::Client::new();
        for token in [None, Some("matching-only")] {
            let mut request = client.get(format!("http://{addr}/v1/health"));
            if let Some(token) = token {
                request = request.bearer_auth(token);
            }
            let body: Value = request.send().await.unwrap().json().await.unwrap();
            assert_eq!(body["ok"], true);
            assert!(body.get("authMethod").is_none());
            assert!(body.get("authenticated").is_none());
            assert!(body.get("extensions").is_none());
            assert!(body.get("ytDlp").is_none());
        }
        let manager: Value = client
            .get(format!("http://{addr}/v1/health"))
            .bearer_auth("test-token")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(manager["authenticated"], true);
        assert_eq!(manager["authMethod"], "oauth");
        let restricted = client
            .get(format!("http://{addr}/v1/lyrics/test_ID-1"))
            .bearer_auth("matching-only")
            .send()
            .await
            .unwrap();
        assert_eq!(restricted.status(), StatusCode::FORBIDDEN);
        let restricted: Value = restricted.json().await.unwrap();
        assert_eq!(restricted["code"], "forbidden");
        assert!(restricted["error"].as_str().unwrap().contains("audio only"));
        let contract: Value =
            serde_json::from_str(include_str!("../fixtures/bridge-v1-contract.json")).unwrap();
        let expected = contract["errorResponses"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["name"] == "matching-forbidden")
            .unwrap();
        assert_eq!(restricted, expected["body"]);
        let unauth = client
            .get(format!("http://{addr}/v1/auth/status"))
            .send()
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            unauth.json::<Value>().await.unwrap()["code"],
            "authRequired"
        );
        for import in ["playlists", "likes", "subscriptions"] {
            let response = client
                .get(format!("http://{addr}/v1/user/{import}"))
                .bearer_auth("test-token")
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
            let body: Value = response.json().await.unwrap();
            assert_eq!(body["code"], "authRequired");
            assert_eq!(body["error"], "YouTube Music web account required");
        }
        server.abort();
        let _ = server.await;
        drop(state);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn public_cache_hits_require_auth_and_artist_pages_follow_the_live_chain() {
        let temp = std::env::temp_dir().canonicalize().unwrap();
        let dir = temp.join(format!(
            "ytm-bridge-public-cache-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let state = test_app_state(reqwest::Client::new(), dir.clone());
        let id = "fixture";
        let key = "artist:tracks:fixture";
        assert!(store_chain(&state, key.to_owned(), vec![None], None, None));
        let page = CachedArtistTracks {
            response: PluginArtistTracksPage {
                tracks: vec![],
                next_page: None,
                coverage: ArtistTracksCoverage::Popular,
                incomplete: true,
            },
            chain_revision: artist_page_revision(&state, key, 0),
        };
        assert!(page.matches_chain(&state, key, 0));
        assert!(!page.matches_chain(&state, key, 1));
        state
            .public_artist_tracks
            .get_or_load(
                "fixture/0".into(),
                id,
                |entry| entry.matches_chain(&state, key, 0),
                || async { Ok::<_, ()>(page.clone()) },
            )
            .await
            .unwrap();
        state
            .public_lyrics
            .get_or_load(id.into(), id, lyrics_fit_cache, || async {
                Ok::<_, ()>(json!({"body": "fixture", "footer": null}))
            })
            .await
            .unwrap();

        // Both entries are populated. Neither handler may use the cache before auth.
        assert!(matches!(get_artist_tracks(
            State(state.clone()), HeaderMap::new(), AxumPath(id.into()), Query(PageParams {page:0})
        ).await, Err(err) if err.status == StatusCode::UNAUTHORIZED));
        assert!(matches!(get_lyrics(
            State(state.clone()), HeaderMap::new(), AxumPath(id.into())
        ).await, Err(err) if err.status == StatusCode::UNAUTHORIZED));

        assert!(store_chain(&state, key.to_owned(), vec![None], None, None));
        assert!(!page.matches_chain(&state, key, 0));
        let retry = state
            .public_artist_tracks
            .get_or_load(
                "fixture/0".into(),
                id,
                |entry| entry.matches_chain(&state, key, 0),
                || async { Err("previous response must not hide this failure") },
            )
            .await;
        assert!(matches!(
            retry,
            Err("previous response must not hide this failure")
        ));
        state.page_cache.lock().unwrap().clear();
        assert!(artist_page_revision(&state, key, 0).is_none());
        drop(state);
        if dir
            .canonicalize()
            .is_ok_and(|resolved| resolved.parent() == Some(temp.as_path()))
        {
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn lyrics_memo_does_not_keep_blank_or_oversized_payloads() {
        assert!(lyrics_fit_cache(
            &json!({"body": "fixture", "footer": null})
        ));
        assert!(!lyrics_fit_cache(
            &json!({"body": "  ", "footer": "fixture"})
        ));
        assert!(!lyrics_fit_cache(
            &json!({"body": "x".repeat(LYRICS_CACHE_MAX_TEXT_BYTES), "footer": "!"})
        ));
    }

    #[test]
    fn visitor_data_is_extracted_from_youtube_bootstrap() {
        let html =
            r#"<html><script>var cfg = {"VISITOR_DATA":"Cgtabc_123","X":1};</script></html>"#;
        assert_eq!(
            parse_youtube_visitor_data(html),
            Some("Cgtabc_123".to_string())
        );
        assert_eq!(
            parse_youtube_visitor_data(r#"{"VISITOR_DATA":"a\"b"}"#),
            Some("a\"b".to_string())
        );
        assert_eq!(parse_youtube_visitor_data("<html></html>"), None);
        assert_eq!(parse_youtube_visitor_data(r#"{"VISITOR_DATA":""}"#), None);
    }

    #[test]
    fn music_home_payload_maps_native_playlists_and_song_mixes() {
        let dir = std::env::temp_dir().join(format!(
            "ytm-bridge-home-parse-test-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let state = test_app_state(reqwest::Client::new(), dir.clone());
        let payload = json!({
            "contents": {
                "singleColumnBrowseResultsRenderer": {
                    "tabs": [{
                        "tabRenderer": {
                            "content": {
                                "sectionListRenderer": {
                                    "contents": [
                                        {
                                            "musicCarouselShelfRenderer": {
                                                "header": {
                                                    "musicCarouselShelfBasicHeaderRenderer": {
                                                        "title": { "runs": [{ "text": "Throwback jams" }] }
                                                    }
                                                },
                                                "contents": [{
                                                    "musicTwoRowItemRenderer": {
                                                        "title": { "runs": [{ "text": "Classic Salsa Hits" }] },
                                                        "subtitle": { "runs": [{ "text": "Willie Colón, Grupo Niche" }] },
                                                        "navigationEndpoint": {
                                                            "browseEndpoint": {
                                                                "browseId": "VLRDCLAK5uy_test",
                                                                "browseEndpointContextSupportedConfigs": {
                                                                    "browseEndpointContextMusicConfig": {
                                                                        "pageType": "MUSIC_PAGE_TYPE_PLAYLIST"
                                                                    }
                                                                }
                                                            }
                                                        },
                                                        "thumbnail": {
                                                            "musicThumbnailRenderer": {
                                                                "thumbnail": {
                                                                    "thumbnails": [{
                                                                        "url": "https://lh3.googleusercontent.com/test-playlist",
                                                                        "width": 512,
                                                                        "height": 512
                                                                    }]
                                                                }
                                                            }
                                                        }
                                                    }
                                                }]
                                            }
                                        },
                                        {
                                            "musicCarouselShelfRenderer": {
                                                "header": {
                                                    "musicCarouselShelfBasicHeaderRenderer": {
                                                        "title": { "runs": [{ "text": "Song mixes" }] }
                                                    }
                                                },
                                                "contents": [{
                                                    "musicResponsiveListItemRenderer": {
                                                        "playlistItemData": { "videoId": "vid-home-1" },
                                                        "flexColumns": [
                                                            {
                                                                "musicResponsiveListItemFlexColumnRenderer": {
                                                                    "text": { "runs": [{ "text": "Song One" }] }
                                                                }
                                                            },
                                                            {
                                                                "musicResponsiveListItemFlexColumnRenderer": {
                                                                    "text": { "runs": [
                                                                        { "text": "Artist A" },
                                                                        { "text": " • " },
                                                                        { "text": "10M plays" }
                                                                    ] }
                                                                }
                                                            },
                                                            {
                                                                "musicResponsiveListItemFlexColumnRenderer": {
                                                                    "text": { "runs": [{ "text": "Album X" }] }
                                                                }
                                                            }
                                                        ],
                                                        "thumbnail": {
                                                            "musicThumbnailRenderer": {
                                                                "thumbnail": {
                                                                    "thumbnails": [{
                                                                        "url": "https://lh3.googleusercontent.com/test-track",
                                                                        "width": 120,
                                                                        "height": 120
                                                                    }]
                                                                }
                                                            }
                                                        }
                                                    }
                                                }]
                                            }
                                        }
                                    ]
                                }
                            }
                        }
                    }]
                }
            }
        });
        let shelves = parse_music_home_shelves(&state, &payload);
        assert_eq!(shelves.len(), 2);
        assert_eq!(shelves[0].title, "Throwback jams");
        assert!(!shelves[0].library);
        assert!(matches!(
            &shelves[0].items[0],
            PluginSearchItem::Playlist(playlist)
                if playlist.remote_id == "RDCLAK5uy_test"
                    && playlist.title == "Classic Salsa Hits"
        ));
        assert_eq!(shelves[1].title, "Song mixes");
        assert!(matches!(
            &shelves[1].items[0],
            PluginSearchItem::Track(track)
                if track.remote_id == "vid-home-1"
                    && track.title == "Song One"
                    && track.artists == vec!["Artist A".to_string()]
                    && track.album == "Album X"
        ));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn music_home_cookie_header_reads_youtube_netscape_rows() {
        let dir = std::env::temp_dir().join(format!(
            "ytm-bridge-cookie-test-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("cookies.txt"),
            "# Netscape HTTP Cookie File\n\
             .youtube.com\tTRUE\t/\tTRUE\t0\tPREF\tf6=40000000\n\
             #HttpOnly_.youtube.com\tTRUE\t/\tTRUE\t0\tSAPISID\ttest-sapisid\n\
             .example.com\tTRUE\t/\tFALSE\t0\tOTHER\tignored\n",
        )
        .unwrap();
        let state = test_app_state(reqwest::Client::new(), dir.clone());
        let header = cookie_header_from_netscape(&state).unwrap();
        assert!(header.contains("PREF=f6=40000000"));
        assert!(header.contains("SAPISID=test-sapisid"));
        assert!(!header.contains("OTHER"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn auth_status_exposes_web_cookie_capability_separately_from_oauth() {
        let cache = std::env::temp_dir().join(format!(
            "ytm-bridge-auth-test-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let state = test_app_state(reqwest::Client::new(), cache.clone());
        state.has_oauth.store(true, Ordering::Release);
        state.has_cookie.store(false, Ordering::Release);
        let oauth = state.auth_status();
        assert!(oauth.authenticated);
        assert_eq!(oauth.method.as_deref(), Some("oauth"));
        assert!(!oauth.library_import_available);

        state.has_cookie.store(true, Ordering::Release);
        let both = state.auth_status();
        assert!(both.authenticated);
        assert!(both.library_import_available);

        state.has_oauth.store(false, Ordering::Release);
        let cookie = state.auth_status();
        assert!(cookie.authenticated);
        assert_eq!(cookie.method.as_deref(), Some("cookies"));
        assert!(cookie.library_import_available);
        let _ = std::fs::remove_dir_all(&cache);
    }

    #[test]
    fn visionos_player_prefers_opus_251_and_falls_back_to_aac_140() {
        let now = 1_700_000_000u64;
        let player = json!({
            "playabilityStatus": { "status": "OK" },
            "streamingData": {
                "expiresInSeconds": "21540",
                "adaptiveFormats": [
                    {
                        "itag": 251,
                        "mimeType": "audio/webm; codecs=\"opus\"",
                        "bitrate": 160000,
                        "contentLength": "6126038",
                        "loudnessDb": 9,
                        "approxDurationMs": "226000",
                        "url": "https://rr1---sn-a.googlevideo.com/videoplayback?itag=251&expire=1700003600"
                    },
                    {
                        "itag": 140,
                        "mimeType": "audio/mp4; codecs=\"mp4a.40.2\"",
                        "bitrate": 130000,
                        "contentLength": "4931234",
                        "loudnessDb": 4.14,
                        "approxDurationMs": "226500",
                        "url": "https://rr2---sn-b.googlevideo.com/videoplayback?itag=140&expire=1700004000"
                    },
                    {
                        "itag": 141,
                        "drmTrackType": 1,
                        "mimeType": "audio/mp4",
                        "bitrate": 256000,
                        "url": "https://rr3---sn-c.googlevideo.com/drm?expire=1700004000"
                    },
                    {
                        "itag": 139,
                        "mimeType": "audio/mp4",
                        "bitrate": 48000,
                        "url": "https://googlevideo.com.evil.example/audio?expire=1700004000"
                    }
                ]
            }
        });
        let selected = parse_visionos_audio_format(&player, None, now).unwrap();
        assert_eq!(selected.itag, 251);
        assert_eq!(selected.mime, "audio/webm");
        assert_eq!(selected.total_len, 6_126_038);
        assert_eq!(selected.bitrate, Some(160));
        assert_eq!(selected.loudness_db, Some(9.0));
        assert_eq!(selected.duration_ms, Some(226_000));
        assert_eq!(selected.expires_unix, 1_700_003_600);

        let mut without_opus = player.clone();
        without_opus["streamingData"]["adaptiveFormats"]
            .as_array_mut()
            .unwrap()
            .retain(|format| format["itag"] != 251);
        let fallback = parse_visionos_audio_format(&without_opus, None, now).unwrap();
        assert_eq!(fallback.itag, 140);
        assert_eq!(fallback.mime, "audio/mp4");
        assert_eq!(fallback.total_len, 4_931_234);
        assert_eq!(fallback.bitrate, Some(130));
        assert!((fallback.loudness_db.unwrap() - 4.14).abs() < 1e-5);
        assert_eq!(fallback.duration_ms, Some(226_500));
        assert_eq!(fallback.expires_unix, 1_700_004_000);

        assert!(valid_visionos_audio_url(
            "https://rr1---sn.googlevideo.com/videoplayback?itag=140"
        )
        .is_some());
        assert!(valid_visionos_audio_url("https://googlevideo.com.evil.example/audio").is_none());
        assert!(valid_visionos_audio_url("http://rr1.googlevideo.com/audio").is_none());
        assert!(valid_visionos_audio_url("https://user:pass@rr1.googlevideo.com/audio").is_none());
    }

    #[test]
    fn visionos_player_rejects_unplayable_and_expired_formats() {
        let now = 1_700_000_000u64;
        let unplayable = json!({
            "playabilityStatus": { "status": "LOGIN_REQUIRED", "reason": "Sign in" },
            "streamingData": { "adaptiveFormats": [] }
        });
        let err = parse_visionos_audio_format(&unplayable, None, now).unwrap_err();
        assert_eq!(err.code, api_error::ApiErrorCode::AuthUnavailable);

        let expired = json!({
            "playabilityStatus": { "status": "OK" },
            "streamingData": {
                "adaptiveFormats": [{
                    "itag": 140,
                    "mimeType": "audio/mp4",
                    "bitrate": 130000,
                    "contentLength": "1234",
                    "url": "https://rr1---sn-a.googlevideo.com/videoplayback?itag=140&expire=1700000010"
                }]
            }
        });
        assert_eq!(
            parse_visionos_audio_format(&expired, None, now)
                .unwrap_err()
                .code,
            api_error::ApiErrorCode::StaleStream
        );
    }

    #[tokio::test]
    async fn artwork_registry_survives_state_recreation() {
        let dir = std::env::temp_dir().join(format!(
            "ytm-bridge-artwork-test-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let state = test_app_state(http.clone(), dir.clone());
        let upstream = "https://i.ytimg.com/vi/khnokW3Mw24/hqdefault.jpg";
        let proxy = artwork_proxy_url(&state, Some(upstream.to_string())).unwrap();
        let id = proxy
            .rsplit('/')
            .next()
            .unwrap()
            .split('?')
            .next()
            .unwrap()
            .to_string();
        assert!(valid_artwork_id(&id));
        assert_eq!(artwork_upstream_for(&state, &id).as_deref(), Some(upstream));

        let recreated = test_app_state(http, dir.clone());
        assert_eq!(
            artwork_upstream_for(&recreated, &id).as_deref(),
            Some(upstream)
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn upgrades_google_and_youtube_cover_thumbnails() {
        assert_eq!(
            upgrade_cover_thumbnail_url("https://yt3.googleusercontent.com/abc=w120-h120-l90-rj"),
            "https://yt3.googleusercontent.com/abc=w1080-h1080-l90-rj"
        );
        assert_eq!(
            upgrade_cover_thumbnail_url("https://lh3.googleusercontent.com/abc=w120-h120-p-l90-rj"),
            "https://lh3.googleusercontent.com/abc=w1080-h1080-p-l90-rj"
        );
        assert_eq!(
            upgrade_cover_thumbnail_url("https://yt3.ggpht.com/abc=w120-h120-l90-rj-dcJSSab50I"),
            "https://yt3.ggpht.com/abc=w1080-h1080-l90-rj-dcJSSab50I"
        );
        assert_eq!(
            upgrade_cover_thumbnail_url("https://lh3.googleusercontent.com/abc=s576"),
            "https://lh3.googleusercontent.com/abc=s1080"
        );
        assert_eq!(
            upgrade_cover_thumbnail_url("https://lh3.googleusercontent.com/abc=s1200"),
            "https://lh3.googleusercontent.com/abc=s1200"
        );
        let signed = "https://i.ytimg.com/vi/khnokW3Mw24/hqdefault.jpg?sqp=abc&rs=def";
        assert_eq!(
            upgrade_cover_thumbnail_url(signed),
            "https://i.ytimg.com/vi/khnokW3Mw24/maxresdefault.jpg"
        );
        assert_eq!(
            upgrade_cover_thumbnail_url("https://img.youtube.com/vi/YFHeEhzWlE0/hq720.jpg?sqp=abc"),
            "https://i.ytimg.com/vi/YFHeEhzWlE0/maxresdefault.jpg"
        );
        assert_eq!(
            upgrade_cover_thumbnail_url("https://example.test/cover.jpg?w=120"),
            "https://example.test/cover.jpg?w=120"
        );
    }

    #[test]
    fn artwork_candidates_fall_back_from_maxres_to_smaller_video_thumbnails() {
        let candidates = artwork_upstream_candidates(
            "https://i.ytimg.com/vi/YFHeEhzWlE0/hq720.jpg?sqp=abc&rs=def",
        );
        assert_eq!(
            candidates,
            vec![
                "https://i.ytimg.com/vi/YFHeEhzWlE0/maxresdefault.jpg",
                "https://i.ytimg.com/vi/YFHeEhzWlE0/hq720.jpg",
                "https://i.ytimg.com/vi/YFHeEhzWlE0/sddefault.jpg",
                "https://i.ytimg.com/vi/YFHeEhzWlE0/hqdefault.jpg",
                "https://i.ytimg.com/vi/YFHeEhzWlE0/mqdefault.jpg",
                "https://i.ytimg.com/vi/YFHeEhzWlE0/default.jpg",
                "https://i.ytimg.com/vi/YFHeEhzWlE0/hq720.jpg?sqp=abc&rs=def",
            ]
        );
        let cover =
            artwork_upstream_candidates("https://yt3.googleusercontent.com/abc=w120-h120-l90-rj");
        assert_eq!(
            cover,
            vec![
                "https://yt3.googleusercontent.com/abc=w1080-h1080-l90-rj",
                "https://yt3.googleusercontent.com/abc=w120-h120-l90-rj",
            ]
        );
    }

    #[tokio::test]
    async fn artwork_cache_v2_ignores_legacy_low_resolution_images_and_upgrades_urls() {
        let dir = std::env::temp_dir().join(format!(
            "ytm-bridge-artwork-test-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let state = test_app_state(reqwest::Client::new(), dir.clone());
        let upstream = "https://yt3.googleusercontent.com/abc=w120-h120-l90-rj";
        let id = artwork_id_for(upstream);
        let legacy_dir = dir.join("artwork");
        std::fs::create_dir_all(legacy_dir.join("urls")).unwrap();
        std::fs::write(legacy_dir.join(format!("{id}.bin")), [1_u8, 2, 3]).unwrap();
        std::fs::write(legacy_dir.join(format!("{id}.type")), "image/jpeg").unwrap();
        std::fs::write(legacy_dir.join("urls").join(format!("{id}.url")), upstream).unwrap();

        let (bytes_path, _) = artwork_paths(&state, &id);
        assert!(bytes_path.to_string_lossy().contains("artwork-v2"));
        assert!(
            artwork_disk_get(&state, &id).await.is_none(),
            "legacy low-resolution bytes must not be served from the new cache"
        );
        let resolved = artwork_upstream_for(&state, &id).unwrap();
        assert_eq!(
            artwork_upstream_candidates(&resolved)[0],
            "https://yt3.googleusercontent.com/abc=w1080-h1080-l90-rj"
        );
        let proxy = artwork_proxy_url(&state, Some(upstream.to_string())).unwrap();
        assert!(proxy.contains(&format!("/v1/artwork/{id}?v=2")));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn local_proxy_shares_prefix_and_streams_past_one_mib() {
        let total_len = 1024 * 1024 + 350_000usize;
        let data: Arc<Vec<u8>> = Arc::new((0..total_len).map(|idx| (idx % 251) as u8).collect());
        let (primary_url, primary_hits) = spawn_range_server(Arc::clone(&data), None).await;
        let (secondary_url, secondary_hits) = spawn_range_server(Arc::clone(&data), None).await;
        let dir = std::env::temp_dir().join(format!(
            "ytm-bridge-proxy-test-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let state = test_app_state(http, dir.clone());
        let track = Arc::new(ProxyTrack::new("proxy-test"));
        *track.meta.write().await = Some(AudioMeta {
            total_len: data.len() as u64,
            mime: "audio/mp4".into(),
            bitrate: Some(130),
            loudness_db: None,
            duration_ms: None,
        });
        *track.primary.write().await = Some(UpstreamStream {
            url: primary_url,
            headers: HashMap::new(),
            expires_unix: now_unix() + 3600,
            itag: Some(FALLBACK_AUDIO_ITAG),
            mime: "audio/mp4".into(),
            total_len: data.len() as u64,
        });
        *track.secondary.write().await = Some(UpstreamStream {
            url: secondary_url,
            headers: HashMap::new(),
            expires_unix: now_unix() + 3600,
            itag: Some(FALLBACK_AUDIO_ITAG),
            mime: "audio/mp4".into(),
            total_len: data.len() as u64,
        });

        // Two identical concurrent requests must share the same prefix fetch.
        let first = {
            let track = Arc::clone(&track);
            let state = Arc::clone(&state);
            tokio::spawn(async move { next_audio_chunk(&track, &state, 0, 65_535).await.unwrap() })
        };
        let second = {
            let track = Arc::clone(&track);
            let state = Arc::clone(&state);
            tokio::spawn(async move { next_audio_chunk(&track, &state, 0, 65_535).await.unwrap() })
        };
        let (first, second) = tokio::join!(first, second);
        let (first_bytes, first_next) = first.unwrap().unwrap();
        let (second_bytes, second_next) = second.unwrap().unwrap();
        assert_eq!(first_next, 65_536);
        assert_eq!(second_next, 65_536);
        assert_eq!(&first_bytes[..], &data[..65_536]);
        assert_eq!(&second_bytes[..], &data[..65_536]);
        assert_eq!(primary_hits.load(std::sync::atomic::Ordering::Relaxed), 1);

        // Serve the rest sequentially through the local proxy logic, crossing
        // the old RustyPipe 1 MiB boundary without using the yt-dlp fallback.
        let mut pos = 0u64;
        let mut rebuilt = Vec::new();
        while pos < data.len() as u64 {
            let (chunk, next_pos) = next_audio_chunk(&track, &state, pos, data.len() as u64 - 1)
                .await
                .unwrap()
                .unwrap();
            rebuilt.extend_from_slice(&chunk);
            pos = next_pos;
        }
        assert_eq!(rebuilt, *data);
        assert_eq!(secondary_hits.load(std::sync::atomic::Ordering::Relaxed), 0);
        assert!(primary_hits.load(std::sync::atomic::Ordering::Relaxed) > 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn local_proxy_switches_to_secondary_after_forbidden_primary_range() {
        let boundary = AUDIO_CHUNK_BYTES;
        let total_len = boundary as usize + 350_000usize;
        let data: Arc<Vec<u8>> = Arc::new((0..total_len).map(|idx| (idx % 241) as u8).collect());
        let (primary_url, primary_hits) =
            spawn_range_server(Arc::clone(&data), Some(boundary - 1)).await;
        let (secondary_url, secondary_hits) = spawn_range_server(Arc::clone(&data), None).await;
        let dir = std::env::temp_dir().join(format!(
            "ytm-bridge-proxy-fallback-test-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let mut state = test_app_state(http, dir.clone());
        Arc::get_mut(&mut state).unwrap().yt_dlp_bin = Some(PathBuf::from("yt-dlp-test"));
        let track = Arc::new(ProxyTrack::new("proxy-fallback-test"));
        *track.meta.write().await = Some(AudioMeta {
            total_len: data.len() as u64,
            mime: "audio/mp4".into(),
            bitrate: Some(130),
            loudness_db: None,
            duration_ms: None,
        });
        *track.primary.write().await = Some(UpstreamStream {
            url: primary_url,
            headers: HashMap::new(),
            expires_unix: now_unix() + 3600,
            itag: Some(FALLBACK_AUDIO_ITAG),
            mime: "audio/mp4".into(),
            total_len: data.len() as u64,
        });
        *track.secondary.write().await = Some(UpstreamStream {
            url: secondary_url,
            headers: HashMap::new(),
            expires_unix: now_unix() + 3600,
            itag: Some(FALLBACK_AUDIO_ITAG),
            mime: "audio/mp4".into(),
            total_len: data.len() as u64,
        });

        let first = fetch_audio_chunk(&track, &state, 0, data.len() as u64 - 1)
            .await
            .unwrap();
        assert_eq!(&first[..], &data[..boundary as usize]);
        assert!(!track.prefer_secondary.load(Ordering::Acquire));

        let fallback_pos = boundary;
        let fallback = fetch_audio_chunk(&track, &state, fallback_pos, data.len() as u64 - 1)
            .await
            .unwrap();
        assert!(fallback.len() <= AUDIO_CHUNK_BYTES as usize);
        assert_eq!(
            &fallback[..],
            &data[fallback_pos as usize..fallback_pos as usize + fallback.len()]
        );
        assert!(track.prefer_secondary.load(Ordering::Acquire));
        let primary_after_switch = primary_hits.load(Ordering::Relaxed);
        let secondary_after_switch = secondary_hits.load(Ordering::Relaxed);

        let repeat = fetch_audio_chunk(&track, &state, fallback_pos, data.len() as u64 - 1)
            .await
            .unwrap();
        assert_eq!(repeat, fallback);
        assert_eq!(
            primary_hits.load(Ordering::Relaxed),
            primary_after_switch,
            "primary must not be probed again after switching to secondary"
        );
        assert!(
            secondary_hits.load(Ordering::Relaxed) > secondary_after_switch,
            "subsequent ranges should go straight to the secondary stream"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn replacement_preserves_announced_format_and_ytdlp_reports_its_actual_itag() {
        let announced = AudioMeta {
            total_len: 4096,
            mime: "audio/webm".into(),
            bitrate: Some(160),
            loudness_db: None,
            duration_ms: Some(240_000),
        };
        let previous = UpstreamStream {
            url: "https://example.test/old".into(),
            headers: HashMap::new(),
            expires_unix: now_unix() + 60,
            itag: Some(251),
            mime: "audio/webm".into(),
            total_len: 4096,
        };
        let mut replacement = previous.clone();
        replacement.url = "https://example.test/new".into();
        assert!(validate_primary_refresh(&previous, &announced, &replacement, &announced).is_ok());

        replacement.itag = Some(250);
        assert!(validate_primary_refresh(&previous, &announced, &replacement, &announced).is_err());
        assert!(validate_audio_representation(Some(&announced), Some(250), &announced).is_ok());
        let incompatible = AudioMeta {
            mime: "audio/mp4".into(),
            ..announced.clone()
        };
        assert!(
            validate_audio_representation(Some(&announced), Some(140), &incompatible).is_err(),
            "AAC must never be substituted for an announced Opus stream"
        );
        let changed_length = AudioMeta {
            total_len: 8192,
            ..announced
        };
        assert!(
            validate_audio_representation(Some(&incompatible), Some(251), &changed_length).is_err()
        );

        assert_eq!(
            ytdlp_format_selector(251, Some("audio/webm")),
            "251/bestaudio[ext=webm]"
        );
        assert_eq!(
            ytdlp_format_selector(140, Some("audio/mp4")),
            "140/bestaudio[ext=m4a]"
        );
        let actual = json!({"format_id": "250", "ext": "webm"});
        assert_eq!(ytdlp_format_itag(&actual), Ok(250));
        assert_eq!(ytdlp_audio_mime(&actual), Some("audio/webm"));
        assert!(ytdlp_format_itag(&json!({"format_id": "audio"})).is_err());
        assert_eq!(ytdlp_audio_mime(&json!({"ext": "mp4"})), None);
    }

    #[test]
    fn upstream_range_headers_and_full_body_limits_are_checked() {
        assert_eq!(
            upstream_content_range("bytes 10-19/100"),
            Some((10, 19, 100))
        );
        assert_eq!(upstream_content_range("bytes 0-100/100"), None);
        assert_eq!(upstream_content_range("bytes 0-9/*"), None);
        assert!(full_body_can_complete_range(64, 1023, 1024, Some(1024)));
        assert!(!full_body_can_complete_range(64, 1022, 1024, Some(1024)));
        assert!(!full_body_can_complete_range(0, 1023, 1024, None));
        assert!(!full_body_can_complete_range(
            0,
            AUDIO_FULL_BODY_MAX_BYTES,
            AUDIO_FULL_BODY_MAX_BYTES + 1,
            Some(AUDIO_FULL_BODY_MAX_BYTES + 1)
        ));
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            "audio/webm; codecs=opus".parse().unwrap(),
        );
        assert!(upstream_mime_matches(&headers, "audio/webm"));
        assert!(!upstream_mime_matches(&headers, "audio/mp4"));
    }

    async fn spawn_full_body_server(
        data: Arc<Vec<u8>>,
        declared_len: Option<u64>,
        mime: &'static str,
    ) -> String {
        let app = Router::new().route(
            "/audio",
            get(move |headers: HeaderMap| {
                let data = Arc::clone(&data);
                async move {
                    assert!(headers.contains_key(header::RANGE));
                    let mut builder = Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, mime);
                    if let Some(length) = declared_len {
                        builder = builder.header(header::CONTENT_LENGTH, length);
                    }
                    builder.body(Body::from(data.as_ref().clone())).unwrap()
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}/audio")
    }

    #[tokio::test]
    async fn bounded_full_body_can_satisfy_only_a_compatible_suffix_range() {
        let data: Arc<Vec<u8>> = Arc::new((0..4096).map(|idx| (idx % 251) as u8).collect());
        let url =
            spawn_full_body_server(Arc::clone(&data), Some(data.len() as u64), "audio/mp4").await;
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        let source = UpstreamStream {
            url,
            headers: HashMap::new(),
            expires_unix: now_unix() + 3600,
            itag: Some(FALLBACK_AUDIO_ITAG),
            mime: "audio/mp4".into(),
            total_len: data.len() as u64,
        };
        let bytes = fetch_upstream_range(&http, &source, 137, data.len() as u64 - 1)
            .await
            .unwrap();
        assert_eq!(bytes, data[137..]);

        let suffix = fetch_upstream_range(&http, &source, 0, data.len() as u64 - 2)
            .await
            .unwrap_err();
        assert!(!suffix.refresh);
        assert!(suffix.message.contains("200"));
        let wrong_type = UpstreamStream {
            mime: "audio/webm".into(),
            ..source
        };
        let wrong_type = fetch_upstream_range(&http, &wrong_type, 0, data.len() as u64 - 1)
            .await
            .unwrap_err();
        assert!(wrong_type.message.contains("Content-Type"));
    }

    #[tokio::test]
    async fn oversized_full_body_is_rejected_before_downloading_it() {
        let data: Arc<Vec<u8>> = Arc::new(vec![42; (AUDIO_FULL_BODY_MAX_BYTES + 1) as usize]);
        let total = data.len() as u64;
        let url = spawn_full_body_server(data, Some(total), "audio/mp4").await;
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        let source = UpstreamStream {
            url,
            headers: HashMap::new(),
            expires_unix: now_unix() + 3600,
            itag: Some(FALLBACK_AUDIO_ITAG),
            mime: "audio/mp4".into(),
            total_len: total,
        };
        let err = fetch_upstream_range(&http, &source, 137, total - 1)
            .await
            .unwrap_err();
        assert!(err.message.contains("200"));
    }

    #[tokio::test]
    async fn upstream_forbidden_range_is_marked_for_url_refresh() {
        let data: Arc<Vec<u8>> = Arc::new(vec![7u8; 2048]);
        let (url, _) = spawn_range_server(Arc::clone(&data), Some(1023)).await;
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let source = UpstreamStream {
            url,
            headers: HashMap::new(),
            expires_unix: now_unix() + 3600,
            itag: Some(FALLBACK_AUDIO_ITAG),
            mime: "audio/mp4".into(),
            total_len: data.len() as u64,
        };
        let err = fetch_upstream_range(&http, &source, 1024, 2047)
            .await
            .unwrap_err();
        assert!(err.refresh);
        assert!(err.message.contains("403"));
        assert_eq!(err.api.status, StatusCode::GONE);
    }

    #[test]
    fn signed_media_uri_and_headers_are_strict() {
        for url in [
            "https://rr1.sn-a.googlevideo.com/videoplayback?itag=140",
            "https://rr2---sn-a.googlevideo.com/videoplayback/id/fixture",
        ] {
            assert!(valid_visionos_audio_url(url).is_some(), "{url}");
        }
        for url in [
            "https://127.0.0.1/videoplayback",
            "https://[::1]/videoplayback",
            "https://googlevideo.com/videoplayback",
            "https://rr1.googlevideo.com.evil.example/videoplayback",
            "https://rr1.googlevideo.com:8443/videoplayback",
            "https://rr1.googlevideo.com/videoplayback#fragment",
            "https://rr1.googlevideo.com/redirect?url=http://localhost/",
            "https://rr1.googlevideo.com/videoplayback/../redirect",
            "https://.googlevideo.com/videoplayback",
            "https://evil_googlevideo.googlevideo.com/videoplayback",
        ] {
            assert!(valid_visionos_audio_url(url).is_none(), "{url}");
        }
        let headers = header_map_from_ytdlp(&json!({
            "http_headers": {
                "User-Agent": "fixture",
                "Accept-Language": "en",
                "Host": "127.0.0.1",
                "rAnGe": "bytes=0-1",
                "Cookie": "private",
                "Authorization": "private",
                "Accept-Encoding": "gzip"
            }
        }));
        assert_eq!(headers.len(), 2);
        assert_eq!(headers["User-Agent"], "fixture");
    }

    #[test]
    fn resolve_request_force_refresh_is_optional_and_typed() {
        let regular: ResolveRequest =
            serde_json::from_value(json!({"remoteId":"fixture"})).unwrap();
        assert!(!regular.force_refresh);
        let fresh: ResolveRequest = serde_json::from_value(json!({
            "remoteId":"fixture", "quality":"high", "forceRefresh":true
        }))
        .unwrap();
        assert!(fresh.force_refresh);
        assert_eq!(fresh.quality.as_deref(), Some("high"));
    }

    #[tokio::test]
    async fn audio_proxy_head_and_first_range_failures_keep_http_contract() {
        async fn rate_limited() -> Response {
            Response::builder()
                .status(StatusCode::TOO_MANY_REQUESTS)
                .header(header::RETRY_AFTER, "7")
                .body(Body::empty())
                .unwrap()
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/audio", listener.local_addr().unwrap());
        let app = Router::new().route("/audio", get(rate_limited));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let dir = std::env::temp_dir().join(format!(
            "ytm-proxy-first-error-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let state = test_app_state(reqwest::Client::new(), dir.clone());
        let track = audio_track_for(&state, "fixture").unwrap();
        *track.meta.write().await = Some(AudioMeta {
            total_len: 1024,
            mime: "audio/mp4".into(),
            bitrate: None,
            loudness_db: None,
            duration_ms: None,
        });
        *track.primary.write().await = Some(UpstreamStream {
            url: url.clone(),
            headers: HashMap::new(),
            expires_unix: now_unix() + 3600,
            itag: Some(FALLBACK_AUDIO_ITAG),
            mime: "audio/mp4".into(),
            total_len: 1024,
        });
        let mut headers = HeaderMap::new();
        headers.insert(header::AUTHORIZATION, "Bearer test-token".parse().unwrap());
        headers.insert(header::RANGE, "bytes=100-199".parse().unwrap());
        let head = serve_audio(
            State(Arc::clone(&state)),
            axum::http::Method::HEAD,
            headers.clone(),
            AxumPath("fixture".into()),
        )
        .await
        .unwrap();
        assert_eq!(head.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(head.headers()[header::CONTENT_RANGE], "bytes 100-199/1024");
        assert_eq!(head.headers()[header::CONTENT_LENGTH], "100");
        assert!(axum::body::to_bytes(head.into_body(), 1)
            .await
            .unwrap()
            .is_empty());
        let error = serve_audio(
            State(Arc::clone(&state)),
            axum::http::Method::GET,
            headers,
            AxumPath("fixture".into()),
        )
        .await
        .unwrap_err();
        assert_eq!(error.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(error.retry_after_ms, Some(7000));
        let probe = probe_stream_total(&state.http, &url, &HashMap::new())
            .await
            .unwrap_err();
        assert_eq!(probe.status, StatusCode::TOO_MANY_REQUESTS);
        // A normal seek after a fresh URL has exactly the requested bytes and
        // its last short chunk does not include any bytes past the requested end.
        let data = Arc::new((0..1024).map(|i| (i % 251) as u8).collect::<Vec<_>>());
        let (fresh, hits) = spawn_range_server(Arc::clone(&data), None).await;
        track.primary.write().await.as_mut().unwrap().url = fresh;
        // Simulate passage of the advertised backoff without a wall-clock wait.
        track.rate_limit.0.lock().unwrap().as_mut().unwrap().until =
            Instant::now() - Duration::from_secs(1);
        let mut headers = HeaderMap::new();
        headers.insert(header::AUTHORIZATION, "Bearer test-token".parse().unwrap());
        headers.insert(header::RANGE, "bytes=1000-".parse().unwrap());
        let seek = serve_audio(
            State(Arc::clone(&state)),
            axum::http::Method::GET,
            headers,
            AxumPath("fixture".into()),
        )
        .await
        .unwrap();
        assert_eq!(seek.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            seek.headers()[header::CONTENT_RANGE],
            "bytes 1000-1023/1024"
        );
        assert_eq!(seek.headers()[header::CONTENT_LENGTH], "24");
        let body = axum::body::to_bytes(seek.into_body(), 25).await.unwrap();
        assert_eq!(&body[..], &data[1000..]);
        assert_eq!(hits.load(Ordering::Relaxed), 1);
        server.abort();
        drop(track);
        drop(state);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn probe_drains_only_the_requested_byte_and_checks_total() {
        let (url, hits) = spawn_range_server(Arc::new(vec![0; 1024]), None).await;
        assert_eq!(
            probe_stream_total(&reqwest::Client::new(), &url, &HashMap::new())
                .await
                .unwrap(),
            1024
        );
        assert_eq!(hits.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn probe_rejects_ambiguous_or_encoded_partial_responses() {
        async fn malformed_probe(AxumPath(kind): AxumPath<String>) -> Response {
            let mut response = Response::builder()
                .status(StatusCode::PARTIAL_CONTENT)
                .header(header::CONTENT_RANGE, "bytes 0-0/1024");
            let body = match kind.as_str() {
                "duplicate" => {
                    response = response.header(header::CONTENT_RANGE, "bytes 0-0/2048");
                    Body::from(vec![0u8])
                }
                "encoded" => {
                    response = response.header(header::CONTENT_ENCODING, "gzip");
                    Body::from(vec![0u8])
                }
                "length" => {
                    response = response.header(header::CONTENT_LENGTH, "2");
                    Body::from(vec![0u8; 2])
                }
                _ => panic!("unknown test fixture"),
            };
            response.body(body).unwrap()
        }
        let app = Router::new().route("/{kind}", get(malformed_probe));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = reqwest::Client::new();
        for kind in ["duplicate", "encoded", "length"] {
            let error =
                probe_stream_total(&client, &format!("http://{addr}/{kind}"), &HashMap::new())
                    .await
                    .unwrap_err();
            assert_eq!(error.status, StatusCode::BAD_GATEWAY, "{kind}");
        }
        server.abort();
    }

    #[tokio::test]
    async fn stream_resolution_preserves_caller_scope_even_with_cached_media() {
        let dir = std::env::temp_dir().join(format!(
            "ytm-resolver-scope-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(dir.join("media")).unwrap();
        let manager_bytes = vec![17u8; 8];
        std::fs::write(dir.join("media").join("fixture.m4a"), &manager_bytes).unwrap();
        let upstream_bytes = Arc::new(vec![23u8; 8]);
        let (url, hits) = spawn_range_server(Arc::clone(&upstream_bytes), None).await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let mut state = test_app_state(client.clone(), dir.clone());
        Arc::get_mut(&mut state).unwrap().bind_addr = addr;
        *state.consumer_token.lock().unwrap() = Some("matching-only".into());
        let track = audio_track_for(&state, "fixture").unwrap();
        *track.meta.write().await = Some(AudioMeta {
            total_len: upstream_bytes.len() as u64,
            mime: "audio/mp4".into(),
            bitrate: Some(128),
            loudness_db: None,
            duration_ms: None,
        });
        *track.primary.write().await = Some(UpstreamStream {
            url,
            headers: HashMap::new(),
            expires_unix: now_unix() + 3600,
            itag: Some(FALLBACK_AUDIO_ITAG),
            mime: "audio/mp4".into(),
            total_len: upstream_bytes.len() as u64,
        });
        let app = Router::new()
            .route("/v1/streams/resolve", post(resolve_stream))
            .route("/v1/audio/{remote_id}", get(serve_audio))
            .route("/v1/media/{filename}", get(serve_media))
            .route("/v1/auth/status", get(auth_status))
            .with_state(state.clone())
            .layer(axum::middleware::from_fn_with_state(
                state.clone(),
                restrict_consumer,
            ));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let resolve = format!("http://{addr}/v1/streams/resolve");
        let manager: Value = client
            .post(&resolve)
            .bearer_auth("test-token")
            .json(&json!({"remoteId":"fixture"}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        let matching: Value = client
            .post(&resolve)
            .bearer_auth("matching-only")
            .json(&json!({"remoteId":"fixture"}))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            manager["url"],
            format!("http://{addr}/v1/media/fixture.m4a")
        );
        assert_eq!(manager["headers"]["Authorization"], "Bearer test-token");
        assert_eq!(matching["url"], format!("http://{addr}/v1/audio/fixture"));
        assert_eq!(matching["headers"]["Authorization"], "Bearer matching-only");
        assert!(!matching.to_string().contains("test-token"));
        assert_eq!(hits.load(Ordering::Relaxed), 0);
        for path in ["/v1/media/fixture.m4a", "/v1/auth/status"] {
            let denied = client
                .get(format!("http://{addr}{path}"))
                .bearer_auth("matching-only")
                .send()
                .await
                .unwrap();
            assert_eq!(denied.status(), StatusCode::FORBIDDEN);
        }
        let manager_body = client
            .get(manager["url"].as_str().unwrap())
            .header(
                header::AUTHORIZATION,
                manager["headers"]["Authorization"].as_str().unwrap(),
            )
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(&manager_body[..], manager_bytes.as_slice());
        let matching_body = client
            .get(matching["url"].as_str().unwrap())
            .header(
                header::AUTHORIZATION,
                matching["headers"]["Authorization"].as_str().unwrap(),
            )
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(&matching_body[..], upstream_bytes.as_slice());
        assert_eq!(hits.load(Ordering::Relaxed), 1);
        server.abort();
        let _ = server.await;
        drop(track);
        drop(state);
        let _ = std::fs::remove_dir_all(dir);
    }

    async fn seed_range_stress_track(state: &AppState, url: String, total: u64) -> Arc<ProxyTrack> {
        seed_named_range_stress_track(state, "stress-fixture", url, total).await
    }

    async fn seed_named_range_stress_track(
        state: &AppState,
        remote_id: &str,
        url: String,
        total: u64,
    ) -> Arc<ProxyTrack> {
        let track = audio_track_for(state, remote_id).unwrap();
        track
            .desired_itag
            .store(FALLBACK_AUDIO_ITAG, Ordering::Release);
        *track.meta.write().await = Some(AudioMeta {
            total_len: total,
            mime: "audio/mp4".into(),
            bitrate: None,
            loudness_db: None,
            duration_ms: None,
        });
        *track.primary.write().await = Some(UpstreamStream {
            url,
            headers: HashMap::new(),
            expires_unix: now_unix() + 3600,
            itag: Some(FALLBACK_AUDIO_ITAG),
            mime: "audio/mp4".into(),
            total_len: total,
        });
        track
    }

    fn range_stress_dir(label: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "ytm-range-stress-{label}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    #[tokio::test]
    async fn active_track_capacity_does_not_duplicate_range_or_retry_state() {
        let dir = range_stress_dir("active-capacity");
        let state = test_app_state(reqwest::Client::new(), dir.clone());
        let mut active: Vec<_> = (0..AUDIO_TRACK_CACHE_CAP)
            .map(|index| Some(audio_track_for(&state, &format!("track-{index}")).unwrap()))
            .collect();
        let first = active[0].as_ref().unwrap().clone();
        state
            .audio_tracks
            .lock()
            .unwrap()
            .get_mut("track-0")
            .unwrap()
            .last_used = Instant::now() - Duration::from_secs(10);
        let held = first.range_slots.acquire().await.unwrap();
        first.remember_rate_limit(&ApiError::rate_limited(60_000));
        let denied = audio_track_for(&state, "overflow").err().unwrap();
        assert_eq!(denied.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(denied.code, api_error::ApiErrorCode::UpstreamUnavailable);
        assert_eq!(denied.retry_after_ms, Some(1_000));
        assert_eq!(
            state.audio_tracks.lock().unwrap().len(),
            AUDIO_TRACK_CACHE_CAP
        );
        let reused = audio_track_for(&state, "track-0").unwrap();
        assert!(Arc::ptr_eq(&first, &reused));
        assert_eq!(
            reused.range_slots.available_permits(),
            AUDIO_RANGE_CONCURRENCY - 1
        );
        assert_eq!(
            reused.rate_limit.check().unwrap_err().status,
            StatusCode::TOO_MANY_REQUESTS
        );
        drop(held);
        // Only this entry has no live stream or resolver referencing it.
        drop(active[1].take());
        let replacement = audio_track_for(&state, "overflow").unwrap();
        {
            let cache = state.audio_tracks.lock().unwrap();
            assert_eq!(cache.len(), AUDIO_TRACK_CACHE_CAP);
            assert!(!cache.contains_key("track-1"));
            assert!(Arc::ptr_eq(&cache["track-0"].track, &first));
            assert!(Arc::ptr_eq(&cache["overflow"].track, &replacement));
        }
        // Once two entries are idle, preserve the LRU among only those entries.
        drop(active[2].take());
        drop(replacement);
        state
            .audio_tracks
            .lock()
            .unwrap()
            .get_mut("track-2")
            .unwrap()
            .last_used = Instant::now() - Duration::from_secs(5);
        let final_track = audio_track_for(&state, "new-track").unwrap();
        {
            let cache = state.audio_tracks.lock().unwrap();
            assert_eq!(cache.len(), AUDIO_TRACK_CACHE_CAP);
            assert!(!cache.contains_key("track-2"));
            assert!(cache.contains_key("overflow"));
            assert!(Arc::ptr_eq(&cache["new-track"].track, &final_track));
        }
        drop((active, first, reused, final_track, state));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn concurrent_403_refresh_failure_is_shared_then_recovers() {
        let data = Arc::new(vec![0u8; 2048]);
        let (stale, _) = spawn_range_server(data.clone(), Some(0)).await;
        let (fresh, _) = spawn_range_server(data, None).await;
        let dir = range_stress_dir("403");
        let state = test_app_state(reqwest::Client::new(), dir.clone());
        let track = seed_range_stress_track(&state, stale.clone(), 2048).await;
        let original = track.primary.read().await.clone().unwrap();
        let rejected = fetch_upstream_range(&state.http, &original, 1, 2)
            .await
            .unwrap_err();
        assert!(rejected.refresh);
        assert_eq!(rejected.api.status, StatusCode::GONE);
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let barrier = Arc::new(tokio::sync::Barrier::new(16));
        let jobs: Vec<_> = (0..16)
            .map(|_| {
                let (track, attempts, stale, barrier) = (
                    track.clone(),
                    attempts.clone(),
                    stale.clone(),
                    barrier.clone(),
                );
                tokio::spawn(async move {
                    barrier.wait().await;
                    track
                        .refresh_primary_with(&stale, |_| async move {
                            attempts.fetch_add(1, Ordering::SeqCst);
                            tokio::time::sleep(Duration::from_millis(20)).await;
                            Err(ApiError::stale_stream())
                        })
                        .await
                })
            })
            .collect();
        for result in futures_util::future::join_all(jobs).await {
            assert_eq!(result.unwrap().err().unwrap().status, StatusCode::GONE);
        }
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        assert!(!track.primary.read().await.as_ref().unwrap().is_valid());
        // Explicitly advance the gate deadline; no flaky multi-second sleep.
        track
            .primary_failure
            .0
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .until = Instant::now() - Duration::from_secs(1);
        let meta = track.meta.read().await.clone().unwrap();
        let mut refreshed = original.clone();
        refreshed.url = fresh.clone();
        let response = track
            .refresh_primary_with(&stale, |wanted| async move {
                assert_eq!(wanted, Some(FALLBACK_AUDIO_ITAG));
                Ok((refreshed, meta))
            })
            .await
            .unwrap();
        assert_eq!(response.url, fresh);
        // Late waiter referring to the old URL must reuse the published URL.
        let response = track
            .refresh_primary_with(&stale, |_| async {
                panic!("late waiter attempted another resolution");
            })
            .await
            .unwrap();
        assert_eq!(response.url, fresh);
        drop(track);
        drop(state);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn concurrent_429_ranges_respect_track_budget_and_retry_after() {
        let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let limited = Arc::new(AtomicBool::new(true));
        let app = Router::new().route(
            "/audio",
            get({
                let (hits, limited) = (hits.clone(), limited.clone());
                move || {
                    let (hits, limited) = (hits.clone(), limited.clone());
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        if limited.load(Ordering::Acquire) {
                            Response::builder()
                                .status(StatusCode::TOO_MANY_REQUESTS)
                                .header(header::RETRY_AFTER, "9")
                                .body(Body::empty())
                                .unwrap()
                        } else {
                            Response::builder()
                                .status(StatusCode::PARTIAL_CONTENT)
                                .header(header::CONTENT_RANGE, "bytes 100-100/256")
                                .header(header::CONTENT_TYPE, "audio/mp4")
                                .body(Body::from(vec![0x22u8]))
                                .unwrap()
                        }
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/audio", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let dir = range_stress_dir("429");
        let state = test_app_state(reqwest::Client::new(), dir.clone());
        let track = seed_range_stress_track(&state, url, 256).await;
        let barrier = Arc::new(tokio::sync::Barrier::new(32));
        let jobs: Vec<_> = (0..32)
            .map(|_| {
                let (state, track, barrier) = (state.clone(), track.clone(), barrier.clone());
                tokio::spawn(async move {
                    barrier.wait().await;
                    fetch_audio_chunk(&track, &state, 100, 100)
                        .await
                        .unwrap_err()
                })
            })
            .collect();
        for result in futures_util::future::join_all(jobs).await {
            let failure = result.unwrap();
            assert_eq!(failure.status, StatusCode::TOO_MANY_REQUESTS);
            assert!((1..=9_001).contains(&failure.retry_after_ms.unwrap()));
        }
        let limited_hits = hits.load(Ordering::SeqCst);
        assert!((1..=AUDIO_RANGE_CONCURRENCY).contains(&limited_hits));
        assert_eq!(
            track.range_slots.available_permits(),
            AUDIO_RANGE_CONCURRENCY
        );
        assert_eq!(
            fetch_audio_chunk(&track, &state, 100, 100)
                .await
                .unwrap_err()
                .status,
            StatusCode::TOO_MANY_REQUESTS
        );
        assert_eq!(hits.load(Ordering::SeqCst), limited_hits);
        limited.store(false, Ordering::Release);
        track.rate_limit.0.lock().unwrap().as_mut().unwrap().until =
            Instant::now() - Duration::from_secs(1);
        assert_eq!(
            fetch_audio_chunk(&track, &state, 100, 100).await.unwrap(),
            vec![0x22u8]
        );
        assert_eq!(hits.load(Ordering::SeqCst), limited_hits + 1);
        server.abort();
        let _ = server.await;
        drop(track);
        drop(state);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn overlapping_http_seeks_return_exact_206_bodies() {
        let total = (AUDIO_CHUNK_BYTES * 6 + 17) as usize;
        let bytes = Arc::new((0..total).map(|i| (i % 251) as u8).collect::<Vec<_>>());
        let (url, hits) = spawn_range_server(bytes.clone(), None).await;
        let dir = range_stress_dir("seeks");
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let state = test_app_state(client.clone(), dir.clone());
        let track = seed_range_stress_track(&state, url, total as u64).await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = format!(
            "http://{}/v1/audio/stress-fixture",
            listener.local_addr().unwrap()
        );
        let app = Router::new()
            .route("/v1/audio/{remote_id}", get(serve_audio))
            .with_state(state.clone());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let jobs: Vec<_> = (0..24)
            .map(|index| {
                let (client, proxy, bytes) = (client.clone(), proxy.clone(), bytes.clone());
                tokio::spawn(async move {
                    let start = (index * 37_792 + 1) % total;
                    let end = (start + AUDIO_CHUNK_BYTES as usize + index * 3).min(total - 1);
                    let response = client
                        .get(proxy)
                        .bearer_auth("test-token")
                        .header(header::RANGE, format!("bytes={start}-{end}"))
                        .send()
                        .await
                        .unwrap();
                    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
                    assert_eq!(
                        response.headers()[header::CONTENT_RANGE],
                        format!("bytes {start}-{end}/{total}")
                    );
                    assert_eq!(
                        response.headers()[header::CONTENT_LENGTH],
                        (end - start + 1).to_string()
                    );
                    assert_eq!(&response.bytes().await.unwrap()[..], &bytes[start..=end]);
                })
            })
            .collect();
        let results = tokio::time::timeout(
            Duration::from_secs(10),
            futures_util::future::join_all(jobs),
        )
        .await
        .unwrap();
        for result in results {
            result.unwrap();
        }
        assert_eq!(hits.load(Ordering::Relaxed), 48);
        assert_eq!(
            track.range_slots.available_permits(),
            AUDIO_RANGE_CONCURRENCY
        );
        server.abort();
        let _ = server.await;
        drop(track);
        drop(state);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn slow_or_truncated_ranges_do_not_re_resolve_a_valid_url() {
        async fn bad_body(AxumPath(kind): AxumPath<String>) -> Response {
            let body = if kind == "truncated" {
                Body::from_stream(stream::once(async {
                    Ok::<_, std::io::Error>(Bytes::from_static(&[1]))
                }))
            } else {
                Body::from_stream(stream::once(std::future::pending::<
                    Result<Bytes, std::io::Error>,
                >()))
            };
            Response::builder()
                .status(StatusCode::PARTIAL_CONTENT)
                .header(header::CONTENT_RANGE, "bytes 10-11/256")
                .header(header::CONTENT_TYPE, "audio/mp4")
                .body(body)
                .unwrap()
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = Router::new().route("/{kind}", get(bad_body));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let dir = range_stress_dir("bad-body");
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_millis(250))
            .build()
            .unwrap();
        let state = test_app_state(client, dir.clone());
        let track = seed_range_stress_track(&state, format!("http://{addr}/truncated"), 256).await;
        for kind in ["truncated", "slow"] {
            let url = format!("http://{addr}/{kind}");
            track.primary.write().await.as_mut().unwrap().url = url.clone();
            let outcome = tokio::time::timeout(
                Duration::from_secs(3),
                fetch_audio_chunk(&track, &state, 10, 11),
            )
            .await
            .unwrap()
            .unwrap_err();
            assert_eq!(outcome.status, StatusCode::BAD_GATEWAY);
            let cached = track.primary.read().await.clone().unwrap();
            assert_eq!(cached.url, url);
            assert!(cached.is_valid());
            assert!(track.primary_failure.0.lock().unwrap().is_none());
        }
        server.abort();
        let _ = server.await;
        drop(track);
        drop(state);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn disconnect_drops_slow_upstream_body_and_releases_range_permit() {
        struct NotifyOnDrop(Arc<tokio::sync::Notify>);
        impl Drop for NotifyOnDrop {
            fn drop(&mut self) {
                self.0.notify_one();
            }
        }
        let started = Arc::new(tokio::sync::Notify::new());
        let dropped = Arc::new(tokio::sync::Notify::new());
        let total = AUDIO_CHUNK_BYTES * 2;
        let app = Router::new().route(
            "/audio",
            get({
                let (started, dropped) = (started.clone(), dropped.clone());
                move |headers: HeaderMap| {
                    let (started, dropped) = (started.clone(), dropped.clone());
                    async move {
                        let (start, end) =
                            parse_byte_range(headers[header::RANGE].to_str().unwrap(), total)
                                .unwrap();
                        let body = if start == 0 {
                            Body::from(vec![0x35u8; (end - start + 1) as usize])
                        } else {
                            Body::from_stream(stream::once(async move {
                                let _notify = NotifyOnDrop(dropped);
                                started.notify_one();
                                std::future::pending::<Result<Bytes, std::io::Error>>().await
                            }))
                        };
                        Response::builder()
                            .status(StatusCode::PARTIAL_CONTENT)
                            .header(
                                header::CONTENT_RANGE,
                                format!("bytes {start}-{end}/{total}"),
                            )
                            .header(header::CONTENT_TYPE, "audio/mp4")
                            .body(body)
                            .unwrap()
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/audio", listener.local_addr().unwrap());
        let upstream_server =
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let dir = range_stress_dir("disconnect");
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let state = test_app_state(client.clone(), dir.clone());
        let track = seed_range_stress_track(&state, url, total).await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = listener.local_addr().unwrap();
        let proxy = format!("http://{proxy_addr}/v1/audio/stress-fixture");
        let app = Router::new()
            .route("/v1/audio/{remote_id}", get(serve_audio))
            .with_state(state.clone());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut response = client
            .get(&proxy)
            .bearer_auth("test-token")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let mut received = 0;
        while received < AUDIO_CHUNK_BYTES {
            let chunk = tokio::time::timeout(Duration::from_secs(3), response.chunk())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(chunk.iter().all(|byte| *byte == 0x35));
            received += chunk.len() as u64;
        }
        tokio::time::timeout(Duration::from_secs(3), started.notified())
            .await
            .unwrap();
        drop(response);
        tokio::time::timeout(Duration::from_secs(3), dropped.notified())
            .await
            .unwrap();
        let permits = tokio::time::timeout(
            Duration::from_secs(3),
            track
                .range_slots
                .acquire_many(AUDIO_RANGE_CONCURRENCY as u32),
        )
        .await
        .unwrap()
        .unwrap();
        drop(permits);
        let resumed = client
            .get(proxy)
            .bearer_auth("test-token")
            .header(header::RANGE, "bytes=100-101")
            .send()
            .await
            .unwrap();
        assert_eq!(resumed.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(&resumed.bytes().await.unwrap()[..], &[0x35u8; 2]);
        // Disconnect with a seek whose very first chunk is stalled. No HTTP
        // response headers have been sent yet, so test actual TCP cancellation.
        let mut socket = tokio::net::TcpStream::connect(proxy_addr).await.unwrap();
        let request = format!(
            "GET /v1/audio/stress-fixture HTTP/1.1\r\nHost: {proxy_addr}\r\nAuthorization: Bearer test-token\r\nRange: bytes={}-{}\r\n\r\n",
            AUDIO_CHUNK_BYTES, total - 1
        );
        tokio::io::AsyncWriteExt::write_all(&mut socket, request.as_bytes())
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), started.notified())
            .await
            .unwrap();
        drop(socket);
        tokio::time::timeout(Duration::from_secs(3), dropped.notified())
            .await
            .unwrap();
        let permits = tokio::time::timeout(
            Duration::from_secs(3),
            track
                .range_slots
                .acquire_many(AUDIO_RANGE_CONCURRENCY as u32),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(track.prefix_fill.try_lock().is_ok());
        drop(permits);
        server.abort();
        upstream_server.abort();
        let _ = server.await;
        let _ = upstream_server.await;
        drop(track);
        drop(state);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn http_active_track_saturation_recovers_after_completion_and_disconnect() {
        const WAIT: Duration = Duration::from_secs(5);
        const TAIL: usize = 8;
        let total = AUDIO_CHUNK_BYTES + TAIL as u64;

        #[derive(Default)]
        struct Gate {
            started: tokio::sync::Notify,
            release: tokio::sync::Notify,
            stopped: tokio::sync::Notify,
        }
        struct NotifyOnDrop(Arc<Gate>);
        impl Drop for NotifyOnDrop {
            fn drop(&mut self) {
                self.0.stopped.notify_one();
            }
        }
        async fn open_pending(
            client: &reqwest::Client,
            base: &str,
            id: usize,
            gate: &Gate,
            total: u64,
        ) -> reqwest::Response {
            let mut response = tokio::time::timeout(
                WAIT,
                client
                    .get(format!("{base}/track-{id}"))
                    .bearer_auth("test-token")
                    .send(),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.content_length(), Some(total));
            let mut bytes = 0u64;
            while bytes < AUDIO_CHUNK_BYTES {
                let chunk = tokio::time::timeout(WAIT, response.chunk())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                assert!(chunk.iter().all(|byte| *byte == id as u8));
                bytes += chunk.len() as u64;
            }
            assert_eq!(bytes, AUDIO_CHUNK_BYTES);
            tokio::time::timeout(WAIT, gate.started.notified())
                .await
                .unwrap();
            response
        }
        async fn assert_saturated(client: &reqwest::Client, base: &str, id: usize) {
            let denied = tokio::time::timeout(
                WAIT,
                client
                    .get(format!("{base}/track-{id}"))
                    .bearer_auth("test-token")
                    .send(),
            )
            .await
            .unwrap()
            .unwrap();
            let contract: Value =
                serde_json::from_str(include_str!("../fixtures/bridge-v1-contract.json")).unwrap();
            let expected = contract["errorResponses"]
                .as_array()
                .unwrap()
                .iter()
                .find(|case| case["name"] == "proxy-saturated")
                .unwrap();
            assert_eq!(
                u64::from(denied.status().as_u16()),
                expected["status"].as_u64().unwrap()
            );
            assert_eq!(
                denied.headers()[header::CONTENT_TYPE],
                expected["headers"]["content-type"].as_str().unwrap()
            );
            assert_eq!(
                denied.headers()[header::RETRY_AFTER],
                expected["headers"]["retry-after"].as_str().unwrap()
            );
            let json: Value = denied.json().await.unwrap();
            assert_eq!(json, expected["body"]);
        }
        async fn wait_idle(state: &AppState, id: usize) {
            let key = format!("track-{id}");
            tokio::time::timeout(WAIT, async {
                loop {
                    let idle = state
                        .audio_tracks
                        .lock()
                        .unwrap()
                        .get(&key)
                        .is_some_and(|entry| Arc::strong_count(&entry.track) == 1);
                    if idle {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
        }

        let gates: Arc<Vec<_>> = Arc::new(
            (0..AUDIO_TRACK_CACHE_CAP + 2)
                .map(|_| Arc::new(Gate::default()))
                .collect(),
        );
        let upstream = Router::new().route(
            "/audio/{id}",
            get({
                let gates = gates.clone();
                move |AxumPath(id): AxumPath<usize>, headers: HeaderMap| {
                    let gate = gates[id].clone();
                    async move {
                        let (start, end) =
                            parse_byte_range(headers[header::RANGE].to_str().unwrap(), total)
                                .unwrap();
                        let len = (end - start + 1) as usize;
                        let body = if start == 0 {
                            Body::from(vec![id as u8; len])
                        } else {
                            Body::from_stream(stream::once(async move {
                                let _notify = NotifyOnDrop(gate.clone());
                                gate.started.notify_one();
                                gate.release.notified().await;
                                Ok::<_, std::io::Error>(Bytes::from(vec![id as u8; len]))
                            }))
                        };
                        Response::builder()
                            .status(StatusCode::PARTIAL_CONTENT)
                            .header(
                                header::CONTENT_RANGE,
                                format!("bytes {start}-{end}/{total}"),
                            )
                            .header(header::CONTENT_TYPE, "audio/mp4")
                            .body(body)
                            .unwrap()
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_base = format!("http://{}/audio", listener.local_addr().unwrap());
        let upstream_server =
            tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });
        let dir = range_stress_dir("multi-track-http");
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(45))
            .build()
            .unwrap();
        let mut state = test_app_state(client.clone(), dir.clone());
        Arc::get_mut(&mut state)
            .unwrap()
            .fixture_audio_resolver_attempts = Some(AtomicU64::new(0));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1/audio", listener.local_addr().unwrap());
        let app = Router::new()
            .route("/v1/audio/{remote_id}", get(serve_audio))
            .with_state(state.clone())
            .layer(axum::middleware::from_fn_with_state(
                state.clone(),
                restrict_consumer,
            ));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut active = Vec::new();
        for id in 0..AUDIO_TRACK_CACHE_CAP {
            // Drop the seed reference before sending the request: the actual
            // HTTP response (not the test) now holds the active track Arc.
            drop(
                seed_named_range_stress_track(
                    &state,
                    &format!("track-{id}"),
                    format!("{upstream_base}/{id}"),
                    total,
                )
                .await,
            );
            active.push(Some(
                open_pending(&client, &base, id, &gates[id], total).await,
            ));
        }
        {
            let map = state.audio_tracks.lock().unwrap();
            assert_eq!(map.len(), AUDIO_TRACK_CACHE_CAP);
            assert!(map
                .values()
                .all(|entry| Arc::strong_count(&entry.track) > 1));
        }
        let ninth = AUDIO_TRACK_CACHE_CAP;
        assert_saturated(&client, &base, ninth).await;

        // A normal EOF releases the track Arc and allows a new admission.
        gates[0].release.notify_one();
        let tail = tokio::time::timeout(WAIT, active[0].take().unwrap().bytes())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&tail[..], &[0u8; TAIL]);
        tokio::time::timeout(WAIT, gates[0].stopped.notified())
            .await
            .unwrap();
        wait_idle(&state, 0).await;
        drop(
            seed_named_range_stress_track(
                &state,
                &format!("track-{ninth}"),
                format!("{upstream_base}/{ninth}"),
                total,
            )
            .await,
        );
        let ninth_response = open_pending(&client, &base, ninth, &gates[ninth], total).await;
        assert!(!state.audio_tracks.lock().unwrap().contains_key("track-0"));

        // Saturate again; then abruptly close a pending HTTP body. The
        // upstream tail never gets a release permit, so Drop proves cancel.
        let tenth = ninth + 1;
        assert_saturated(&client, &base, tenth).await;
        drop(active[1].take());
        tokio::time::timeout(WAIT, gates[1].stopped.notified())
            .await
            .unwrap();
        wait_idle(&state, 1).await;
        drop(
            seed_named_range_stress_track(
                &state,
                &format!("track-{tenth}"),
                format!("{upstream_base}/{tenth}"),
                total,
            )
            .await,
        );
        gates[tenth].release.notify_one();
        let recovered = client
            .get(format!("{base}/track-{tenth}"))
            .bearer_auth("test-token")
            .send()
            .await
            .unwrap();
        assert_eq!(recovered.status(), StatusCode::OK);
        let recovered = tokio::time::timeout(WAIT, recovered.bytes())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(recovered.len() as u64, total);
        assert!(recovered.iter().all(|byte| *byte == tenth as u8));
        tokio::time::timeout(WAIT, gates[tenth].stopped.notified())
            .await
            .unwrap();
        wait_idle(&state, tenth).await;
        assert!(!state.audio_tracks.lock().unwrap().contains_key("track-1"));

        for (id, response) in active.into_iter().enumerate().skip(2) {
            drop(response);
            tokio::time::timeout(WAIT, gates[id].stopped.notified())
                .await
                .unwrap();
            wait_idle(&state, id).await;
        }
        drop(ninth_response);
        tokio::time::timeout(WAIT, gates[ninth].stopped.notified())
            .await
            .unwrap();
        wait_idle(&state, ninth).await;
        {
            let map = state.audio_tracks.lock().unwrap();
            assert_eq!(map.len(), AUDIO_TRACK_CACHE_CAP);
            for entry in map.values() {
                assert_eq!(Arc::strong_count(&entry.track), 1);
                assert_eq!(
                    entry.track.range_slots.available_permits(),
                    AUDIO_RANGE_CONCURRENCY
                );
                assert!(entry.track.prefix_fill.try_lock().is_ok());
            }
        }
        assert_eq!(
            state
                .fixture_audio_resolver_attempts
                .as_ref()
                .unwrap()
                .load(Ordering::SeqCst),
            0
        );
        server.abort();
        upstream_server.abort();
        let _ = server.await;
        let _ = upstream_server.await;
        drop(state);
        let _ = std::fs::remove_dir_all(dir);
    }

    async fn start_warmup_fixture(state: Arc<AppState>) -> (String, tokio::task::JoinHandle<()>) {
        let app = Router::new()
            .route("/v1/streams/warmup", post(warmup_stream))
            .route("/v1/audio/{remote_id}", get(serve_audio))
            .with_state(state.clone())
            .layer(axum::middleware::from_fn_with_state(
                state,
                restrict_consumer,
            ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (base, server)
    }

    fn warmup_contract_case(name: &str) -> Value {
        let fixture: Value =
            serde_json::from_str(include_str!("../fixtures/bridge-v1-contract.json")).unwrap();
        assert_eq!(fixture["streamWarmup"]["method"], "POST");
        assert_eq!(fixture["streamWarmup"]["path"], "/v1/streams/warmup");
        assert_eq!(fixture["streamWarmup"]["maxWarmedBytes"], AUDIO_CHUNK_BYTES);
        fixture["streamWarmup"]["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|case| case["name"] == name)
            .unwrap()
            .clone()
    }

    async fn assert_warmup_contract(response: reqwest::Response, case: &Value) {
        assert_eq!(
            u64::from(response.status().as_u16()),
            case["status"].as_u64().unwrap()
        );
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            case["headers"]["content-type"].as_str().unwrap()
        );
        assert_eq!(
            response
                .headers()
                .get(header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok()),
            case["headers"]["retry-after"].as_str()
        );
        assert_eq!(response.json::<Value>().await.unwrap(), case["body"]);
    }

    #[tokio::test]
    async fn warmup_is_explicit_scoped_and_reuses_validated_prefix_on_playback() {
        let total = AUDIO_CHUNK_BYTES as usize + 8;
        let data = Arc::new(
            (0..total)
                .map(|index| (index % 251) as u8)
                .collect::<Vec<_>>(),
        );
        let (url, hits) = spawn_range_server(data.clone(), None).await;
        let dir = range_stress_dir("warm-hit");
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap();
        let mut state = test_app_state(client.clone(), dir.clone());
        Arc::get_mut(&mut state)
            .unwrap()
            .fixture_audio_resolver_attempts = Some(AtomicU64::new(0));
        *state.consumer_token.lock().unwrap() = Some("matching-only".into());
        drop(seed_named_range_stress_track(&state, "warm-target", url.clone(), total as u64).await);
        let (base, server) = start_warmup_fixture(state.clone()).await;
        let endpoint = format!("{base}/v1/streams/warmup");
        let unauthorized = warmup_contract_case("unauthorized");
        let response = client
            .post(&endpoint)
            .json(&unauthorized["request"])
            .send()
            .await
            .unwrap();
        assert_warmup_contract(response, &unauthorized).await;
        let invalid = warmup_contract_case("invalid-id");
        let response = client
            .post(&endpoint)
            .bearer_auth("test-token")
            .json(&invalid["request"])
            .send()
            .await
            .unwrap();
        assert_warmup_contract(response, &invalid).await;
        let restricted_case = warmup_contract_case("restricted");
        let restricted = client
            .post(&endpoint)
            .bearer_auth("matching-only")
            .json(&restricted_case["request"])
            .send()
            .await
            .unwrap();
        assert_warmup_contract(restricted, &restricted_case).await;
        assert_eq!(hits.load(Ordering::Relaxed), 0);
        for _ in 0..2 {
            let case = warmup_contract_case("warm-prefix");
            let response = client
                .post(&endpoint)
                .bearer_auth("test-token")
                .json(&case["request"])
                .send()
                .await
                .unwrap();
            assert_warmup_contract(response, &case).await;
            assert_eq!(hits.load(Ordering::Relaxed), 1);
        }
        let first = client
            .get(format!("{base}/v1/audio/warm-target"))
            .bearer_auth("test-token")
            .header(header::RANGE, "bytes=0-1023")
            .send()
            .await
            .unwrap();
        assert_eq!(first.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(&first.bytes().await.unwrap()[..], &data[..1024]);
        assert_eq!(hits.load(Ordering::Relaxed), 1);

        // Existing complete disk media does not require any remote warmup.
        std::fs::create_dir_all(dir.join("media")).unwrap();
        std::fs::write(dir.join("media").join("local.low.m4a"), [1u8, 2, 3]).unwrap();
        let disk_case = warmup_contract_case("disk-complete");
        let local = client
            .post(&endpoint)
            .bearer_auth("test-token")
            .json(&disk_case["request"])
            .send()
            .await
            .unwrap();
        assert_warmup_contract(local, &disk_case).await;
        assert!(!state.audio_tracks.lock().unwrap().contains_key("local"));
        // A zero-size announced stream is an error rather than a zero-byte
        // success (and no media request can be generated for its invalid range).
        drop(seed_named_range_stress_track(&state, "zero-stream", url, 0).await);
        let zero_case = warmup_contract_case("zero-size");
        let zero = client
            .post(&endpoint)
            .bearer_auth("test-token")
            .json(&zero_case["request"])
            .send()
            .await
            .unwrap();
        assert_warmup_contract(zero, &zero_case).await;
        assert_eq!(hits.load(Ordering::Relaxed), 1);
        assert_eq!(state.audio_warmup_slot.available_permits(), 1);
        assert_eq!(
            state
                .fixture_audio_resolver_attempts
                .as_ref()
                .unwrap()
                .load(Ordering::SeqCst),
            0
        );
        server.abort();
        let _ = server.await;
        drop(state);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn warmup_reserves_a_foreground_slot_and_never_evicts_live_tracks() {
        let dir = range_stress_dir("warm-saturation");
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap();
        let mut state = test_app_state(client.clone(), dir.clone());
        Arc::get_mut(&mut state)
            .unwrap()
            .fixture_audio_resolver_attempts = Some(AtomicU64::new(0));
        let live: Vec<_> = (0..AUDIO_TRACK_CACHE_CAP - 1)
            .map(|id| audio_track_for(&state, &format!("foreground-{id}")).unwrap())
            .collect();
        let (base, server) = start_warmup_fixture(state.clone()).await;
        let saturated_case = warmup_contract_case("saturated");
        for id in ["foreground-0", "warm-new"] {
            let denied = client
                .post(format!("{base}/v1/streams/warmup"))
                .bearer_auth("test-token")
                .json(&json!({"remoteId":id}))
                .send()
                .await
                .unwrap();
            assert_warmup_contract(denied, &saturated_case).await;
        }
        assert!(!state.audio_tracks.lock().unwrap().contains_key("warm-new"));
        let foreground = audio_track_for(&state, "eighth-foreground").unwrap();
        assert_eq!(
            state.audio_tracks.lock().unwrap().len(),
            AUDIO_TRACK_CACHE_CAP
        );
        let denied = client
            .post(format!("{base}/v1/streams/warmup"))
            .bearer_auth("test-token")
            .json(&json!({"remoteId":"ninth-warm"}))
            .send()
            .await
            .unwrap();
        assert_eq!(denied.status(), StatusCode::SERVICE_UNAVAILABLE);
        {
            let map = state.audio_tracks.lock().unwrap();
            for (id, track) in live.iter().enumerate() {
                assert!(Arc::ptr_eq(&map[&format!("foreground-{id}")].track, track));
            }
            assert!(Arc::ptr_eq(&map["eighth-foreground"].track, &foreground));
            assert!(!map.contains_key("ninth-warm"));
        }
        assert_eq!(state.audio_warmup_slot.available_permits(), 1);
        assert_eq!(
            state
                .fixture_audio_resolver_attempts
                .as_ref()
                .unwrap()
                .load(Ordering::SeqCst),
            0
        );
        server.abort();
        let _ = server.await;
        drop((live, foreground, state));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn warmup_http_cancel_releases_slot_and_does_not_cache_partial_bytes() {
        #[derive(Default)]
        struct Gate {
            started: tokio::sync::Notify,
            release: tokio::sync::Notify,
            dropped: tokio::sync::Notify,
        }
        struct NotifyOnDrop(Arc<Gate>);
        impl Drop for NotifyOnDrop {
            fn drop(&mut self) {
                self.0.dropped.notify_one();
            }
        }
        let total = 256u64;
        let gate = Arc::new(Gate::default());
        let app = Router::new().route(
            "/audio",
            get({
                let gate = gate.clone();
                move || {
                    let gate = gate.clone();
                    async move {
                        let partial = stream::iter([Ok::<_, std::io::Error>(Bytes::from(vec![
                                37u8;
                                total
                                    as usize
                                    / 2
                            ]))]);
                        let tail = stream::once(async move {
                            let _notify = NotifyOnDrop(gate.clone());
                            gate.started.notify_one();
                            gate.release.notified().await;
                            Ok::<_, std::io::Error>(Bytes::from(vec![37u8; total as usize / 2]))
                        });
                        let body = Body::from_stream(partial.chain(tail));
                        Response::builder()
                            .status(StatusCode::PARTIAL_CONTENT)
                            .header(
                                header::CONTENT_RANGE,
                                format!("bytes 0-{}/{total}", total - 1),
                            )
                            .header(header::CONTENT_TYPE, "audio/mp4")
                            .body(body)
                            .unwrap()
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/audio", listener.local_addr().unwrap());
        let upstream_server =
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let dir = range_stress_dir("warm-cancel");
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap();
        let mut state = test_app_state(client.clone(), dir.clone());
        Arc::get_mut(&mut state)
            .unwrap()
            .fixture_audio_resolver_attempts = Some(AtomicU64::new(0));
        drop(seed_named_range_stress_track(&state, "warm-cancel", url, total).await);
        let (base, server) = start_warmup_fixture(state.clone()).await;
        let addr = base.strip_prefix("http://").unwrap();
        let mut socket = tokio::net::TcpStream::connect(addr).await.unwrap();
        let json = r#"{"remoteId":"warm-cancel"}"#;
        let request = format!(
            "POST /v1/streams/warmup HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer test-token\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{json}",
            json.len()
        );
        tokio::io::AsyncWriteExt::write_all(&mut socket, request.as_bytes())
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), gate.started.notified())
            .await
            .unwrap();
        let concurrent = client
            .post(format!("{base}/v1/streams/warmup"))
            .bearer_auth("test-token")
            .json(&json!({"remoteId":"another-target"}))
            .send()
            .await
            .unwrap();
        assert_eq!(concurrent.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(concurrent.headers()[header::RETRY_AFTER], "1");
        drop(socket);
        tokio::time::timeout(Duration::from_secs(3), gate.dropped.notified())
            .await
            .unwrap();
        let permit =
            tokio::time::timeout(Duration::from_secs(3), state.audio_warmup_slot.acquire())
                .await
                .unwrap()
                .unwrap();
        // No incomplete prefix or held range/prefix locks remain.
        {
            let map = state.audio_tracks.lock().unwrap();
            let track = &map["warm-cancel"].track;
            assert_eq!(Arc::strong_count(track), 1);
            assert!(track.cache.try_lock().unwrap().bytes.is_empty());
            assert_eq!(
                track.range_slots.available_permits(),
                AUDIO_RANGE_CONCURRENCY
            );
            assert!(track.prefix_fill.try_lock().is_ok());
            assert!(!map.contains_key("another-target"));
        }
        drop(permit);
        gate.release.notify_one();
        let retried = client
            .post(format!("{base}/v1/streams/warmup"))
            .bearer_auth("test-token")
            .json(&json!({"remoteId":"warm-cancel"}))
            .send()
            .await
            .unwrap();
        assert_eq!(retried.status(), StatusCode::OK);
        assert_eq!(retried.json::<Value>().await.unwrap()["warmedBytes"], total);
        tokio::time::timeout(Duration::from_secs(3), gate.dropped.notified())
            .await
            .unwrap();
        assert_eq!(
            state
                .fixture_audio_resolver_attempts
                .as_ref()
                .unwrap()
                .load(Ordering::SeqCst),
            0
        );
        server.abort();
        upstream_server.abort();
        let _ = server.await;
        let _ = upstream_server.await;
        drop(state);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn warmup_preserves_stale_and_rate_limited_errors_without_polling() {
        let hits = Arc::new(AtomicU64::new(0));
        let app = Router::new().route(
            "/audio",
            get({
                let hits = hits.clone();
                move || {
                    let hits = hits.clone();
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        Response::builder()
                            .status(StatusCode::TOO_MANY_REQUESTS)
                            .header(header::RETRY_AFTER, "30")
                            .body(Body::empty())
                            .unwrap()
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/audio", listener.local_addr().unwrap());
        let upstream_server =
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let (stale_url, stale_hits) = spawn_range_server(Arc::new(vec![0u8; 256]), Some(0)).await;
        let dir = range_stress_dir("warm-typed-errors");
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap();
        let mut state = test_app_state(client.clone(), dir.clone());
        Arc::get_mut(&mut state)
            .unwrap()
            .fixture_audio_resolver_attempts = Some(AtomicU64::new(0));
        drop(seed_named_range_stress_track(&state, "rate-limited", url, 256).await);
        drop(seed_named_range_stress_track(&state, "stale-stream", stale_url, 256).await);
        let (base, server) = start_warmup_fixture(state.clone()).await;
        let endpoint = format!("{base}/v1/streams/warmup");
        let rate_case = warmup_contract_case("rate-limited");
        for _ in 0..2 {
            let rate = client
                .post(&endpoint)
                .bearer_auth("test-token")
                .json(&rate_case["request"])
                .send()
                .await
                .unwrap();
            assert_eq!(
                u64::from(rate.status().as_u16()),
                rate_case["status"].as_u64().unwrap()
            );
            assert_eq!(
                rate.headers()[header::CONTENT_TYPE],
                rate_case["headers"]["content-type"].as_str().unwrap()
            );
            let retry_seconds = rate.headers()[header::RETRY_AFTER]
                .to_str()
                .unwrap()
                .parse::<u64>()
                .unwrap();
            let json: Value = rate.json().await.unwrap();
            assert_eq!(json["code"], rate_case["body"]["code"]);
            assert_eq!(json["error"], rate_case["body"]["error"]);
            let retry_ms = json["retryAfterMs"].as_u64().unwrap();
            assert!(
                (1..=rate_case["body"]["retryAfterMs"].as_u64().unwrap() + 1).contains(&retry_ms)
            );
            assert_eq!(retry_seconds, retry_ms.div_ceil(1000));
        }
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        assert_eq!(
            state
                .fixture_audio_resolver_attempts
                .as_ref()
                .unwrap()
                .load(Ordering::SeqCst),
            0
        );
        let stale_case = warmup_contract_case("stale-stream");
        let stale = client
            .post(&endpoint)
            .bearer_auth("test-token")
            .json(&stale_case["request"])
            .send()
            .await
            .unwrap();
        assert_warmup_contract(stale, &stale_case).await;
        assert_eq!(stale_hits.load(Ordering::Relaxed), 1);
        // The stale URL legitimately triggers one renewal attempt, blocked by
        // this fixture's guard before any real provider call.
        assert_eq!(
            state
                .fixture_audio_resolver_attempts
                .as_ref()
                .unwrap()
                .load(Ordering::SeqCst),
            1
        );
        let track = audio_track_for(&state, "stale-stream").unwrap();
        assert!(!track.primary.read().await.as_ref().unwrap().is_valid());
        assert!(track.cache.lock().await.bytes.is_empty());
        assert_eq!(state.audio_warmup_slot.available_permits(), 1);
        server.abort();
        upstream_server.abort();
        let _ = server.await;
        let _ = upstream_server.await;
        drop((track, state));
        let _ = std::fs::remove_dir_all(dir);
    }
}
