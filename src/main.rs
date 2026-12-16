//! External YouTube Music sidecar for Ciacco v5 (HTTP plugin runtime).

use std::collections::HashMap;
use std::future::Future;
use std::io::SeekFrom;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use rustypipe::client::{ClientType, RustyPipe};
use rustypipe::model::paginator::{ContinuationEndpoint, Paginator};
use rustypipe::model::traits::FromYtItem;
use rustypipe::model::{
    AlbumItem, ArtistItem, AudioFormat, MusicAlbum, MusicArtist, MusicItem, MusicPlaylist,
    MusicPlaylistItem, Thumbnail, TrackItem, VideoItem, VideoPlayer,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_util::io::ReaderStream;

const VERSION: &str = env!("CARGO_PKG_VERSION");
const PLUGIN_ID: &str = "ytm-bridge";
const MANIFEST_ORIGIN: &str = "http://127.0.0.1:47910";
const MAX_SEARCH_QUERY_CHARS: usize = 256;
const MAX_PAGE: u32 = 50;
const MAX_PLAYLIST_PAGES: usize = 200;
const PLAYLIST_TIME_BUDGET: Duration = Duration::from_secs(10);
const RANGE_PROBE_OFFSET: u64 = 2 * 1024 * 1024;
const RANGE_PROBE_BYTES: u64 = 256;
const STREAM_CACHE_CAP: usize = 256;
const PAGE_CACHE_CAP: usize = 256;
const PAGE_CACHE_TTL: Duration = Duration::from_secs(15 * 60);

struct AppState {
    rp: RustyPipe,
    bearer_token: String,
    has_session: bool,
    has_cookie: bool,
    yt_dlp_bin: Option<PathBuf>,
    http: reqwest::Client,
    cache_dir: PathBuf,
    bind_addr: SocketAddr,
    stream_cache: Mutex<HashMap<String, CachedStream>>,
    page_cache: Mutex<HashMap<String, PageChain>>,
    id_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
}

#[derive(Clone)]
struct CachedStream {
    resolved: ResolvedStream,
    expires_unix: u64,
}

#[derive(Clone)]
struct PageCursor {
    ctoken: String,
    endpoint: ContinuationEndpoint,
    visitor_data: Option<String>,
    authenticated: bool,
}

struct PageChain {
    /// `cursors[i]` fetches page `i + 1`; `None` means the chain is exhausted.
    cursors: Vec<Option<PageCursor>>,
    updated: Instant,
}

struct ApiError {
    status: StatusCode,
    message: String,
}

impl ApiError {
    fn bad_request(msg: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: msg.into(),
        }
    }

    fn unauthorized(msg: impl Into<String>) -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            message: msg.into(),
        }
    }

    fn not_found(msg: impl Into<String>) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            message: msg.into(),
        }
    }

    fn bad_gateway(msg: impl std::fmt::Display) -> Self {
        Self {
            status: StatusCode::BAD_GATEWAY,
            message: msg.to_string(),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.status, Json(json!({ "error": self.message }))).into_response()
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PluginTrack {
    remote_id: String,
    title: String,
    artists: Vec<String>,
    album: String,
    duration_ms: u64,
    artwork_url: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PluginAlbum {
    remote_id: String,
    title: String,
    artists: Vec<String>,
    year: Option<u32>,
    artwork_url: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PluginPlaylist {
    remote_id: String,
    title: String,
    track_count: Option<u32>,
    artwork_url: Option<String>,
}

/// Extension item used by `kind=artist|main` and `/v1/artists/{id}`.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PluginArtist {
    remote_id: String,
    name: String,
    artwork_url: Option<String>,
    subscriber_count: Option<u64>,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
enum PluginSearchItem {
    Track(PluginTrack),
    Album(PluginAlbum),
    Playlist(PluginPlaylist),
    Artist(PluginArtist),
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PluginSearchResult {
    items: Vec<PluginSearchItem>,
    next_page: Option<u32>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PluginHomeShelf {
    id: String,
    title: String,
    subtitle: String,
    items: Vec<PluginSearchItem>,
}

#[derive(Serialize)]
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
}

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn bearer_authorized(expected: &str, headers: &HeaderMap) -> bool {
    if expected.is_empty() {
        return false;
    }
    let Some(raw) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let Some((scheme, rest)) = raw.split_once(' ') else {
        return false;
    };
    scheme.eq_ignore_ascii_case("Bearer")
        && constant_time_eq(rest.trim().as_bytes(), expected.as_bytes())
}

fn check_auth(state: &AppState, headers: &HeaderMap) -> Result<(), ApiError> {
    if bearer_authorized(&state.bearer_token, headers) {
        Ok(())
    } else {
        Err(ApiError::unauthorized("Invalid or missing bearer token"))
    }
}

fn best_thumb(thumbs: &[Thumbnail]) -> Option<String> {
    thumbs
        .iter()
        .max_by_key(|t| u64::from(t.width) * u64::from(t.height))
        .map(|t| t.url.clone())
        .filter(|url| !url.is_empty())
}

fn map_track(track: &TrackItem, fallback_album: &str) -> PluginTrack {
    let album = track
        .album
        .as_ref()
        .map(|a| a.name.clone())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| fallback_album.to_string());
    PluginTrack {
        remote_id: track.id.clone(),
        title: track.name.clone(),
        artists: track.artists.iter().map(|a| a.name.clone()).collect(),
        album,
        duration_ms: u64::from(track.duration.unwrap_or(0)) * 1000,
        artwork_url: best_thumb(&track.cover),
    }
}

fn map_video(video: &VideoItem) -> PluginTrack {
    PluginTrack {
        remote_id: video.id.clone(),
        title: video.name.clone(),
        artists: video
            .channel
            .as_ref()
            .map(|channel| channel.name.clone())
            .filter(|name| !name.is_empty())
            .into_iter()
            .collect(),
        album: String::new(),
        duration_ms: u64::from(video.duration.unwrap_or(0)) * 1000,
        artwork_url: best_thumb(&video.thumbnail),
    }
}

fn map_album(album: &AlbumItem) -> PluginAlbum {
    PluginAlbum {
        remote_id: album.id.clone(),
        title: album.name.clone(),
        artists: album.artists.iter().map(|a| a.name.clone()).collect(),
        year: album.year.map(u32::from),
        artwork_url: best_thumb(&album.cover),
    }
}

fn map_playlist(pl: &MusicPlaylistItem) -> PluginPlaylist {
    PluginPlaylist {
        remote_id: pl.id.clone(),
        title: pl.name.clone(),
        track_count: pl.track_count.and_then(|n| u32::try_from(n).ok()),
        artwork_url: best_thumb(&pl.thumbnail),
    }
}

fn map_artist_item(artist: &ArtistItem) -> PluginArtist {
    PluginArtist {
        remote_id: artist.id.clone(),
        name: artist.name.clone(),
        artwork_url: best_thumb(&artist.avatar),
        subscriber_count: artist.subscriber_count,
    }
}

fn map_music_item(item: &MusicItem) -> Option<PluginSearchItem> {
    match item {
        MusicItem::Track(track) => Some(PluginSearchItem::Track(map_track(track, ""))),
        MusicItem::Album(album) => Some(PluginSearchItem::Album(map_album(album))),
        MusicItem::Playlist(pl) => Some(PluginSearchItem::Playlist(map_playlist(pl))),
        MusicItem::Artist(artist) => Some(PluginSearchItem::Artist(map_artist_item(artist))),
        _ => None,
    }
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

fn url_scheme_ok(url: &str) -> bool {
    url.starts_with("https://") || url.starts_with("http://")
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
    paginator.ctoken.as_ref().map(|ctoken| PageCursor {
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
        query
    };
    query
        .continuation(
            cursor.ctoken.as_str(),
            cursor.endpoint,
            cursor.visitor_data.as_deref(),
        )
        .await
}

fn store_chain(state: &AppState, key: String, cursors: Vec<Option<PageCursor>>) {
    let mut cache = state.page_cache.lock().unwrap();
    if cache.len() >= PAGE_CACHE_CAP && !cache.contains_key(&key) {
        cache.clear();
    }
    cache.insert(
        key,
        PageChain {
            cursors,
            updated: Instant::now(),
        },
    );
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
    Fut: Future<Output = Result<Paginator<T>, String>> + Send,
{
    if page > MAX_PAGE {
        return Ok((Vec::new(), None));
    }

    if page > 0 {
        let existing = {
            let mut cache = state.page_cache.lock().unwrap();
            let now = Instant::now();
            cache.retain(|_, c| now.duration_since(c.updated) <= PAGE_CACHE_TTL);
            cache
                .get(&key)
                .and_then(|chain| chain.cursors.get((page - 1) as usize).cloned())
        };
        if let Some(cursor_opt) = existing {
            let Some(cursor) = cursor_opt else {
                return Ok((Vec::new(), None));
            };
            let next = match fetch_continuation::<T>(&state.rp, &cursor).await {
                Ok(next) => next,
                Err(err) => {
                    state.page_cache.lock().unwrap().remove(&key);
                    return Err(ApiError::bad_gateway(err));
                }
            };
            let next_cursor = cursor_from_paginator(&next, authenticated);
            let has_more = next_cursor.is_some();
            {
                let mut cache = state.page_cache.lock().unwrap();
                let entry = cache.entry(key).or_insert_with(|| PageChain {
                    cursors: Vec::new(),
                    updated: Instant::now(),
                });
                if entry.cursors.len() == page as usize {
                    entry.cursors.push(next_cursor);
                } else if entry.cursors.len() > page as usize {
                    entry.cursors[page as usize] = next_cursor;
                }
                entry.updated = Instant::now();
            }
            return Ok((next.items, if has_more { Some(page + 1) } else { None }));
        }
    }

    // Page 0, or a cache miss: start from the first page and walk to `page`.
    let first = initial().await.map_err(ApiError::bad_gateway)?;
    let first_cursor = cursor_from_paginator(&first, authenticated);
    let mut cursors: Vec<Option<PageCursor>> = vec![first_cursor.clone()];
    if page == 0 {
        let has_more = first_cursor.is_some();
        store_chain(state, key, cursors);
        return Ok((first.items, if has_more { Some(1) } else { None }));
    }

    let mut items = Vec::new();
    let mut cursor = first_cursor;
    for current_page in 1..=page {
        let Some(cur) = cursor.clone() else {
            cursors.push(None);
            store_chain(state, key, cursors);
            return Ok((Vec::new(), None));
        };
        let next = fetch_continuation::<T>(&state.rp, &cur)
            .await
            .map_err(ApiError::bad_gateway)?;
        let next_cursor = cursor_from_paginator(&next, authenticated);
        cursors.push(next_cursor.clone());
        items = next.items;
        cursor = next_cursor;
        if cursor.is_none() && current_page < page {
            store_chain(state, key, cursors);
            return Ok((Vec::new(), None));
        }
    }
    let has_more = cursor.is_some();
    store_chain(state, key, cursors);
    Ok((items, if has_more { Some(page + 1) } else { None }))
}

async fn music_playlist_with_session(
    state: &AppState,
    id: &str,
) -> Result<(MusicPlaylist, bool), ApiError> {
    if state.has_session {
        if let Ok(playlist) = state.rp.query().authenticated().music_playlist(id).await {
            return Ok((playlist, true));
        }
    }
    state
        .rp
        .query()
        .music_playlist(id)
        .await
        .map(|p| (p, false))
        .map_err(ApiError::bad_gateway)
}

async fn music_album_with_session(state: &AppState, id: &str) -> Result<MusicAlbum, ApiError> {
    if state.has_session {
        if let Ok(album) = state.rp.query().authenticated().music_album(id).await {
            return Ok(album);
        }
    }
    state
        .rp
        .query()
        .music_album(id)
        .await
        .map_err(ApiError::bad_gateway)
}

async fn music_artist_with_session(state: &AppState, id: &str) -> Result<MusicArtist, ApiError> {
    if state.has_session {
        if let Ok(artist) = state
            .rp
            .query()
            .authenticated()
            .music_artist(id, true)
            .await
        {
            return Ok(artist);
        }
    }
    state
        .rp
        .query()
        .music_artist(id, true)
        .await
        .map_err(ApiError::bad_gateway)
}

async fn health(State(state): State<Arc<AppState>>) -> Json<Value> {
    Json(json!({
        "ok": true,
        "status": "ok",
        "service": "ciacco-ytm-bridge",
        "version": VERSION,
        "authRequired": true,
        "serviceRunning": true,
        "ytDlp": state.yt_dlp_bin.is_some(),
    }))
}

async fn home(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<Json<PluginHomeFeed>, ApiError> {
    check_auth(&state, &headers)?;
    let rp = state.rp.clone();
    let (charts_query, albums_query, videos_query) = (rp.query(), rp.query(), rp.query());
    let (charts, new_albums, new_videos) = tokio::join!(
        charts_query.music_charts(None),
        albums_query.music_new_albums(),
        videos_query.music_new_videos(),
    );
    let mut shelves = Vec::new();
    let mut first_error: Option<String> = None;

    match charts {
        Ok(charts) => {
            if !charts.top_tracks.is_empty() {
                shelves.push(PluginHomeShelf {
                    id: "charts-top".into(),
                    title: "Éxitos ahora".into(),
                    subtitle: "Lo más escuchado en YouTube Music".into(),
                    items: charts
                        .top_tracks
                        .iter()
                        .take(12)
                        .map(|t| PluginSearchItem::Track(map_track(t, "")))
                        .collect(),
                });
            }
            if !charts.trending_tracks.is_empty() {
                shelves.push(PluginHomeShelf {
                    id: "charts-trending".into(),
                    title: "Tendencias".into(),
                    subtitle: "Lo que está sonando esta semana".into(),
                    items: charts
                        .trending_tracks
                        .iter()
                        .take(12)
                        .map(|t| PluginSearchItem::Track(map_track(t, "")))
                        .collect(),
                });
            }
            if !charts.artists.is_empty() {
                shelves.push(PluginHomeShelf {
                    id: "charts-artists".into(),
                    title: "Artistas destacados".into(),
                    subtitle: "Los más escuchados del momento".into(),
                    items: charts
                        .artists
                        .iter()
                        .take(12)
                        .map(|a| PluginSearchItem::Artist(map_artist_item(a)))
                        .collect(),
                });
            }
            if !charts.playlists.is_empty() {
                shelves.push(PluginHomeShelf {
                    id: "charts-playlists".into(),
                    title: "Mezclas por género".into(),
                    subtitle: "Selecciones de YouTube Music".into(),
                    items: charts
                        .playlists
                        .iter()
                        .take(12)
                        .map(|p| PluginSearchItem::Playlist(map_playlist(p)))
                        .collect(),
                });
            }
        }
        Err(err) => first_error = Some(err.to_string()),
    }

    match new_albums {
        Ok(albums) if !albums.is_empty() => shelves.push(PluginHomeShelf {
            id: "new-albums".into(),
            title: "Nuevos álbumes".into(),
            subtitle: "Lanzamientos recientes".into(),
            items: albums
                .iter()
                .take(12)
                .map(|a| PluginSearchItem::Album(map_album(a)))
                .collect(),
        }),
        Ok(_) => {}
        Err(err) => {
            first_error.get_or_insert(err.to_string());
        }
    };

    match new_videos {
        Ok(videos) if !videos.is_empty() => shelves.push(PluginHomeShelf {
            id: "new-videos".into(),
            title: "Nuevos videos".into(),
            subtitle: "Estrenos musicales".into(),
            items: videos
                .iter()
                .take(12)
                .map(|t| PluginSearchItem::Track(map_track(t, "")))
                .collect(),
        }),
        Ok(_) => {}
        Err(err) => {
            first_error.get_or_insert(err.to_string());
        }
    }

    if state.has_cookie {
        let artists_query = rp.query().authenticated();
        let feed_query = rp.query().authenticated();
        let (saved_artists, subscription_feed) = tokio::join!(
            artists_query.music_saved_artists(),
            feed_query.subscription_feed(),
        );
        if let Ok(artists) = saved_artists {
            if !artists.items.is_empty() {
                shelves.push(PluginHomeShelf {
                    id: "user-artists".into(),
                    title: "Tus artistas".into(),
                    subtitle: "Artistas que sigues en YouTube Music".into(),
                    items: artists
                        .items
                        .iter()
                        .take(12)
                        .map(|artist| PluginSearchItem::Artist(map_artist_item(artist)))
                        .collect(),
                });
            }
        }
        if let Ok(feed) = subscription_feed {
            if !feed.items.is_empty() {
                shelves.push(PluginHomeShelf {
                    id: "user-subscriptions".into(),
                    title: "Suscripciones".into(),
                    subtitle: "Novedades de tus canales".into(),
                    items: feed
                        .items
                        .iter()
                        .take(12)
                        .map(|video| PluginSearchItem::Track(map_video(video)))
                        .collect(),
                });
            }
        }
    }

    if shelves.is_empty() {
        if let Some(message) = first_error {
            return Err(ApiError::bad_gateway(message));
        }
    }
    Ok(Json(PluginHomeFeed { shelves }))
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

    let kind = params.kind.trim().to_ascii_lowercase();
    let kind = if kind.is_empty() {
        "track".to_string()
    } else {
        kind
    };
    let page = params.page;

    let (items, next_page) = match kind.as_str() {
        "track" | "tracks" => {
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
                            .map_err(|e| e.to_string())
                    }
                })
                .await?;
            (
                items
                    .iter()
                    .map(|t| PluginSearchItem::Track(map_track(t, "")))
                    .collect(),
                next,
            )
        }
        "video" | "videos" => {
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
                            .map_err(|e| e.to_string())
                    }
                })
                .await?;
            (
                items
                    .iter()
                    .map(|t| PluginSearchItem::Track(map_track(t, "")))
                    .collect(),
                next,
            )
        }
        "album" | "albums" => {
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
                            .map_err(|e| e.to_string())
                    }
                })
                .await?;
            (
                items
                    .iter()
                    .map(|a| PluginSearchItem::Album(map_album(a)))
                    .collect(),
                next,
            )
        }
        "playlist" | "playlists" | "community_playlist" | "community_playlists" => {
            let community = kind.starts_with("community");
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
                            .map_err(|e| e.to_string())
                    }
                })
                .await?;
            (
                items
                    .iter()
                    .map(|p| PluginSearchItem::Playlist(map_playlist(p)))
                    .collect(),
                next,
            )
        }
        "artist" | "artists" => {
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
                            .map_err(|e| e.to_string())
                    }
                })
                .await?;
            (
                items
                    .iter()
                    .map(|a| PluginSearchItem::Artist(map_artist_item(a)))
                    .collect(),
                next,
            )
        }
        "main" | "all" => {
            let key = format!("search:main:{query}");
            let rp = state.rp.clone();
            let qs = query.clone();
            let (items, next) =
                paginated_page::<MusicItem, _, _>(&state, key, page, false, move || {
                    let rp = rp.clone();
                    async move {
                        rp.query()
                            .music_search_main(qs.as_str())
                            .await
                            .map(|res| res.items)
                            .map_err(|e| e.to_string())
                    }
                })
                .await?;
            (items.iter().filter_map(map_music_item).collect(), next)
        }
        other => {
            return Err(ApiError::bad_request(format!(
                "Unsupported search kind '{other}'"
            )));
        }
    };

    Ok(Json(PluginSearchResult { items, next_page }))
}

async fn get_album(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<PluginAlbumDetail>, ApiError> {
    check_auth(&state, &headers)?;
    let id = sanitize_remote_id(&id).ok_or_else(|| ApiError::bad_request("Invalid album id"))?;
    let album = music_album_with_session(&state, id).await?;

    let album_meta = PluginAlbum {
        remote_id: album.id.clone(),
        title: album.name.clone(),
        artists: album.artists.iter().map(|a| a.name.clone()).collect(),
        year: album.year.map(u32::from),
        artwork_url: best_thumb(&album.cover),
    };
    let tracks = album
        .tracks
        .iter()
        .map(|t| map_track(t, &album.name))
        .collect();

    Ok(Json(PluginAlbumDetail {
        album: album_meta,
        tracks,
    }))
}

async fn get_playlist(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<PluginPlaylistDetail>, ApiError> {
    check_auth(&state, &headers)?;
    let id = sanitize_remote_id(&id).ok_or_else(|| ApiError::bad_request("Invalid playlist id"))?;
    let (playlist, used_auth) = music_playlist_with_session(&state, id).await?;

    let playlist_meta = PluginPlaylist {
        remote_id: playlist.id.clone(),
        title: playlist.name.clone(),
        track_count: playlist.track_count.and_then(|n| u32::try_from(n).ok()),
        artwork_url: best_thumb(&playlist.thumbnail),
    };

    let mut tracks = playlist.tracks.items;
    let mut ctoken = playlist.tracks.ctoken;
    let mut visitor = playlist.tracks.visitor_data;
    let endpoint = playlist.tracks.endpoint;
    let started = Instant::now();
    let mut pages = 0usize;
    let mut incomplete = false;
    while let Some(token) = ctoken.take() {
        if pages >= MAX_PLAYLIST_PAGES || started.elapsed() >= PLAYLIST_TIME_BUDGET {
            incomplete = true;
            break;
        }
        let query = state.rp.query();
        let query = if used_auth {
            query.authenticated()
        } else {
            query
        };
        match query
            .continuation::<TrackItem, _>(token.as_str(), endpoint, visitor.as_deref())
            .await
        {
            Ok(page) => {
                tracks.extend(page.items);
                ctoken = page.ctoken;
                if page.visitor_data.is_some() {
                    visitor = page.visitor_data;
                }
                pages += 1;
            }
            Err(err) => {
                eprintln!("playlist continuation failed for {id}: {err}");
                incomplete = true;
                break;
            }
        }
    }

    let playlist_title = playlist_meta.title.clone();
    let mapped = tracks
        .iter()
        .map(|t| map_track(t, &playlist_title))
        .collect();

    Ok(Json(PluginPlaylistDetail {
        playlist: playlist_meta,
        tracks: mapped,
        incomplete,
    }))
}

async fn get_artist(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>, ApiError> {
    check_auth(&state, &headers)?;
    let id = sanitize_remote_id(&id).ok_or_else(|| ApiError::bad_request("Invalid artist id"))?;
    let artist = music_artist_with_session(&state, id).await?;

    let artist_meta = PluginArtist {
        remote_id: artist.id.clone(),
        name: artist.name.clone(),
        artwork_url: best_thumb(&artist.header_image),
        subscriber_count: artist.subscriber_count,
    };
    let tracks: Vec<PluginTrack> = artist.tracks.iter().map(|t| map_track(t, "")).collect();
    let albums: Vec<PluginAlbum> = artist.albums.iter().map(map_album).collect();
    let playlists: Vec<PluginPlaylist> = artist.playlists.iter().map(map_playlist).collect();
    let similar: Vec<PluginArtist> = artist.similar_artists.iter().map(map_artist_item).collect();

    Ok(Json(json!({
        "artist": artist_meta,
        "description": artist.description,
        "tracks": tracks,
        "albums": albums,
        "playlists": playlists,
        "similarArtists": similar,
        "radioId": artist.radio_id,
    })))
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
                        .map_err(|e| e.to_string())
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
                        .map_err(|e| e.to_string())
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
                            .map_err(|e| e.to_string())?;
                        let radio_id = artist
                            .radio_id
                            .ok_or_else(|| "Artist has no radio".to_string())?;
                        rp.query()
                            .music_radio(radio_id.as_str())
                            .await
                            .map_err(|e| e.to_string())
                    }
                })
                .await
                .map_err(|err| {
                    if err.message == "Artist has no radio" {
                        ApiError::not_found(err.message)
                    } else {
                        err
                    }
                })?;
            (tracks, next)
        }
        other => {
            return Err(ApiError::bad_request(format!(
                "Unsupported radio kind '{other}' (expected track, playlist or artist)"
            )));
        }
    };

    Ok(Json(PluginTracksPage {
        tracks: tracks.iter().map(|t| map_track(t, "")).collect(),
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
    let details = query
        .music_details(id)
        .await
        .map_err(ApiError::bad_gateway)?;
    let related_id = details
        .related_id
        .ok_or_else(|| ApiError::not_found("No related content for this track"))?;
    let related = query
        .music_related(related_id.as_str())
        .await
        .map_err(ApiError::bad_gateway)?;
    Ok(Json(json!({
        "tracks": related.tracks.iter().map(|t| map_track(t, "")).collect::<Vec<_>>(),
        "otherVersions": related.other_versions.iter().map(|t| map_track(t, "")).collect::<Vec<_>>(),
        "albums": related.albums.iter().map(map_album).collect::<Vec<_>>(),
        "artists": related.artists.iter().map(map_artist_item).collect::<Vec<_>>(),
        "playlists": related.playlists.iter().map(map_playlist).collect::<Vec<_>>(),
    })))
}

async fn get_lyrics(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>, ApiError> {
    check_auth(&state, &headers)?;
    let id = sanitize_remote_id(&id).ok_or_else(|| ApiError::bad_request("Invalid track id"))?;
    let query = state.rp.query();
    let details = query
        .music_details(id)
        .await
        .map_err(ApiError::bad_gateway)?;
    let lyrics_id = details
        .lyrics_id
        .ok_or_else(|| ApiError::not_found("Track has no lyrics"))?;
    let lyrics = query
        .music_lyrics(lyrics_id.as_str())
        .await
        .map_err(ApiError::bad_gateway)?;
    Ok(Json(json!({
        "body": lyrics.body,
        "footer": lyrics.footer,
    })))
}

async fn user_playlists(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(params): Query<PageParams>,
) -> Result<Json<PluginPlaylistsPage>, ApiError> {
    check_auth(&state, &headers)?;
    if !state.has_cookie {
        return Err(ApiError::unauthorized(
            "YouTube Music cookies required for user playlists. Run: ciacco-ytm-bridge.exe set-cookies <cookies.txt>",
        ));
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
                    .map_err(|e| e.to_string())
            }
        },
    )
    .await?;
    Ok(Json(PluginPlaylistsPage {
        playlists: items.iter().map(map_playlist).collect(),
        next_page,
    }))
}

async fn user_likes(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(params): Query<PageParams>,
) -> Result<Json<PluginTracksPage>, ApiError> {
    check_auth(&state, &headers)?;
    if !state.has_cookie {
        return Err(ApiError::unauthorized(
            "YouTube Music cookies required for liked tracks. Run: ciacco-ytm-bridge.exe set-cookies <cookies.txt>",
        ));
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
                    .map_err(|e| e.to_string())
            }
        },
    )
    .await?;
    Ok(Json(PluginTracksPage {
        tracks: items.iter().map(|t| map_track(t, "")).collect(),
        next_page,
    }))
}

async fn user_subscriptions(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(params): Query<PageParams>,
) -> Result<Json<PluginSubscriptionsPage>, ApiError> {
    check_auth(&state, &headers)?;
    if !state.has_cookie {
        return Err(ApiError::unauthorized(
            "YouTube Music cookies required for subscriptions. Run: ciacco-ytm-bridge.exe set-cookies <cookies.txt>",
        ));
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
                        .map_err(|e| e.to_string())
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
                        .map_err(|e| e.to_string())
                }
            },
        ),
    )?;
    Ok(Json(PluginSubscriptionsPage {
        artists: artists.iter().map(map_artist_item).collect(),
        tracks: tracks.iter().map(map_video).collect(),
        next_page: tracks_next.or(artists_next),
    }))
}

fn cached_stream(state: &AppState, key: &str) -> Option<ResolvedStream> {
    let mut cache = state.stream_cache.lock().unwrap();
    if let Some(entry) = cache.get(key) {
        if entry.expires_unix > now_unix() + 30 {
            return Some(entry.resolved.clone());
        }
        cache.remove(key);
    }
    None
}

fn store_stream(state: &AppState, key: String, resolved: ResolvedStream, expires_unix: u64) {
    let now = now_unix();
    if expires_unix <= now + 60 {
        return;
    }
    let mut cache = state.stream_cache.lock().unwrap();
    if cache.len() >= STREAM_CACHE_CAP && !cache.contains_key(&key) {
        cache.retain(|_, v| v.expires_unix > now);
        if cache.len() >= STREAM_CACHE_CAP {
            cache.clear();
        }
    }
    cache.insert(
        key,
        CachedStream {
            resolved,
            expires_unix,
        },
    );
}

fn media_filename(remote_id: &str, prefer_low: bool) -> String {
    if prefer_low {
        format!("{remote_id}.low.m4a")
    } else {
        format!("{remote_id}.m4a")
    }
}

fn local_media_stream(state: &AppState, filename: &str, prefer_low: bool) -> ResolvedStream {
    let mut headers = HashMap::new();
    headers.insert(
        "Authorization".to_string(),
        format!("Bearer {}", state.bearer_token),
    );
    ResolvedStream {
        url: format!(
            "http://{}/v1/media/{filename}",
            public_host_port(state.bind_addr)
        ),
        headers,
        mime: Some("audio/mp4".to_string()),
        bitrate: Some(if prefer_low { 64 } else { 128 }),
        expires_at: None,
    }
}

fn id_lock(state: &AppState, id: &str) -> Arc<tokio::sync::Mutex<()>> {
    let mut map = state.id_locks.lock().unwrap();
    if map.len() > 256 && !map.contains_key(id) {
        map.clear();
    }
    map.entry(id.to_string())
        .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
        .clone()
}

async fn fetch_ios_player(
    rp: &RustyPipe,
    remote_id: &str,
    has_session: bool,
) -> Result<VideoPlayer, rustypipe::error::Error> {
    let clients = [ClientType::Ios];
    if has_session {
        let query = rp.query().authenticated();
        if let Ok(player) = query.player_from_clients(remote_id, &clients).await {
            return Ok(player);
        }
    }
    rp.query().player_from_clients(remote_id, &clients).await
}

async fn resolve_direct_via_rustypipe(
    state: &AppState,
    remote_id: &str,
    prefer_low: bool,
) -> Result<(ResolvedStream, u64), String> {
    let player = fetch_ios_player(&state.rp, remote_id, state.has_session)
        .await
        .map_err(|e| e.to_string())?;

    let mut candidates: Vec<_> = player
        .audio_streams
        .iter()
        .filter(|s| s.drm_track_type.is_none() && !s.url.is_empty() && url_scheme_ok(&s.url))
        .collect();
    candidates.sort_by(|a, b| {
        let a_m4a = a.format == AudioFormat::M4a;
        let b_m4a = b.format == AudioFormat::M4a;
        match b_m4a.cmp(&a_m4a) {
            std::cmp::Ordering::Equal => {
                if prefer_low {
                    a.bitrate.cmp(&b.bitrate)
                } else {
                    b.bitrate.cmp(&a.bitrate)
                }
            }
            ord => ord,
        }
    });
    let stream = candidates
        .into_iter()
        .next()
        .ok_or_else(|| "No playable non-DRM audio streams found".to_string())?;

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
        .map(ToOwned::to_owned);
    let now = now_unix();
    let valid_until = player.valid_until.unix_timestamp();
    let expires_unix = if valid_until > now as i64 {
        (valid_until as u64).min(now + 6 * 3600)
    } else {
        now + 1800
    };
    let resolved = ResolvedStream {
        url: stream.url.clone(),
        headers,
        mime,
        bitrate: Some(stream.bitrate / 1000),
        expires_at: Some(player.valid_until.to_string()),
    };
    Ok((resolved, expires_unix))
}

async fn resolve_direct_via_yt_dlp(
    yt_dlp_bin: &Path,
    state: &AppState,
    remote_id: &str,
    prefer_low: bool,
) -> Result<(ResolvedStream, u64), String> {
    let format_sel = if prefer_low {
        "worstaudio[ext=m4a][protocol^=http]/bestaudio[ext=m4a][protocol^=http]/bestaudio[ext=m4a]/worstaudio[protocol^=http]/bestaudio/best"
    } else {
        "bestaudio[ext=m4a][protocol^=http]/bestaudio[ext=m4a][protocol^=http]/bestaudio[ext=m4a]/bestaudio/best"
    };
    let mut cmd = tokio::process::Command::new(yt_dlp_bin);
    cmd.args([
        "--extractor-args",
        "youtube:player_client=visionos",
        "--no-playlist",
        "--no-warnings",
        "--no-progress",
        "-f",
        format_sel,
        "-j",
    ]);
    let cookies_path = state.cache_dir.join("cookies.txt");
    if cookies_path.is_file() {
        cmd.arg("--cookies").arg(&cookies_path);
    }
    cmd.arg(format!("https://www.youtube.com/watch?v={remote_id}"));
    hide_console_tokio(&mut cmd);

    let output = cmd
        .output()
        .await
        .map_err(|e| format!("Failed executing yt-dlp: {e}"))?;
    if !output.status.success() {
        return Err(format!("yt-dlp exited with {}", output.status));
    }
    let meta: Value = serde_json::from_slice(&output.stdout)
        .map_err(|e| format!("yt-dlp returned invalid JSON: {e}"))?;
    let url = meta
        .get("url")
        .and_then(Value::as_str)
        .filter(|u| url_scheme_ok(u))
        .ok_or_else(|| "yt-dlp output had no direct stream URL".to_string())?
        .to_string();
    let mut headers = HashMap::new();
    if let Some(obj) = meta.get("http_headers").and_then(Value::as_object) {
        for (key, value) in obj {
            if let Some(val) = value.as_str() {
                if !key.trim().is_empty() && key.len() < 128 && val.len() < 1024 {
                    headers.insert(key.clone(), val.to_string());
                }
            }
        }
    }
    let mime = match meta.get("ext").and_then(Value::as_str).unwrap_or("") {
        "m4a" => Some("audio/mp4".to_string()),
        "webm" => Some("audio/webm".to_string()),
        _ => None,
    };
    let bitrate = meta
        .get("abr")
        .and_then(Value::as_f64)
        .filter(|b| *b > 0.0)
        .map(|b| b.round() as u32);
    let now = now_unix();
    let expires_unix = parse_expire_param(&url)
        .map(|expire| expire.min(now + 6 * 3600))
        .unwrap_or(now + 1800);
    Ok((
        ResolvedStream {
            url,
            headers,
            mime,
            bitrate,
            expires_at: None,
        },
        expires_unix,
    ))
}

async fn resolve_via_yt_dlp_cached(
    yt_dlp_bin: &Path,
    state: &AppState,
    remote_id: &str,
    prefer_low: bool,
) -> Result<ResolvedStream, String> {
    let media_dir = state.cache_dir.join("media");
    tokio::fs::create_dir_all(&media_dir)
        .await
        .map_err(|e| format!("Failed creating media cache dir: {e}"))?;

    let filename = media_filename(remote_id, prefer_low);
    let dest = media_dir.join(&filename);

    let cached_ok = tokio::fs::metadata(&dest)
        .await
        .is_ok_and(|m| m.is_file() && m.len() > 0);
    if !cached_ok {
        let format_sel = if prefer_low {
            "worstaudio[ext=m4a][protocol^=http]/bestaudio[ext=m4a][protocol^=http]/bestaudio[ext=m4a]"
        } else {
            "bestaudio[ext=m4a][protocol^=http]/bestaudio[ext=m4a]"
        };
        let tmp_name = format!("{remote_id}.tmp.{}.m4a", std::process::id());
        let tmp_path = media_dir.join(&tmp_name);
        let _ = tokio::fs::remove_file(&tmp_path).await;

        let mut cmd = tokio::process::Command::new(yt_dlp_bin);
        cmd.args([
            "--extractor-args",
            "youtube:player_client=visionos",
            "--no-playlist",
            "--no-warnings",
            "--no-part",
            "--http-chunk-size",
            "1M",
            "-f",
            format_sel,
        ]);
        let cookies_path = state.cache_dir.join("cookies.txt");
        if cookies_path.is_file() {
            cmd.arg("--cookies").arg(&cookies_path);
        }
        cmd.arg("-o").arg(&tmp_path);
        cmd.arg(format!("https://www.youtube.com/watch?v={remote_id}"));
        hide_console_tokio(&mut cmd);

        let output = cmd
            .output()
            .await
            .map_err(|e| format!("Failed executing yt-dlp: {e}"))?;
        if !output.status.success() {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(format!("yt-dlp exited with {}", output.status));
        }

        let tmp_ok = tokio::fs::metadata(&tmp_path)
            .await
            .is_ok_and(|m| m.is_file() && m.len() > 0);
        if !tmp_ok {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err("yt-dlp finished without writing media output".into());
        }

        if let Err(err) = tokio::fs::rename(&tmp_path, &dest).await {
            if !tokio::fs::metadata(&dest)
                .await
                .is_ok_and(|m| m.is_file() && m.len() > 0)
            {
                let _ = tokio::fs::remove_file(&tmp_path).await;
                return Err(format!("Failed finalizing cached media file: {err}"));
            }
            let _ = tokio::fs::remove_file(&tmp_path).await;
        }
    }

    Ok(local_media_stream(state, &filename, prefer_low))
}

async fn stream_supports_ranges(http: &reqwest::Client, resolved: &ResolvedStream) -> bool {
    let end = RANGE_PROBE_OFFSET + RANGE_PROBE_BYTES - 1;
    let ranged = format!("bytes={RANGE_PROBE_OFFSET}-{end}");
    let mut request = http
        .get(&resolved.url)
        .header(header::RANGE, ranged.as_str());
    for (name, value) in &resolved.headers {
        if let (Ok(name), Ok(value)) = (
            reqwest::header::HeaderName::from_bytes(name.as_bytes()),
            reqwest::header::HeaderValue::from_str(value),
        ) {
            request = request.header(name, value);
        }
    }
    match request.send().await {
        Ok(response) => {
            let expected = format!("bytes {RANGE_PROBE_OFFSET}-");
            let content_range = response
                .headers()
                .get(header::CONTENT_RANGE)
                .and_then(|value| value.to_str().ok())
                .map(str::trim_start);
            let supports = response.status() == StatusCode::PARTIAL_CONTENT
                && content_range.is_some_and(|value| value.starts_with(&expected));
            if !supports {
                eprintln!(
                    "Range probe rejected direct stream (status {})",
                    response.status().as_u16()
                );
            }
            supports
        }
        Err(err) => {
            let reason = if err.is_timeout() {
                "timeout"
            } else {
                "transport error"
            };
            eprintln!("Range probe failed ({reason})");
            false
        }
    }
}

async fn resolve_stream(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<ResolveRequest>,
) -> Result<Json<ResolvedStream>, ApiError> {
    check_auth(&state, &headers)?;
    let remote_id = sanitize_remote_id(&req.remote_id)
        .ok_or_else(|| ApiError::bad_request("Invalid remoteId"))?;
    let prefer_low = req
        .quality
        .as_deref()
        .is_some_and(|q| q.eq_ignore_ascii_case("low"));
    let cache_key = format!("{remote_id}|{}", if prefer_low { "low" } else { "std" });

    if let Some(hit) = cached_stream(&state, &cache_key) {
        return Ok(Json(hit));
    }

    let lock = id_lock(&state, remote_id);
    let _guard = lock.lock().await;
    if let Some(hit) = cached_stream(&state, &cache_key) {
        return Ok(Json(hit));
    }

    let filename = media_filename(remote_id, prefer_low);
    let cached_path = state.cache_dir.join("media").join(&filename);
    if tokio::fs::metadata(&cached_path)
        .await
        .is_ok_and(|m| m.is_file() && m.len() > 0)
    {
        return Ok(Json(local_media_stream(&state, &filename, prefer_low)));
    }

    // RustyPipe is the primary resolver. Its current iOS client only serves
    // the first MiB on Range, so the URL is used directly only when a probe
    // above 1 MiB succeeds; otherwise a media fallback provides full ranges.
    let mut rp_fallback = None;
    let mut rp_error = None;
    match resolve_direct_via_rustypipe(&state, remote_id, prefer_low).await {
        Ok((resolved, expires_unix)) => {
            if stream_supports_ranges(&state.http, &resolved).await {
                store_stream(&state, cache_key.clone(), resolved.clone(), expires_unix);
                return Ok(Json(resolved));
            }
            rp_fallback = Some((resolved, expires_unix));
        }
        Err(err) => {
            eprintln!("resolve[{remote_id}]: rustypipe direct failed: {err}");
            rp_error = Some(err);
        }
    }

    if let Some(yt_dlp_bin) = state.yt_dlp_bin.clone() {
        let mut direct_fallback = None;
        for attempt in 0..2 {
            match resolve_direct_via_yt_dlp(&yt_dlp_bin, &state, remote_id, prefer_low).await {
                Ok((resolved, expires_unix)) => {
                    if stream_supports_ranges(&state.http, &resolved).await {
                        store_stream(&state, cache_key.clone(), resolved.clone(), expires_unix);
                        return Ok(Json(resolved));
                    }
                    direct_fallback = Some((resolved, expires_unix));
                    if attempt == 0 {
                        eprintln!(
                            "resolve[{remote_id}]: yt-dlp direct URL rejected the range probe; retrying"
                        );
                    }
                }
                Err(err) => {
                    eprintln!("resolve[{remote_id}]: yt-dlp direct failed: {err}");
                    break;
                }
            }
        }
        match resolve_via_yt_dlp_cached(&yt_dlp_bin, &state, remote_id, prefer_low).await {
            Ok(resolved) => return Ok(Json(resolved)),
            Err(err) => eprintln!("resolve[{remote_id}]: yt-dlp cached fallback failed: {err}"),
        }
        if let Some((resolved, expires_unix)) = direct_fallback {
            eprintln!("resolve[{remote_id}]: using unprobed yt-dlp stream as last resort");
            store_stream(&state, cache_key.clone(), resolved.clone(), expires_unix);
            return Ok(Json(resolved));
        }
    }

    if let Some((resolved, expires_unix)) = rp_fallback {
        eprintln!("resolve[{remote_id}]: using restricted-range RustyPipe stream as last resort");
        store_stream(&state, cache_key, resolved.clone(), expires_unix);
        return Ok(Json(resolved));
    }

    Err(ApiError::bad_gateway(rp_error.unwrap_or_else(|| {
        "No se pudo resolver el audio".to_string()
    })))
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

fn exe_dir() -> PathBuf {
    std::env::current_exe()
        .ok()
        .and_then(|p| p.parent().map(Path::to_path_buf))
        .unwrap_or_else(|| PathBuf::from("."))
}

fn resolve_cache_dir() -> PathBuf {
    if let Some(dir) = std::env::var("YTM_BRIDGE_CACHE_DIR")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
    {
        return PathBuf::from(dir);
    }
    if let Some(dir) = std::env::var("CIACCO_PLUGIN_DATA_DIR")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
    {
        return PathBuf::from(dir).join("cache");
    }
    exe_dir().join(".rustypipe-cache")
}

fn default_plugins_root() -> Option<PathBuf> {
    #[cfg(windows)]
    {
        if let Some(local) = std::env::var_os("LOCALAPPDATA").filter(|v| !v.is_empty()) {
            return Some(PathBuf::from(local).join("ciacco").join("plugins"));
        }
    }
    let base = std::env::var_os("XDG_DATA_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME")
                .filter(|v| !v.is_empty())
                .map(|home| PathBuf::from(home).join(".local").join("share"))
        })?;
    Some(base.join("ciacco").join("plugins"))
}

/// Plugin-owned directory shared with Ciacco's HTTP plugin host. The host
/// discovers `<plugins-root>/<plugin-id>/sidecar.json`; `CIACCO_PLUGIN_TOKEN_DIR`
/// overrides the root, while `YTM_BRIDGE_TOKEN_DIR` overrides this plugin's dir.
fn resolve_plugin_data_dir() -> PathBuf {
    if let Some(dir) = std::env::var("YTM_BRIDGE_TOKEN_DIR")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
    {
        return PathBuf::from(dir);
    }
    if let Some(root) = std::env::var("CIACCO_PLUGIN_TOKEN_DIR")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
    {
        return PathBuf::from(root).join(PLUGIN_ID);
    }
    if let Some(root) = default_plugins_root() {
        return root.join(PLUGIN_ID);
    }
    resolve_cache_dir().join("credentials").join(PLUGIN_ID)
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

fn read_sidecar_credential(path: &Path) -> Option<SidecarCredential> {
    let metadata = std::fs::symlink_metadata(path).ok()?;
    if !metadata.is_file() || metadata.len() > 16 * 1024 {
        return None;
    }
    let record: SidecarCredential = serde_json::from_slice(&std::fs::read(path).ok()?).ok()?;
    let token = record.token.trim();
    if record.plugin_id != PLUGIN_ID
        || token.len() < 16
        || token.chars().any(char::is_control)
        || record.origin.trim().is_empty()
    {
        return None;
    }
    Some(SidecarCredential {
        plugin_id: record.plugin_id,
        origin: record.origin,
        token: token.to_string(),
    })
}

fn write_sidecar_credential(path: &Path, credential: &SidecarCredential) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("Failed creating credential dir {}: {e}", parent.display()))?;
    }
    let payload = serde_json::to_vec(credential)
        .map_err(|e| format!("No se pudo serializar la credencial: {e}"))?;
    let tmp = path.with_extension(format!("tmp.{}", std::process::id()));
    std::fs::write(&tmp, &payload)
        .map_err(|e| format!("No se pudo escribir {}: {e}", tmp.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
    }
    if let Err(err) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(format!(
            "No se pudo guardar la credencial en {}: {err}",
            path.display()
        ));
    }
    Ok(())
}

fn load_or_create_credential(
    plugin_dir: &Path,
    env_token: Option<&str>,
    origin: &str,
) -> Result<String, String> {
    if let Some(token) = env_token.map(str::trim).filter(|s| !s.is_empty()) {
        if token.chars().any(char::is_control) {
            return Err("YTM_BRIDGE_TOKEN contiene caracteres de control".into());
        }
        // An explicit environment secret never gets copied to disk.
        return Ok(token.to_string());
    }
    let path = sidecar_file(plugin_dir);
    let token = read_sidecar_credential(&path)
        .map(|record| record.token)
        .unwrap_or(generate_token()?);
    let credential = SidecarCredential {
        plugin_id: PLUGIN_ID.to_string(),
        origin: origin.to_string(),
        token: token.clone(),
    };
    write_sidecar_credential(&path, &credential)?;
    Ok(token)
}

fn bin_works(bin: impl AsRef<std::ffi::OsStr>) -> bool {
    let mut cmd = Command::new(bin);
    cmd.arg("--version");
    hide_console_std(&mut cmd);
    cmd.output().is_ok_and(|o| o.status.success())
}

fn detect_botguard() -> (Option<PathBuf>, bool) {
    let sibling = exe_dir().join("rustypipe-botguard.exe");
    if sibling.is_file() && bin_works(&sibling) {
        return (Some(sibling), true);
    }
    if bin_works("rustypipe-botguard") {
        return (None, true);
    }
    (None, false)
}

fn detect_yt_dlp() -> Option<PathBuf> {
    let sibling = exe_dir().join("yt-dlp.exe");
    if sibling.is_file() && bin_works(&sibling) {
        return Some(sibling);
    }
    if bin_works("yt-dlp") {
        return Some(PathBuf::from("yt-dlp"));
    }
    None
}

fn build_rustypipe() -> Result<(RustyPipe, bool, PathBuf), String> {
    let cache_dir = resolve_cache_dir();
    std::fs::create_dir_all(&cache_dir)
        .map_err(|e| format!("Failed creating cache dir {}: {e}", cache_dir.display()))?;

    let (botguard_bin, botguard_available) = detect_botguard();
    let mut builder = RustyPipe::builder()
        .storage_dir(&cache_dir)
        .po_token_cache()
        .no_reporter();
    if let Some(bin) = botguard_bin {
        builder = builder.botguard_bin(bin);
    }

    let rp = builder
        .build()
        .map_err(|e| format!("Failed initializing RustyPipe: {e}"))?;
    Ok((rp, botguard_available, cache_dir))
}

fn print_help() {
    println!(
        "\
ciacco-ytm-bridge {VERSION} — Sidecar HTTP externo (GPL-3.0-or-later) para Ciacco v5

USO:
  ciacco-ytm-bridge.exe [serve]        Arranca el servidor HTTP
  ciacco-ytm-bridge.exe token          Muestra el token Bearer (lo crea si no existe)
  ciacco-ytm-bridge.exe login-oauth    Inicia sesion YouTube via OAuth device flow
  ciacco-ytm-bridge.exe set-cookies <archivo>
                                       Importa cookies Netscape cookies.txt o header Cookie
  ciacco-ytm-bridge.exe auth-status    Muestra el estado de cookies, OAuth y dependencias
  ciacco-ytm-bridge.exe logout         Cierra la sesion almacenada (cookies y OAuth)
  ciacco-ytm-bridge.exe --version      Muestra la version
  ciacco-ytm-bridge.exe --help         Muestra esta ayuda

VARIABLES DE ENTORNO:
  YTM_BRIDGE_BIND       host:puerto (por defecto 127.0.0.1:47910; :0 elige un puerto libre)
  YTM_BRIDGE_TOKEN      Token Bearer explicito; si se define no se escribe en disco
  CIACCO_PLUGIN_TOKEN_DIR  Raiz de credenciales de plugins (por defecto %LOCALAPPDATA%\\ciacco\\plugins)
  CIACCO_PLUGIN_DATA_DIR  Directorio de datos del servicio; la cache va en <dir>\\cache
  YTM_BRIDGE_TOKEN_DIR  Directorio propio de ytm-bridge (sobrescribe la raiz; contiene sidecar.json)
  YTM_BRIDGE_CACHE_DIR  Directorio de cache/sesion (sobrescribe CIACCO_PLUGIN_DATA_DIR)"
    );
}

async fn run_cli_subcommand(cmd: &str, args: &[String]) -> Result<i32, String> {
    if matches!(cmd, "--help" | "-h" | "help") {
        print_help();
        return Ok(0);
    }
    if matches!(cmd, "--version" | "-V") {
        println!("ciacco-ytm-bridge {VERSION}");
        return Ok(0);
    }
    if cmd == "token" {
        let env_token = std::env::var("YTM_BRIDGE_TOKEN").ok();
        let token = load_or_create_credential(
            &resolve_plugin_data_dir(),
            env_token.as_deref(),
            MANIFEST_ORIGIN,
        )?;
        println!("{token}");
        return Ok(0);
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
                eprintln!("Uso: ciacco-ytm-bridge.exe set-cookies <archivo>");
                return Ok(2);
            };
            let raw = std::fs::read_to_string(path)
                .map_err(|e| format!("No se pudo leer {path}: {e}"))?;
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err("El archivo de cookies esta vacio".into());
            }

            let is_netscape =
                trimmed.contains("# Netscape") || trimmed.lines().any(|l| l.contains('\t'));
            if is_netscape {
                rp.user_auth_set_cookie_txt(trimmed)
                    .await
                    .map_err(|e| format!("Error importando cookies Netscape: {e}"))?;
            } else {
                let header_val = trimmed
                    .strip_prefix("Cookie:")
                    .or_else(|| trimmed.strip_prefix("cookie:"))
                    .unwrap_or(trimmed)
                    .trim();
                rp.user_auth_set_cookie(header_val)
                    .await
                    .map_err(|e| format!("Error importando cookie header: {e}"))?;
            }

            rp.user_auth_check_cookie()
                .await
                .map_err(|e| format!("Cookies guardadas pero la validacion fallo: {e}"))?;
            if is_netscape {
                let cookies_copy = cache_dir.join("cookies.txt");
                std::fs::write(&cookies_copy, trimmed)
                    .map_err(|e| format!("No se pudo guardar copia para yt-dlp: {e}"))?;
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
                sidecar_file(&resolve_plugin_data_dir()).display()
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
            let mut removed_cookies = rp.user_auth_remove_cookie().await.is_ok();
            let cookies_copy = cache_dir.join("cookies.txt");
            if cookies_copy.exists() && std::fs::remove_file(&cookies_copy).is_ok() {
                removed_cookies = true;
            }
            if removed_cookies {
                cleared.push("cookies");
            }
            if rp.user_auth_logout().await.is_ok() {
                cleared.push("OAuth");
            }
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
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let Some(cmd) = args.first() {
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

    let requested_bind: SocketAddr = std::env::var("YTM_BRIDGE_BIND")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "127.0.0.1:47910".into())
        .parse()
        .expect("Invalid YTM_BRIDGE_BIND socket address");

    let listener = tokio::net::TcpListener::bind(requested_bind)
        .await
        .expect("Failed binding HTTP bridge address");
    let bind_addr = listener.local_addr().unwrap_or(requested_bind);
    let plugin_dir = resolve_plugin_data_dir();
    let env_token = std::env::var("YTM_BRIDGE_TOKEN").ok();
    let explicit_token = env_token
        .as_deref()
        .map(str::trim)
        .is_some_and(|token| !token.is_empty());
    let bearer_token = load_or_create_credential(
        &plugin_dir,
        env_token.as_deref(),
        &origin_for_addr(bind_addr),
    )
    .expect("Failed initializing bearer credential");
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(12))
        .build()
        .expect("Failed initializing HTTP client");

    let (rp, botguard_available, cache_dir) =
        build_rustypipe().expect("Failed initializing RustyPipe");
    let has_cookie = rp.user_auth_check_cookie().await.is_ok();
    let has_oauth = rp.user_auth_check_login().await.is_ok();
    let yt_dlp_bin = detect_yt_dlp();

    let state = Arc::new(AppState {
        rp,
        bearer_token,
        has_session: has_cookie || has_oauth,
        has_cookie,
        yt_dlp_bin: yt_dlp_bin.clone(),
        http,
        cache_dir: cache_dir.clone(),
        bind_addr,
        stream_cache: Mutex::new(HashMap::new()),
        page_cache: Mutex::new(HashMap::new()),
        id_locks: Mutex::new(HashMap::new()),
    });

    let app = Router::new()
        .route("/v1/health", get(health))
        .route("/v1/home", get(home))
        .route("/v1/search", get(search))
        .route("/v1/streams/resolve", post(resolve_stream))
        .route("/v1/media/{filename}", get(serve_media))
        .route("/v1/albums/{id}", get(get_album))
        .route("/v1/playlists/{id}", get(get_playlist))
        .route("/v1/artists/{id}", get(get_artist))
        .route("/v1/radio/{kind}/{id}", get(get_radio))
        .route("/v1/related/{id}", get(get_related))
        .route("/v1/lyrics/{id}", get(get_lyrics))
        .route("/v1/user/playlists", get(user_playlists))
        .route("/v1/user/likes", get(user_likes))
        .route("/v1/user/subscriptions", get(user_subscriptions))
        .with_state(state);

    println!(
        "ciacco-ytm-bridge {VERSION} listening on http://{bind_addr} (yt_dlp={}, botguard={botguard_available}, cookieAuth={has_cookie}, oauthAuth={has_oauth})",
        yt_dlp_bin.is_some()
    );
    if explicit_token {
        println!("Bearer credential: YTM_BRIDGE_TOKEN");
    } else {
        println!("Bearer credential: {}", sidecar_file(&plugin_dir).display());
    }
    axum::serve(listener, app)
        .await
        .expect("Bridge HTTP server failed");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_is_complete_and_requires_token() {
        let manifest: Value =
            serde_json::from_str(include_str!("../plugin/manifest.json")).unwrap();
        assert_eq!(manifest["id"], "ytm-bridge");
        assert_eq!(manifest["runtime"], "http");
        assert_eq!(manifest["allowLocalhost"], true);
        assert_eq!(manifest["license"], "GPL-3.0-or-later");
        assert!(!manifest["description"].as_str().unwrap_or("").is_empty());
        let caps = manifest["capabilities"].as_array().unwrap();
        for cap in [
            "home",
            "health",
            "search",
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

    async fn spawn_probe_server(
        status: &'static str,
        content_range: &'static str,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 2048];
            let _ = socket.read(&mut buf).await;
            let response = format!(
                "HTTP/1.1 {status}\r\nContent-Range: {content_range}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        });
        (format!("http://{addr}/audio"), handle)
    }

    #[tokio::test]
    async fn range_probe_requires_partial_content_after_first_two_mib() {
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let (url, handle) =
            spawn_probe_server("206 Partial Content", "bytes 2097152-2097407/6000000").await;
        let resolved = ResolvedStream {
            url,
            headers: HashMap::new(),
            mime: Some("audio/mp4".into()),
            bitrate: Some(128),
            expires_at: None,
        };
        assert!(stream_supports_ranges(&http, &resolved).await);
        handle.await.unwrap();

        let (url, handle) = spawn_probe_server("403 Forbidden", "bytes 0-255/2000000").await;
        let resolved = ResolvedStream { url, ..resolved };
        assert!(!stream_supports_ranges(&http, &resolved).await);
        handle.await.unwrap();
    }
}
