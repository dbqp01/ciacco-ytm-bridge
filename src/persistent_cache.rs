//! Best-effort, bounded guest metadata cache. All file operations run on one
//! dedicated worker with a bounded mailbox; the HTTP request never waits on a
//! file lock or a cache write. No account state or arbitrary search keys.
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, SyncSender};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::sync::oneshot;

const MAX_BYTES: u64 = 8 * 1024 * 1024;
const MAX_ENTRIES: usize = 64;
const MAX_ENTRY: usize = 128 * 1024;
const METADATA_RESERVE: u64 = 4096;
const QUEUE_CAP: usize = 8;
const READ_BUDGET: Duration = Duration::from_millis(60);
const VERSION: u8 = 1;
const ARTIST_TTL_MS: u64 = 15 * 60 * 1000;
const LYRICS_TTL_MS: u64 = 5 * 60 * 1000;

pub(crate) type Guard = Box<dyn Fn() -> bool + Send + 'static>;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Kind {
    Artist,
    Lyrics,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Self::Artist => "artist",
            Self::Lyrics => "lyrics",
        }
    }
    fn ttl_ms(self) -> u64 {
        match self {
            Self::Artist => ARTIST_TTL_MS,
            Self::Lyrics => LYRICS_TTL_MS,
        }
    }
    fn valid_id(self, id: &str) -> bool {
        ascii_id(id)
            && match self {
                Self::Artist => id.len() == 24 && id.starts_with("UC"),
                Self::Lyrics => id.len() == 11,
            }
    }
}

fn ascii_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Key {
    kind: Kind,
    id: String,
}

impl Key {
    fn new(kind: Kind, id: &str) -> Option<Self> {
        kind.valid_id(id).then(|| Self {
            kind,
            id: id.into(),
        })
    }
    fn filename(&self) -> String {
        format!("{}-{}.json", self.kind.name(), self.id)
    }
    fn parse(name: &str) -> Option<Self> {
        let name = name.strip_suffix(".json")?;
        let (kind, id) = name.split_once('-')?;
        Self::new(
            match kind {
                "artist" => Kind::Artist,
                "lyrics" => Kind::Lyrics,
                _ => return None,
            },
            id,
        )
    }
}

/// Stored data is constructed by the strict allowlist below; never serialize
/// untrusted arbitrary response objects, cursors, stream URLs or query strings.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    version: u8,
    kind: Kind,
    id: String,
    written_ms: u64,
    payload: Value,
}

enum Command {
    Read {
        key: Key,
        origin: String,
        guard: Guard,
        reply: oneshot::Sender<Option<Value>>,
    },
    Write {
        key: Key,
        payload: Vec<u8>,
        guard: Guard,
    },
}

pub(crate) struct PublicDisk {
    tx: Option<SyncSender<Command>>,
}

impl PublicDisk {
    pub(crate) fn new(cache_dir: &Path) -> Self {
        if std::env::var("YTM_PUBLIC_DISK_CACHE").ok().as_deref() == Some("0") {
            return Self { tx: None };
        }
        Self::start(cache_dir)
    }

    fn start(cache_dir: &Path) -> Self {
        let root = cache_dir.join("public-metadata-v1");
        let media_root = cache_dir.to_owned();
        let (tx, rx) = mpsc::sync_channel(QUEUE_CAP);
        let worker = std::thread::Builder::new()
            .name("ytm-public-cache".into())
            .spawn(move || {
                while let Ok(command) = rx.recv() {
                    match command {
                        Command::Read {
                            key,
                            origin,
                            guard,
                            reply,
                        } => {
                            if reply.is_closed() || !guard() {
                                continue;
                            }
                            let value = read_entry(&root, &media_root, key, &origin, &guard);
                            if guard() {
                                let _ = reply.send(value);
                            }
                        }
                        Command::Write {
                            key,
                            payload,
                            guard,
                        } => {
                            if guard() {
                                let _ = write_entry(&root, key, payload, &guard);
                            }
                        }
                    }
                }
            });
        Self {
            tx: worker.ok().map(|_| tx),
        }
    }

    #[cfg(test)]
    pub(crate) fn disabled() -> Self {
        Self { tx: None }
    }

    pub(crate) async fn get(
        &self,
        kind: Kind,
        id: &str,
        origin: &str,
        guard: Guard,
    ) -> Option<Value> {
        let key = Key::new(kind, id)?;
        if !guard() {
            return None;
        }
        let (reply, rx) = oneshot::channel();
        self.tx
            .as_ref()?
            .try_send(Command::Read {
                key,
                origin: origin.into(),
                guard,
                reply,
            })
            .ok()?;
        tokio::time::timeout(READ_BUDGET, rx).await.ok()?.ok()?
    }

    pub(crate) fn put(&self, kind: Kind, id: &str, origin: &str, response: &Value, guard: Guard) {
        let Some(tx) = &self.tx else {
            return;
        };
        let Some(key) = Key::new(kind, id) else {
            return;
        };
        if !guard() {
            return;
        }
        let Some(payload) = transform(kind, id, response, ArtworkMode::Store(origin)) else {
            return;
        };
        let mut encoded = BoundedBytes::default();
        if serde_json::to_writer(&mut encoded, &payload).is_err() {
            return;
        }
        let _ = tx.try_send(Command::Write {
            key,
            payload: encoded.0,
            guard,
        });
    }
}

#[derive(Default)]
struct BoundedBytes(Vec<u8>);
impl Write for BoundedBytes {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.0.len().saturating_add(bytes.len()) > MAX_ENTRY {
            return Err(std::io::Error::other("cache entry cap"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn now_ms() -> Option<u64> {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()?
            .as_millis(),
    )
    .ok()
}

fn regular_file(path: &Path) -> Option<fs::Metadata> {
    let meta = fs::symlink_metadata(path).ok()?;
    meta.file_type().is_file().then_some(meta)
}

fn regular_or_missing(path: &Path) -> bool {
    match fs::symlink_metadata(path) {
        Ok(meta) => meta.file_type().is_file(),
        Err(error) => error.kind() == std::io::ErrorKind::NotFound,
    }
}

fn create_private_dir(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        let mut builder = fs::DirBuilder::new();
        builder.mode(0o700);
        builder.create(path)
    }
    #[cfg(not(unix))]
    {
        fs::create_dir(path)
    }
}

fn private_permissions(meta: &fs::Metadata) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o077 == 0
    }
    #[cfg(not(unix))]
    {
        // Windows inherits the ACL of the configured app-private data root.
        let _ = meta;
        true
    }
}

fn private_options() -> OpenOptions {
    // Mutability is needed only on Unix to request mode 0600 at file creation.
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let mut options = OpenOptions::new();
        options.mode(0o600);
        options
    }
    #[cfg(not(unix))]
    {
        OpenOptions::new()
    }
}

fn read_limited(path: &Path, max: usize) -> Option<Vec<u8>> {
    let meta = regular_file(path)?;
    if meta.len() > max as u64 {
        return None;
    }
    let mut bytes = Vec::new();
    File::open(path)
        .ok()?
        .take(max as u64 + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    (bytes.len() <= max).then_some(bytes)
}

fn atomic_write(path: &Path, bytes: &[u8], guard: &Guard) -> Option<()> {
    if !guard() {
        return None;
    }
    if !regular_or_missing(path) {
        return None;
    }
    let mut nonce = [0u8; 16];
    getrandom::getrandom(&mut nonce).ok()?;
    let suffix = nonce
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let tmp = path.with_file_name(format!(".tmp-{suffix}"));
    let mut file = private_options()
        .write(true)
        .create_new(true)
        .open(&tmp)
        .ok()?;
    let result = file.write_all(bytes).and_then(|_| file.sync_all());
    drop(file);
    if result.is_err() || !guard() || fs::rename(&tmp, path).is_err() {
        let _ = fs::remove_file(tmp);
        return None;
    }
    // Public data only, but don't leave a just-published item from a revoked
    // guest request. The directory lock serializes publication with other writers.
    if !guard() {
        let _ = fs::remove_file(path);
        return None;
    }
    Some(())
}

fn lock_dir(root: &Path) -> Option<File> {
    if !root.exists() {
        create_private_dir(root).ok()?;
    }
    let meta = fs::symlink_metadata(root).ok()?;
    if !meta.file_type().is_dir() || !private_permissions(&meta) {
        return None;
    }
    let path = root.join(".lock");
    if !regular_or_missing(&path)
        || regular_file(&path).is_some_and(|meta| meta.len() != 0 || !private_permissions(&meta))
    {
        return None;
    }
    let file = private_options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
        .ok()?;
    file.try_lock().ok()?;
    Some(file)
}

struct Entry {
    path: PathBuf,
    key: Key,
    len: u64,
    modified_ms: u64,
}

fn scan(root: &Path) -> Option<Vec<Entry>> {
    let mut entries = Vec::new();
    for item in fs::read_dir(root).ok()? {
        let item = item.ok()?;
        let name = item.file_name();
        let name = name.to_str()?;
        if matches!(name, ".lock" | ".clock") {
            continue;
        }
        if let Some(suffix) = name.strip_prefix(".tmp-") {
            if suffix.len() == 32
                && suffix.bytes().all(|b| b.is_ascii_hexdigit())
                && item.file_type().ok()?.is_file()
            {
                fs::remove_file(item.path()).ok()?;
                continue;
            }
        }
        // Never remove unrecognized files or follow symlinked entries.
        let key = Key::parse(name)?;
        let meta = regular_file(&item.path())?;
        let modified_ms = u64::try_from(
            meta.modified()
                .ok()?
                .duration_since(UNIX_EPOCH)
                .ok()?
                .as_millis(),
        )
        .ok()?;
        entries.push(Entry {
            path: item.path(),
            key,
            len: meta.len(),
            modified_ms,
        });
        if entries.len() > MAX_ENTRIES * 2 {
            return None;
        }
    }
    Some(entries)
}

fn prepare(root: &Path, now: u64, guard: &Guard) -> Option<Vec<Entry>> {
    if !guard() {
        return None;
    }
    let mut entries = scan(root)?;
    let clock_path = root.join(".clock");
    let previous = read_limited(&clock_path, 32)
        .and_then(|raw| std::str::from_utf8(&raw).ok()?.parse::<u64>().ok());
    // Persist the last observed wall time, not TTL access timestamps. A rollback
    // (even after a restart) or missing/corrupt watermark invalidates owned entries.
    if previous.is_none_or(|previous| now < previous) {
        for entry in entries.drain(..) {
            fs::remove_file(entry.path).ok()?;
        }
    }
    if previous != Some(now) {
        atomic_write(&clock_path, now.to_string().as_bytes(), guard)?;
    }
    let mut retained = Vec::new();
    for entry in entries {
        if entry.len > MAX_ENTRY as u64
            || entry.modified_ms > now
            || now.saturating_sub(entry.modified_ms) >= entry.key.kind.ttl_ms()
        {
            fs::remove_file(entry.path).ok()?;
        } else {
            retained.push(entry);
        }
    }
    // Also enforce the cap if an earlier version/crash left excess entries.
    retained.sort_by_key(|e| e.modified_ms);
    let mut total = retained.iter().map(|e| e.len).sum::<u64>();
    while retained.len() > MAX_ENTRIES || total > MAX_BYTES - METADATA_RESERVE {
        let victim = retained.remove(0);
        total -= victim.len;
        fs::remove_file(victim.path).ok()?;
    }
    Some(retained)
}

fn read_entry(
    root: &Path,
    media_root: &Path,
    key: Key,
    origin: &str,
    guard: &Guard,
) -> Option<Value> {
    let _lock = lock_dir(root)?;
    let now = now_ms()?;
    prepare(root, now, guard)?;
    let path = root.join(key.filename());
    let result = (|| {
        let record: Record = serde_json::from_slice(&read_limited(&path, MAX_ENTRY)?).ok()?;
        if record.version != VERSION
            || record.kind != key.kind
            || record.id != key.id
            || record.written_ms > now
            || now - record.written_ms >= key.kind.ttl_ms()
        {
            return None;
        }
        transform(
            key.kind,
            &key.id,
            &record.payload,
            ArtworkMode::Restore { origin, media_root },
        )
    })();
    if result.is_none() && regular_file(&path).is_some() {
        let _ = fs::remove_file(path);
    }
    if guard() {
        result
    } else {
        None
    }
}

fn write_entry(root: &Path, key: Key, payload: Vec<u8>, guard: &Guard) -> Option<()> {
    let _lock = lock_dir(root)?;
    let now = now_ms()?;
    let mut entries = prepare(root, now, guard)?;
    let record = Record {
        version: VERSION,
        kind: key.kind,
        id: key.id.clone(),
        written_ms: now,
        payload: serde_json::from_slice(&payload).ok()?,
    };
    let mut bytes = BoundedBytes::default();
    serde_json::to_writer(&mut bytes, &record).ok()?;
    let path = root.join(key.filename());
    let mut total = entries.iter().map(|e| e.len).sum::<u64>();
    let replaces = entries.iter().any(|entry| entry.key == key);
    // Reserve the whole temporary file before writing it; a replacement can
    // coexist briefly with the old entry, but total owned bytes remain capped.
    while entries.len() + usize::from(!replaces) > MAX_ENTRIES
        || total + bytes.0.len() as u64 > MAX_BYTES - METADATA_RESERVE
    {
        let index = entries.iter().position(|entry| entry.key != key)?;
        let victim = entries.remove(index);
        total -= victim.len;
        fs::remove_file(victim.path).ok()?;
    }
    atomic_write(&path, &bytes.0, guard)
}

#[derive(Clone, Copy)]
enum ArtworkMode<'a> {
    Store(&'a str),
    Restore {
        origin: &'a str,
        media_root: &'a Path,
    },
}

fn safe_text(value: &Value, max: usize) -> Option<Value> {
    let text = value.as_str()?;
    if text.len() > max
        || text
            .chars()
            .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
    {
        return None;
    }
    let lower = text.to_ascii_lowercase();
    if [
        "://",
        "//",
        "http%3a",
        "www.",
        "bearer ",
        "authorization:",
        "cookie:",
        "token=",
        "signature=",
        "sig=",
        "visitor_data",
        "visitordata",
        "oauth_token",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
    {
        return None;
    }
    Some(value.clone())
}

fn nullable(value: &Value, f: impl FnOnce(&Value) -> Option<Value>) -> Option<Value> {
    if value.is_null() {
        Some(Value::Null)
    } else {
        f(value)
    }
}
fn public_id(value: &Value) -> Option<Value> {
    ascii_id(value.as_str()?).then(|| value.clone())
}
fn numeric(value: &Value) -> Option<Value> {
    value.as_u64().map(|_| value.clone())
}

fn artwork(value: &Value, mode: ArtworkMode<'_>) -> Option<Value> {
    nullable(value, |value| {
        let raw = value.as_str()?;
        match mode {
            ArtworkMode::Store(origin) => {
                let prefix = format!("{origin}/v1/artwork/");
                let id = raw
                    .strip_prefix(&prefix)?
                    .strip_suffix(&format!("?v={}", super::ARTWORK_CACHE_VERSION))?;
                super::valid_artwork_id(id).then(|| Value::String(id.into()))
            }
            ArtworkMode::Restore { origin, media_root } => {
                if !super::valid_artwork_id(raw) {
                    return None;
                }
                // A persisted proxy ID is useful only if its public artwork
                // registry still resolves. Never persist the upstream URL here.
                let registry = media_root
                    .join("artwork")
                    .join("urls")
                    .join(format!("{raw}.url"));
                let bytes = read_limited(&registry, 4096)?;
                let upstream = std::str::from_utf8(&bytes).ok()?;
                let canonical = super::valid_artwork_upstream(upstream.trim())?
                    .as_str()
                    .to_owned();
                if super::artwork_id_for(&canonical) != raw {
                    return None;
                }
                Some(Value::String(format!(
                    "{origin}/v1/artwork/{raw}?v={}",
                    super::ARTWORK_CACHE_VERSION
                )))
            }
        }
    })
}

fn list(value: &Value, cap: usize, f: impl Fn(&Value) -> Option<Value>) -> Option<Value> {
    let array = value.as_array()?;
    if array.len() > cap {
        return None;
    }
    Some(Value::Array(
        array.iter().map(f).collect::<Option<Vec<_>>>()?,
    ))
}

#[derive(Clone, Copy)]
enum Node {
    Artist,
    Album,
    Track,
    Playlist,
}

fn node(value: &Value, kind: Node, mode: ArtworkMode<'_>) -> Option<Value> {
    let object = value.as_object()?;
    let fields: &[&str] = match kind {
        Node::Artist => &["remoteId", "name", "artworkUrl", "subscriberCount"],
        Node::Album => &["remoteId", "title", "artists", "year", "artworkUrl"],
        Node::Track => &[
            "remoteId",
            "title",
            "artists",
            "album",
            "durationMs",
            "artworkUrl",
        ],
        Node::Playlist => &["remoteId", "title", "trackCount", "artworkUrl"],
    };
    if object.len() < fields.len()
        || object.len() > fields.len() + if matches!(kind, Node::Track) { 3 } else { 0 }
    {
        return None;
    }
    let mut output = Map::new();
    for field in fields {
        let value = object.get(*field)?;
        let clean = match *field {
            "remoteId" => match kind {
                Node::Artist => Kind::Artist
                    .valid_id(value.as_str()?)
                    .then(|| value.clone()),
                Node::Track => Kind::Lyrics
                    .valid_id(value.as_str()?)
                    .then(|| value.clone()),
                _ => public_id(value),
            },
            "name" | "title" | "album" => safe_text(value, 1024),
            "artists" => list(value, 16, |v| safe_text(v, 1024)),
            "artworkUrl" => artwork(value, mode),
            "year" | "subscriberCount" | "trackCount" => nullable(value, numeric),
            "durationMs" => numeric(value),
            _ => None,
        }?;
        output.insert((*field).into(), clean);
    }
    if matches!(kind, Node::Track) {
        // Optional public format hints are part of PluginTrack's wire shape
        // (map_track currently emits lossless=false). Keep only typed, bounded
        // known fields; reject new keys rather than persisting unknown content.
        for (field, value) in object {
            if output.contains_key(field) {
                continue;
            }
            let clean = match field.as_str() {
                "lossless" => value.as_bool().map(|_| value.clone()),
                "bitrate" => value
                    .as_u64()
                    .filter(|n| u32::try_from(*n).is_ok())
                    .map(|_| value.clone()),
                "mimeType" => matches!(
                    value.as_str()?,
                    "audio/mp4"
                        | "audio/webm"
                        | "audio/mpeg"
                        | "audio/flac"
                        | "audio/ogg"
                        | "audio/wav"
                        | "audio/aac"
                        | "audio/opus"
                )
                .then(|| value.clone()),
                _ => None,
            }?;
            output.insert(field.clone(), clean);
        }
    }
    Some(Value::Object(output))
}

fn transform(kind: Kind, id: &str, value: &Value, mode: ArtworkMode<'_>) -> Option<Value> {
    let object = value.as_object()?;
    match kind {
        Kind::Lyrics => {
            if object.len() != 2 {
                return None;
            }
            let body = safe_text(object.get("body")?, 64 * 1024)?;
            if body.as_str()?.trim().is_empty() {
                return None;
            }
            let footer = nullable(object.get("footer")?, |v| safe_text(v, 4096))?;
            if body.as_str()?.len() + footer.as_str().unwrap_or("").len() > 64 * 1024 {
                return None;
            }
            Some(serde_json::json!({"body":body,"footer":footer}))
        }
        Kind::Artist => {
            if object.len() != 7 || object.get("artist")?.get("remoteId")?.as_str()? != id {
                return None;
            }
            let radio = nullable(object.get("radioId")?, |v| {
                let id = v.as_str()?;
                (id.starts_with("RD") && ascii_id(id)).then(|| v.clone())
            })?;
            Some(serde_json::json!({
                "artist":node(object.get("artist")?,Node::Artist,mode)?,
                "description":nullable(object.get("description")?,|v|safe_text(v,8192))?,
                "tracks":list(object.get("tracks")?,64,|v|node(v,Node::Track,mode))?,
                "albums":list(object.get("albums")?,64,|v|node(v,Node::Album,mode))?,
                "playlists":list(object.get("playlists")?,32,|v|node(v,Node::Playlist,mode))?,
                "similarArtists":list(object.get("similarArtists")?,32,|v|node(v,Node::Artist,mode))?,
                "radioId":radio,
            }))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Temp(PathBuf);
    impl Temp {
        fn new() -> Self {
            let mut nonce = [0u8; 16];
            getrandom::getrandom(&mut nonce).unwrap();
            let suffix = nonce.iter().map(|b| format!("{b:02x}")).collect::<String>();
            let dir = std::env::temp_dir().join(format!("ytm-public-cache-test-{suffix}"));
            fs::create_dir(&dir).unwrap();
            Self(dir)
        }
        fn root(&self) -> PathBuf {
            self.0.join("public-metadata-v1")
        }
    }
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    const ORIGIN: &str = "http://127.0.0.1:12345";
    const ARTIST: &str = "UCabcdefghijklmnopqrstuv";
    const TRACK: &str = "synthetic01";
    fn guard() -> Guard {
        Box::new(|| true)
    }
    fn lyrics() -> Value {
        json!({"body":"Dummy text for unit testing only.","footer":"Synthetic fixture"})
    }
    fn artist(artwork_url: Option<String>) -> Value {
        json!({"artist":{"remoteId":ARTIST,"name":"Synthetic artist","subscriberCount":12,"artworkUrl":artwork_url},"description":"Synthetic biography.","tracks":[],"albums":[],"playlists":[],"similarArtists":[],"radioId":null})
    }

    #[tokio::test]
    async fn production_artist_track_shape_roundtrips_known_public_metadata_only() {
        let temp = Temp::new();
        let state = super::super::tests::test_app_state(reqwest::Client::new(), temp.0.clone());
        let raw: rustypipe::model::TrackItem = serde_json::from_value(json!({
            "id":TRACK,"name":"Synthetic track","duration":120,"cover":[],"artists":[{"id":null,"name":"Synthetic artist"}],"artist_id":null,"album":null,"view_count":null,"track_type":"track","track_nr":null,"by_va":false
        })).unwrap();
        let mapped = super::super::map_track(&state, &raw, "");
        let mut reply = artist(None);
        reply["tracks"] = json!([mapped]);
        reply["albums"] = json!([super::super::PluginAlbum {
            remote_id: "synthetic-album".into(),
            title: "Synthetic album".into(),
            artists: vec!["Synthetic artist".into()],
            year: None,
            artwork_url: None
        }]);
        reply["playlists"] = json!([super::super::PluginPlaylist {
            remote_id: "synthetic-playlist".into(),
            title: "Synthetic playlist".into(),
            track_count: Some(2),
            artwork_url: None
        }]);
        reply["similarArtists"] = json!([super::super::PluginArtist {
            remote_id: ARTIST.into(),
            name: "Synthetic artist".into(),
            artwork_url: None,
            subscriber_count: None
        }]);
        assert_eq!(reply["tracks"][0]["lossless"], json!(false));
        let stored = transform(Kind::Artist, ARTIST, &reply, ArtworkMode::Store(ORIGIN)).unwrap();
        let key = Key::new(Kind::Artist, ARTIST).unwrap();
        write_entry(
            &temp.root(),
            key.clone(),
            serde_json::to_vec(&stored).unwrap(),
            &guard(),
        )
        .unwrap();
        assert_eq!(
            read_entry(&temp.root(), &temp.0, key, ORIGIN, &guard()),
            Some(reply.clone())
        );

        reply["tracks"][0]["mimeType"] = json!("audio/webm");
        reply["tracks"][0]["bitrate"] = json!(160);
        assert_eq!(
            transform(Kind::Artist, ARTIST, &reply, ArtworkMode::Store(ORIGIN)),
            Some(reply.clone())
        );
        reply["tracks"][0]["mimeType"] = json!("https://example.invalid/token=synthetic");
        assert!(transform(Kind::Artist, ARTIST, &reply, ArtworkMode::Store(ORIGIN)).is_none());
        reply["tracks"][0]["mimeType"] = json!("audio/webm");
        reply["tracks"][0]["bitrate"] = json!(4294967296u64);
        assert!(transform(Kind::Artist, ARTIST, &reply, ArtworkMode::Store(ORIGIN)).is_none());
        reply["tracks"][0]["bitrate"] = json!(160);
        reply["tracks"][0]["visitorData"] = json!("synthetic-secret");
        assert!(transform(Kind::Artist, ARTIST, &reply, ArtworkMode::Store(ORIGIN)).is_none());
    }

    #[cfg(unix)]
    #[test]
    fn cache_directory_and_owned_files_are_private_and_public_directory_is_refused() {
        use std::os::unix::fs::PermissionsExt;
        let temp = Temp::new();
        let root = temp.root();
        let key = Key::new(Kind::Lyrics, TRACK).unwrap();
        write_entry(
            &root,
            key.clone(),
            serde_json::to_vec(&lyrics()).unwrap(),
            &guard(),
        )
        .unwrap();
        assert_eq!(fs::metadata(&root).unwrap().permissions().mode() & 0o077, 0);
        for filename in [".lock".to_owned(), ".clock".to_owned(), key.filename()] {
            assert_eq!(
                fs::metadata(root.join(filename))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o077,
                0
            );
        }
        fs::set_permissions(&root, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(read_entry(&root, &temp.0, key.clone(), ORIGIN, &guard()).is_none());
        assert!(
            write_entry(&root, key, serde_json::to_vec(&lyrics()).unwrap(), &guard()).is_none()
        );
        fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    }

    #[test]
    fn strict_allowlist_rejects_private_fields_url_text_and_non_exact_ids() {
        let original = lyrics();
        assert_eq!(
            transform(Kind::Lyrics, TRACK, &original, ArtworkMode::Store(ORIGIN)),
            Some(original.clone())
        );
        for bad in [
            json!({"body":"Dummy token=synthetic-secret","footer":""}),
            json!({"body":"Dummy https://example.invalid/signed","footer":""}),
            json!({"body":"Dummy","footer":"","cookie":"private"}),
            json!({"body":"","footer":""}),
        ] {
            assert!(transform(Kind::Lyrics, TRACK, &bad, ArtworkMode::Store(ORIGIN)).is_none());
        }
        assert!(Key::new(Kind::Lyrics, "private-search-query").is_none());
        assert!(Key::new(Kind::Artist, "../outside").is_none());
        let mut wrong = artist(None);
        wrong["artist"]["remoteId"] = json!("UCzzzzzzzzzzzzzzzzzzzzzz");
        assert!(transform(Kind::Artist, ARTIST, &wrong, ArtworkMode::Store(ORIGIN)).is_none());
        let mut extra = artist(None);
        extra["visitorData"] = json!("synthetic");
        assert!(transform(Kind::Artist, ARTIST, &extra, ArtworkMode::Store(ORIGIN)).is_none());
        let mut radio = artist(None);
        radio["radioId"] = json!("opaque-session-token");
        assert!(transform(Kind::Artist, ARTIST, &radio, ArtworkMode::Store(ORIGIN)).is_none());
        assert!(transform(
            Kind::Artist,
            ARTIST,
            &artist(Some("https://example.invalid/signed?token=fake".into())),
            ArtworkMode::Store(ORIGIN)
        )
        .is_none());
    }

    #[test]
    fn artist_artwork_roundtrip_has_no_stored_url_and_missing_registry_misses() {
        let temp = Temp::new();
        let url = "https://i.ytimg.com/vi/synthetic01/hqdefault.jpg";
        let canonical = super::super::valid_artwork_upstream(url)
            .unwrap()
            .as_str()
            .to_owned();
        let id = super::super::artwork_id_for(&canonical);
        let registry = temp.0.join("artwork").join("urls");
        fs::create_dir_all(&registry).unwrap();
        fs::write(registry.join(format!("{id}.url")), canonical).unwrap();
        let original = artist(Some(format!(
            "{ORIGIN}/v1/artwork/{id}?v={}",
            super::super::ARTWORK_CACHE_VERSION
        )));
        let stored =
            transform(Kind::Artist, ARTIST, &original, ArtworkMode::Store(ORIGIN)).unwrap();
        assert_eq!(stored["artist"]["artworkUrl"].as_str(), Some(id.as_str()));
        assert!(!serde_json::to_string(&stored).unwrap().contains("://"));
        let key = Key::new(Kind::Artist, ARTIST).unwrap();
        write_entry(
            &temp.root(),
            key.clone(),
            serde_json::to_vec(&stored).unwrap(),
            &guard(),
        )
        .unwrap();
        let new_origin = "http://127.0.0.1:23456";
        let restored =
            read_entry(&temp.root(), &temp.0, key.clone(), new_origin, &guard()).unwrap();
        assert_eq!(
            restored["artist"]["artworkUrl"],
            json!(format!(
                "{new_origin}/v1/artwork/{id}?v={}",
                super::super::ARTWORK_CACHE_VERSION
            ))
        );
        fs::remove_file(registry.join(format!("{id}.url"))).unwrap();
        assert!(read_entry(&temp.root(), &temp.0, key, new_origin, &guard()).is_none());
    }

    #[test]
    fn persistent_record_has_fixed_ttl_and_rejects_clock_rollback_and_corruption() {
        let temp = Temp::new();
        let root = temp.root();
        let key = Key::new(Kind::Lyrics, TRACK).unwrap();
        let path = root.join(key.filename());
        let bytes = serde_json::to_vec(&lyrics()).unwrap();
        write_entry(&root, key.clone(), bytes.clone(), &guard()).unwrap();
        let stored = fs::read(&path).unwrap();
        assert_eq!(
            read_entry(&root, &temp.0, key.clone(), ORIGIN, &guard()),
            Some(lyrics())
        );
        assert_eq!(fs::read(&path).unwrap(), stored); // A hit does not renew TTL.
        let mut old: Record = serde_json::from_slice(&stored).unwrap();
        old.written_ms = now_ms().unwrap() - LYRICS_TTL_MS;
        fs::write(&path, serde_json::to_vec(&old).unwrap()).unwrap();
        assert!(read_entry(&root, &temp.0, key.clone(), ORIGIN, &guard()).is_none());
        assert!(!path.exists());
        write_entry(&root, key.clone(), bytes.clone(), &guard()).unwrap();
        // Simulate a restart observing a clock earlier than the last persisted observation.
        fs::write(
            root.join(".clock"),
            (now_ms().unwrap() + 60_000).to_string(),
        )
        .unwrap();
        assert!(read_entry(&root, &temp.0, key.clone(), ORIGIN, &guard()).is_none());
        assert!(!path.exists());
        write_entry(&root, key.clone(), bytes, &guard()).unwrap();
        fs::write(&path, b"broken-json").unwrap();
        assert!(read_entry(&root, &temp.0, key, ORIGIN, &guard()).is_none());
        assert!(!path.exists());
    }

    #[test]
    fn caps_eviction_and_cancelled_write_are_private_and_bounded() {
        let temp = Temp::new();
        let root = temp.root();
        let data =
            serde_json::to_vec(&json!({"body":"\\".repeat(63*1024),"footer":"Dummy"})).unwrap();
        for i in 0..70 {
            let id = format!("t{i:010}");
            let key = Key::new(Kind::Lyrics, &id).unwrap();
            write_entry(&root, key, data.clone(), &guard()).unwrap();
        }
        let entries = scan(&root).unwrap();
        assert!(entries.len() <= MAX_ENTRIES);
        assert!(entries.iter().map(|e| e.len).sum::<u64>() <= MAX_BYTES - METADATA_RESERVE);
        let key = Key::new(Kind::Lyrics, TRACK).unwrap();
        let counter = AtomicUsize::new(0);
        let expired: Guard = Box::new(move || counter.fetch_add(1, Ordering::SeqCst) == 0);
        assert!(write_entry(
            &root,
            key.clone(),
            serde_json::to_vec(&lyrics()).unwrap(),
            &expired
        )
        .is_none());
        assert!(!root.join(key.filename()).exists());
        let foreign = root.join("foreign.txt");
        fs::write(&foreign, b"untouched").unwrap();
        assert!(
            write_entry(&root, key, serde_json::to_vec(&lyrics()).unwrap(), &guard()).is_none()
        );
        assert_eq!(fs::read(foreign).unwrap(), b"untouched");
    }

    #[tokio::test]
    async fn bounded_actor_publishes_only_validated_guest_payload() {
        let temp = Temp::new();
        let disk = PublicDisk::start(&temp.0);
        disk.put(Kind::Lyrics, TRACK, ORIGIN, &lyrics(), guard());
        // Bypass the request read budget here only so slow CI disks don't make
        // this actor protocol test flaky. FIFO guarantees write precedes read.
        let (reply, rx) = oneshot::channel();
        assert!(disk
            .tx
            .as_ref()
            .unwrap()
            .try_send(Command::Read {
                key: Key::new(Kind::Lyrics, TRACK).unwrap(),
                origin: ORIGIN.into(),
                guard: guard(),
                reply
            })
            .is_ok());
        let result = tokio::time::timeout(Duration::from_secs(3), rx)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result, Some(lyrics()));
    }
}
