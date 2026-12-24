//! Private Release fixture injected only into isolated temporary source copies.
//! All catalog text and Range bytes are synthetic; real upstream is blackholed.
use super::persistent_cache::{Kind, PublicDisk};
use super::*;
use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

const CORPUS: usize = 24;
const READ_SIZE: usize = 64 * 1024;
const PAIRS: usize = 6;
const TOKEN: &str = "test-token";

#[repr(C)]
struct ProcessMemoryCountersEx {
    cb: u32,
    page_fault_count: u32,
    peak_ws: usize,
    ws: usize,
    quota_peak_paged: usize,
    quota_paged: usize,
    quota_peak_nonpaged: usize,
    quota_nonpaged: usize,
    pagefile: usize,
    peak_pagefile: usize,
    private: usize,
}
#[link(name = "kernel32")]
extern "system" {
    fn GetCurrentProcess() -> *mut std::ffi::c_void;
}
#[link(name = "psapi")]
extern "system" {
    fn GetProcessMemoryInfo(
        process: *mut std::ffi::c_void,
        counters: *mut ProcessMemoryCountersEx,
        cb: u32,
    ) -> i32;
}
fn memory() -> Value {
    // SAFETY: documented Win32 counter layout, valid initialized output buffer.
    let mut c: ProcessMemoryCountersEx = unsafe { std::mem::zeroed() };
    c.cb = std::mem::size_of::<ProcessMemoryCountersEx>() as u32;
    assert_ne!(
        unsafe { GetProcessMemoryInfo(GetCurrentProcess(), &mut c, c.cb) },
        0
    );
    json!({"privateBytes":c.private,"workingSetBytes":c.ws})
}
fn elapsed(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.0
}
fn stats(samples: &mut [f64]) -> Value {
    if samples.is_empty() {
        return json!({"count":0,"p50Ms":null,"p95Ms":null,"maxMs":null});
    }
    samples.sort_by(f64::total_cmp);
    json!({"count":samples.len(),"p50Ms":samples[samples.len()/2],"p95Ms":samples[(samples.len()*95).div_ceil(100)-1],"maxMs":samples[samples.len()-1]})
}
fn run_dir() -> PathBuf {
    PathBuf::from(std::env::var_os("CIACCO_BENCH_RUN_DIR").expect("unique runner directory"))
}
fn artist_id(index: usize) -> String {
    format!("UC{index:022}")
}
fn track_id(index: usize) -> String {
    format!("T{index:010}")
}
fn cover(state: &AppState, index: usize, seed: bool) -> String {
    let source = format!("https://i.ytimg.com/vi/{}/hqdefault.jpg", track_id(index));
    let canonical = valid_artwork_upstream(&source).unwrap().as_str().to_owned();
    let id = artwork_id_for(&canonical);
    let expected = format!(
        "http://{}/v1/artwork/{id}?v={ARTWORK_CACHE_VERSION}",
        public_host_port(state.bind_addr)
    );
    if seed {
        assert_eq!(artwork_proxy_url(state, Some(canonical)).unwrap(), expected);
    }
    expected
}
fn synthetic_artist(state: &AppState, index: usize, seed: bool) -> Value {
    let base = index * 100;
    json!({
        "artist":{"remoteId":artist_id(index),"name":format!("Synthetic Artist {index}"),"artworkUrl":cover(state,base,seed),"subscriberCount":12345+index},
        "description":"Synthetic catalog description for a public artist fixture. ".repeat(9),
        "tracks":(0..16).map(|n|json!({"remoteId":track_id(base+n),"title":format!("Synthetic recording {n}"),"artists":[format!("Synthetic Artist {index}"),"Synthetic collaborator"],"album":format!("Synthetic album {}",n/4),"durationMs":150000+n*1000,"artworkUrl":cover(state,base+n,seed),"lossless":false})).collect::<Vec<_>>(),
        "albums":(0..8).map(|n|json!({"remoteId":format!("MPREsynthetic-{index}-{n}"),"title":format!("Synthetic album {n}"),"artists":[format!("Synthetic Artist {index}")],"year":2020+n,"artworkUrl":cover(state,base+n+25,seed)})).collect::<Vec<_>>(),
        "playlists":(0..4).map(|n|json!({"remoteId":format!("PLsynthetic-{index}-{n}"),"title":format!("Synthetic playlist {n}"),"trackCount":50+n,"artworkUrl":cover(state,base+n+40,seed)})).collect::<Vec<_>>(),
        "similarArtists":(0..6).map(|n|json!({"remoteId":artist_id(index+CORPUS+n),"name":format!("Synthetic related artist {n}"),"subscriberCount":1000+n,"artworkUrl":cover(state,base+n+50,seed)})).collect::<Vec<_>>(),
        "radioId":format!("RDsynthetic-{index}")
    })
}
fn synthetic_lyrics(index: usize) -> Value {
    json!({"body":format!("Synthetic plain text fixture number {index}; this is a test record, not a song.\n").repeat(32),"footer":"Dummy fixture attribution"})
}
fn fixture_client(allowed: Vec<SocketAddr>) -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .proxy(reqwest::Proxy::custom(move |url| {
            let permitted = url.scheme() == "http"
                && url.host_str() == Some("127.0.0.1")
                && url
                    .port()
                    .is_some_and(|port| allowed.iter().any(|addr| addr.port() == port));
            if permitted {
                None
            } else {
                Some("http://127.0.0.1:1")
            }
        }))
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap()
}
fn state_with_disk(dir: PathBuf, http: reqwest::Client, addr: Option<SocketAddr>) -> Arc<AppState> {
    let mut state = tests::test_app_state(http, dir.clone());
    let inner = Arc::get_mut(&mut state).unwrap();
    inner.public_disk = PublicDisk::new(&dir);
    inner.fixture_audio_resolver_attempts = Some(AtomicU64::new(0));
    if let Some(addr) = addr {
        inner.bind_addr = addr;
    }
    state
}
fn origin(state: &AppState) -> String {
    format!("http://{}", public_host_port(state.bind_addr))
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "run via bench/windows-wave5.ps1"]
async fn seed_public_disk() {
    let run = run_dir();
    fs::create_dir(&run).expect("runner must give fresh owned directory");
    let dir = run.join("cache");
    fs::create_dir(&dir).unwrap();
    let state = state_with_disk(dir.clone(), fixture_client(Vec::new()), None);
    let epoch = state.auth_generation.load(Ordering::Acquire);
    let origin = origin(&state);
    let memory_empty = memory();
    let mut cold_artist = Vec::new();
    let mut cold_lyrics = Vec::new();
    for i in 0..CORPUS {
        for (kind, id, samples) in [
            (Kind::Artist, artist_id(i), &mut cold_artist),
            (Kind::Lyrics, track_id(i), &mut cold_lyrics),
        ] {
            let start = Instant::now();
            assert!(state
                .public_disk
                .get(kind, &id, &origin, disk_guest_guard(&state, epoch))
                .await
                .is_none());
            samples.push(elapsed(start));
        }
    }
    let mut write_artist = Vec::new();
    let mut write_lyrics = Vec::new();
    let mut confirmed_artist = Vec::new();
    let mut confirmed_lyrics = Vec::new();
    let mut first_artist = 0;
    let mut first_lyrics = 0;
    let mut retry_artist = 0;
    let mut retry_lyrics = 0;
    for i in 0..CORPUS {
        for (kind, id, value, samples, confirmed, first_verified, retries) in [
            (
                Kind::Artist,
                artist_id(i),
                synthetic_artist(&state, i, true),
                &mut write_artist,
                &mut confirmed_artist,
                &mut first_artist,
                &mut retry_artist,
            ),
            (
                Kind::Lyrics,
                track_id(i),
                synthetic_lyrics(i),
                &mut write_lyrics,
                &mut confirmed_lyrics,
                &mut first_lyrics,
                &mut retry_lyrics,
            ),
        ] {
            let start = Instant::now();
            // Cache puts are intentionally best-effort and return no admission
            // status. Establish the restart corpus by verifying through the
            // real bounded helper, recording every retry and unverified row.
            let mut found = None;
            for attempt in 0..8 {
                if attempt > 0 {
                    *retries += 1;
                }
                state
                    .public_disk
                    .put(kind, &id, &origin, &value, disk_guest_guard(&state, epoch));
                // Allow one late read before another write; a timed-out read
                // may still be waiting behind the actor's accepted write.
                for poll in 0..2 {
                    if poll != 0 {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    if let Some(v) = state
                        .public_disk
                        .get(kind, &id, &origin, disk_guest_guard(&state, epoch))
                        .await
                    {
                        assert_eq!(v, value);
                        found = Some(v);
                        break;
                    }
                }
                if found.is_some() {
                    if attempt == 0 {
                        *first_verified += 1;
                    }
                    break;
                }
            }
            if found.is_some() {
                confirmed.push(i);
                samples.push(elapsed(start));
            }
        }
    }
    let root = dir.join("public-metadata-v1");
    let metadata_bytes: u64 = fs::read_dir(&root)
        .unwrap()
        .map(|e| e.unwrap())
        .filter(|e| e.file_name().to_string_lossy().ends_with(".json"))
        .map(|e| e.metadata().unwrap().len())
        .sum();
    let metadata_entries = fs::read_dir(&root)
        .unwrap()
        .map(|e| e.unwrap())
        .filter(|e| e.file_name().to_string_lossy().ends_with(".json"))
        .count();
    // This manifest is synthetic instrumentation outside the production cache;
    // the restarted process probes only those entries actually verified above.
    fs::write(
        run.join("confirmed-fixture.json"),
        serde_json::to_vec(&json!({"artist":confirmed_artist,"lyrics":confirmed_lyrics})).unwrap(),
    )
    .unwrap();
    println!(
        "OLA5_SEED {}",
        json!({"empty":memory_empty,"seeded":memory(),"coldArtistMiss":stats(&mut cold_artist),"coldLyricsMiss":stats(&mut cold_lyrics),"artistWriteVerify":stats(&mut write_artist),"lyricsWriteVerify":stats(&mut write_lyrics),"metadataEntries":metadata_entries,"metadataBytes":metadata_bytes,"coldArtistMisses":CORPUS,"coldLyricsMisses":CORPUS,"artistPopulation":confirmed_artist.len(),"lyricsPopulation":confirmed_lyrics.len(),"artistFirstPutVerified":first_artist,"lyricsFirstPutVerified":first_lyrics,"artistSeedRetries":retry_artist,"lyricsSeedRetries":retry_lyrics,"artistPopulationMisses":CORPUS-confirmed_artist.len(),"lyricsPopulationMisses":CORPUS-confirmed_lyrics.len()})
    );
}

#[derive(Clone)]
struct LocalRange {
    bytes: Bytes,
    hits: Arc<AtomicUsize>,
    transferred: Arc<AtomicUsize>,
    delay: Arc<AtomicU64>,
}
async fn local_range(State(upstream): State<LocalRange>, headers: HeaderMap) -> Response {
    let total = upstream.bytes.len() as u64;
    let (start, end) = parse_byte_range(
        headers
            .get(header::RANGE)
            .and_then(|h| h.to_str().ok())
            .unwrap_or(""),
        total,
    )
    .expect("valid synthetic upstream range");
    let bytes = upstream.bytes.slice(start as usize..=end as usize);
    upstream.hits.fetch_add(1, AtomicOrdering::Relaxed);
    upstream
        .transferred
        .fetch_add(bytes.len(), AtomicOrdering::Relaxed);
    let delay = upstream.delay.load(Ordering::Relaxed);
    if delay != 0 {
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
    Response::builder()
        .status(StatusCode::PARTIAL_CONTENT)
        .header(
            header::CONTENT_RANGE,
            format!("bytes {start}-{end}/{total}"),
        )
        .header(header::CONTENT_LENGTH, bytes.len().to_string())
        .header(header::CONTENT_TYPE, "audio/mp4")
        .body(Body::from(bytes))
        .unwrap()
}

async fn seed_range(state: &AppState, id: &str, url: &str, len: u64) {
    let track = audio_track_for(state, id).unwrap();
    *track.meta.write().await = Some(AudioMeta {
        total_len: len,
        mime: "audio/mp4".into(),
        bitrate: Some(128),
        loudness_db: None,
        duration_ms: None,
    });
    let stream = UpstreamStream {
        url: url.into(),
        headers: HashMap::new(),
        expires_unix: now_unix() + 3600,
        itag: Some(PREFERRED_AUDIO_ITAG),
        mime: "audio/mp4".into(),
        total_len: len,
    };
    *track.primary.write().await = Some(stream.clone());
    *track.secondary.write().await = Some(stream);
}

async fn trial(
    client: &reqwest::Client,
    state: &AppState,
    base: &str,
    up: &LocalRange,
    url: &str,
    id: &str,
    warm: bool,
) -> (f64, f64, usize, usize, usize, usize) {
    seed_range(state, id, url, up.bytes.len() as u64).await;
    let start_hits = up.hits.load(AtomicOrdering::Relaxed);
    let start_bytes = up.transferred.load(AtomicOrdering::Relaxed);
    let mut warm_ms = 0.0;
    if warm {
        let start = Instant::now();
        let response = client
            .post(format!("{base}/v1/streams/warmup"))
            .bearer_auth(TOKEN)
            .json(&json!({"remoteId":id,"quality":"high"}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.json::<Value>().await.unwrap(),
            json!({"ok":true,"warmedBytes":AUDIO_CHUNK_BYTES})
        );
        warm_ms = elapsed(start);
    }
    let warm_hits = up.hits.load(AtomicOrdering::Relaxed) - start_hits;
    let warm_bytes = up.transferred.load(AtomicOrdering::Relaxed) - start_bytes;
    let start = Instant::now();
    let response = client
        .get(format!("{base}/v1/audio/{id}"))
        .bearer_auth(TOKEN)
        .header(header::RANGE, format!("bytes=0-{}", READ_SIZE - 1))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        response.headers()[header::CONTENT_RANGE].to_str().unwrap(),
        format!("bytes 0-{}/{}", READ_SIZE - 1, up.bytes.len())
    );
    assert_eq!(response.bytes().await.unwrap(), up.bytes.slice(..READ_SIZE));
    let first_ms = elapsed(start);
    let first_hits = up.hits.load(AtomicOrdering::Relaxed) - start_hits - warm_hits;
    let first_bytes = up.transferred.load(AtomicOrdering::Relaxed) - start_bytes - warm_bytes;
    if warm {
        assert_eq!(
            (warm_hits, warm_bytes, first_hits, first_bytes),
            (1, AUDIO_CHUNK_BYTES as usize, 0, 0)
        );
    } else {
        assert_eq!(
            (warm_hits, warm_bytes, first_hits, first_bytes),
            (0, 0, 1, READ_SIZE)
        );
    }
    // Synthetic isolated tracks: don't let capacity or historic LRU affect the next pair.
    state.audio_tracks.lock().unwrap().remove(id);
    (
        warm_ms,
        first_ms,
        warm_hits,
        warm_bytes,
        first_hits,
        first_bytes,
    )
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "run via bench/windows-wave5.ps1"]
async fn release_fixture() {
    let run = run_dir();
    let dir = run.join("cache");
    assert!(dir.is_dir(), "seed process must exit successfully first");
    let confirmed: Value =
        serde_json::from_slice(&fs::read(run.join("confirmed-fixture.json")).unwrap()).unwrap();
    let confirmed_artist: Vec<usize> = serde_json::from_value(confirmed["artist"].clone()).unwrap();
    let confirmed_lyrics: Vec<usize> = serde_json::from_value(confirmed["lyrics"].clone()).unwrap();
    let upstream_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let app_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream_listener.local_addr().unwrap();
    let app_addr = app_listener.local_addr().unwrap();
    let client = fixture_client(vec![upstream_addr, app_addr]);
    let state = state_with_disk(dir.clone(), client.clone(), Some(app_addr));
    let base = format!("http://{app_addr}");
    let app = Router::new()
        .route("/v1/artists/{id}", get(get_artist))
        .route("/v1/lyrics/{id}", get(get_lyrics))
        .route("/v1/streams/warmup", post(warmup_stream))
        .route("/v1/audio/{id}", get(serve_audio))
        .with_state(state.clone());
    let server = tokio::spawn(async move { axum::serve(app_listener, app).await.unwrap() });
    let memory_restart = memory();
    let mut disk_artist = Vec::new();
    let mut disk_lyrics = Vec::new();
    let mut ram_lyrics = Vec::new();
    let mut disk_artist_miss = Vec::new();
    let mut disk_lyrics_miss = Vec::new();
    let mut ram_lyrics_miss = Vec::new();
    let mut artist_hits = 0usize;
    let mut lyrics_hits = 0usize;
    let mut ram_hits = 0usize;
    for i in 0..CORPUS {
        for (eligible, route, id, wanted, samples, misses, hits) in [
            (
                confirmed_artist.contains(&i),
                "artists",
                artist_id(i),
                synthetic_artist(&state, i, false),
                &mut disk_artist,
                &mut disk_artist_miss,
                &mut artist_hits,
            ),
            (
                confirmed_lyrics.contains(&i),
                "lyrics",
                track_id(i),
                synthetic_lyrics(i),
                &mut disk_lyrics,
                &mut disk_lyrics_miss,
                &mut lyrics_hits,
            ),
        ] {
            if !eligible {
                continue;
            }
            let start = Instant::now();
            let response = client
                .get(format!("{base}/v1/{route}/{id}"))
                .bearer_auth(TOKEN)
                .send()
                .await;
            if let Ok(response) = response {
                if response.status().is_success() {
                    let value = response.json::<Value>().await.unwrap();
                    samples.push(elapsed(start));
                    assert_eq!(value, wanted);
                    *hits += 1;
                    continue;
                }
                let _ = response.bytes().await;
            }
            misses.push(elapsed(start));
        }
    }
    let memory_persisted = memory();
    // Proof of RAM-only path: the dedicated public disk cache is renamed inside
    // this owned fixture directory, never removed from a real profile. The
    // second lyrics lookup cannot be a hit from the previously seeded disk.
    fs::rename(
        dir.join("public-metadata-v1"),
        dir.join("public-metadata-disabled"),
    )
    .unwrap();
    for &i in &confirmed_lyrics {
        let start = Instant::now();
        let response = client
            .get(format!("{base}/v1/lyrics/{}", track_id(i)))
            .bearer_auth(TOKEN)
            .send()
            .await;
        if let Ok(response) = response {
            if response.status().is_success() {
                let value = response.json::<Value>().await.unwrap();
                ram_lyrics.push(elapsed(start));
                assert_eq!(value, synthetic_lyrics(i));
                ram_hits += 1;
                continue;
            }
            let _ = response.bytes().await;
        }
        ram_lyrics_miss.push(elapsed(start));
    }
    let memory_ram = memory();
    let up = LocalRange {
        bytes: Bytes::from(
            (0..2 * 1024 * 1024)
                .map(|n| (n % 251) as u8)
                .collect::<Vec<_>>(),
        ),
        hits: Arc::new(AtomicUsize::new(0)),
        transferred: Arc::new(AtomicUsize::new(0)),
        delay: Arc::new(AtomicU64::new(0)),
    };
    let upstream = Router::new()
        .route("/audio", get(local_range))
        .with_state(up.clone());
    let upstream_task =
        tokio::spawn(async move { axum::serve(upstream_listener, upstream).await.unwrap() });
    let upstream_url = format!("http://{upstream_addr}/audio");
    let mut range_results = Vec::new();
    for delay in [0u64, 20] {
        up.delay.store(delay, Ordering::Relaxed);
        let hits_before = up.hits.load(AtomicOrdering::Relaxed);
        let bytes_before = up.transferred.load(AtomicOrdering::Relaxed);
        let mut cold = Vec::new();
        let mut warm = Vec::new();
        let mut warm_total = Vec::new();
        let mut warm_post = Vec::new();
        for pair in 0..PAIRS {
            let sequence = if pair % 2 == 0 {
                [false, true]
            } else {
                [true, false]
            };
            for is_warm in sequence {
                let id = format!("synthetic-{delay}-{pair}-{is_warm}");
                let result = trial(&client, &state, &base, &up, &upstream_url, &id, is_warm).await;
                if is_warm {
                    warm_post.push(result.0);
                    warm.push(result.1);
                    warm_total.push(result.0 + result.1);
                } else {
                    cold.push(result.1);
                }
            }
        }
        let hits = up.hits.load(AtomicOrdering::Relaxed) - hits_before;
        let bytes = up.transferred.load(AtomicOrdering::Relaxed) - bytes_before;
        assert_eq!(hits, PAIRS * 2);
        assert_eq!(bytes, PAIRS * (READ_SIZE + AUDIO_CHUNK_BYTES as usize));
        range_results.push(json!({"artificialDelayMs":delay,"pairs":PAIRS,"coldFirst206":stats(&mut cold),"warmupPost":stats(&mut warm_post),"warmFirst206":stats(&mut warm),"warmupPlusFirst206":stats(&mut warm_total),"upstreamHits":hits,"upstreamBytes":bytes,"coldPerPairHits":1,"coldPerPairBytes":READ_SIZE,"warmupPerPairHits":1,"warmupPerPairBytes":AUDIO_CHUNK_BYTES,"warmFirstPerPairHits":0,"warmFirstPerPairBytes":0}));
    }
    assert_eq!(
        state
            .fixture_audio_resolver_attempts
            .as_ref()
            .unwrap()
            .load(Ordering::SeqCst),
        0
    );
    let memory_range = memory();
    upstream_task.abort();
    server.abort();
    println!(
        "OLA5_FIXTURE {}",
        json!({"restart":memory_restart,"persisted":memory_persisted,"ram":memory_ram,"afterRange":memory_range,"artistDiskRoute":stats(&mut disk_artist),"lyricsDiskRoute":stats(&mut disk_lyrics),"lyricsRamOnlyRoute":stats(&mut ram_lyrics),"artistDiskMissLatency":stats(&mut disk_artist_miss),"lyricsDiskMissLatency":stats(&mut disk_lyrics_miss),"lyricsRamMissLatency":stats(&mut ram_lyrics_miss),"artistDiskHits":artist_hits,"artistDiskMisses":confirmed_artist.len()-artist_hits,"artistPopulation":confirmed_artist.len(),"lyricsDiskHits":lyrics_hits,"lyricsDiskMisses":confirmed_lyrics.len()-lyrics_hits,"lyricsPopulation":confirmed_lyrics.len(),"lyricsRamHits":ram_hits,"lyricsRamMisses":confirmed_lyrics.len()-ram_hits,"range":range_results,"resolverCalls":0})
    );
}
