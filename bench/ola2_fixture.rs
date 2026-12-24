//! Release-mode, synthetic-only benchmark module. The runner appends it to a
//! temporary source copy; it is never included by the shipped sidecar.
use super::*;
use std::sync::atomic::AtomicUsize;

#[repr(C)]
struct ProcessMemoryCountersEx {
    cb: u32,
    page_fault_count: u32,
    peak_working_set: usize,
    working_set: usize,
    quota_peak_paged_pool: usize,
    quota_paged_pool: usize,
    quota_peak_nonpaged_pool: usize,
    quota_nonpaged_pool: usize,
    pagefile_usage: usize,
    peak_pagefile: usize,
    private_usage: usize,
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
    // SAFETY: a zero-initialized PROCESS_MEMORY_COUNTERS_EX is the documented
    // input; its pointer remains valid for the synchronous Win32 call.
    let mut counters: ProcessMemoryCountersEx = unsafe { std::mem::zeroed() };
    counters.cb = std::mem::size_of::<ProcessMemoryCountersEx>() as u32;
    assert_ne!(
        unsafe { GetProcessMemoryInfo(GetCurrentProcess(), &mut counters, counters.cb) },
        0
    );
    json!({"privateBytes": counters.private_usage, "workingSetBytes": counters.working_set})
}

fn timing(samples: &mut [f64]) -> Value {
    samples.sort_by(f64::total_cmp);
    json!({"count": samples.len(), "p50Ms": samples[samples.len()/2], "p95Ms": samples[(samples.len()*95).div_ceil(100)-1], "maxMs": samples[samples.len()-1]})
}

fn elapsed(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.0
}

fn synthetic_track(index: usize) -> TrackItem {
    serde_json::from_value(json!({
        "id": format!("synthetic-{index}"), "name": format!("Synthetic track #{index}"),
        "duration": 123, "cover": [], "artists": [{"id": null,"name":"Synthetic artist"}],
        "artist_id": null, "album": {"id":"synthetic-album", "name":"Synthetic album"},
        "view_count": null, "track_type":"track", "track_nr": null, "by_va": false,
    }))
    .unwrap()
}

#[derive(Clone)]
struct LocalRange {
    bytes: Bytes,
    requests: Arc<AtomicUsize>,
}

async fn local_range(State(fixture): State<LocalRange>, headers: HeaderMap) -> Response {
    fixture.requests.fetch_add(1, Ordering::Relaxed);
    let total = fixture.bytes.len() as u64;
    let range = headers
        .get(header::RANGE)
        .and_then(|h| h.to_str().ok())
        .unwrap_or("");
    let (start, end) = parse_byte_range(range, total).expect("fixture requires valid Range");
    let bytes = fixture.bytes.slice(start as usize..=end as usize);
    Response::builder()
        .status(StatusCode::PARTIAL_CONTENT)
        .header(
            header::CONTENT_RANGE,
            format!("bytes {start}-{end}/{total}"),
        )
        .header(header::CONTENT_LENGTH, bytes.len())
        .header(header::CONTENT_TYPE, "audio/mp4")
        .body(Body::from(bytes))
        .unwrap()
}

// The runner uses a fresh process/temp directory for each repetition and sets
// TOKIO_WORKER_THREADS to the requested count, or leaves the default unchanged.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "run explicitly via bench/windows-release.ps1"]
async fn release_fixture() {
    let dir = PathBuf::from(
        std::env::var_os("CIACCO_BENCH_RUN_DIR")
            .expect("runner must supply a unique temporary directory"),
    );
    // Only delete a directory we successfully created exclusively. Refuse a
    // stale directory, a reused PID path, or a directory belonging to someone else.
    std::fs::create_dir(&dir).expect("fixture directory must not already exist");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let fixture_addr = listener.local_addr().unwrap();
    let http = reqwest::Client::builder()
        .proxy(reqwest::Proxy::custom(move |url| {
            if url.scheme() == "http"
                && url.host_str() == Some("127.0.0.1")
                && url.port() == Some(fixture_addr.port())
            {
                None
            } else {
                Some("http://127.0.0.1:1")
            }
        }))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let state = tests::test_app_state(http, dir.clone());
    let epoch = state.auth_generation.load(Ordering::Acquire);
    let idle_memory = memory();
    let raw: Vec<_> = (0..256).map(synthetic_track).collect();
    for item in &raw {
        track_details_cache_put(&state, &item.id, Some(item.clone()));
    }

    // Pure metadata fixtures: no URLs, no provider calls. Enrichment can only
    // hit the preloaded detail entries above, even for deliberately sparse rows.
    let mut sparse = raw.clone();
    for item in &mut sparse {
        item.album = None;
        item.artists.clear();
    }
    assert!(sparse
        .iter()
        .all(|item| matches!(track_details_cache_get(&state, &item.id), Some(Some(_)))));
    let start = Instant::now();
    let cold_rows = enrich_track_items(&state, sparse.clone(), "").await;
    let enrichment_first_ms = elapsed(start);
    assert_eq!(cold_rows.len(), 256);
    assert!(cold_rows.iter().all(|item| !item.album.is_empty()));
    let mut enrich_times = Vec::new();
    for _ in 0..25 {
        let start = Instant::now();
        let rows = enrich_track_items(&state, sparse.clone(), "").await;
        assert_eq!(rows.len(), 256);
        enrich_times.push(elapsed(start));
        std::hint::black_box(rows);
    }

    let search_result = PluginSearchResult {
        items: cold_rows
            .iter()
            .cloned()
            .map(PluginSearchItem::Track)
            .collect(),
        next_page: Some(1),
    };
    let feed = PluginHomeFeed {
        shelves: (0..6)
            .map(|index| PluginHomeShelf {
                id: format!("synthetic-{index}"),
                title: "Synthetic shelf".into(),
                subtitle: String::new(),
                items: search_result.items[index * 24..(index + 1) * 24].to_vec(),
                library: false,
            })
            .collect(),
    };
    let start = Instant::now();
    assert!(home_cache_put(&state, &feed, epoch));
    let home_first_bytes = serde_json::to_vec(&home_cache_get(&state).unwrap())
        .unwrap()
        .len();
    let home_first_ms = elapsed(start);
    let key = "all\x1fsynthetic\x1f0";
    let start = Instant::now();
    search_cache_put(&state, key.into(), &search_result);
    let search_first_bytes = serde_json::to_vec(&search_cache_get(&state, key).unwrap())
        .unwrap()
        .len();
    let search_first_ms = elapsed(start);
    let mut home_times = Vec::new();
    let mut search_times = Vec::new();
    for _ in 0..100 {
        let start = Instant::now();
        let bytes = serde_json::to_vec(&home_cache_get(&state).unwrap()).unwrap();
        assert_eq!(bytes.len(), home_first_bytes);
        std::hint::black_box(bytes);
        home_times.push(elapsed(start));
        let start = Instant::now();
        let bytes = serde_json::to_vec(&search_cache_get(&state, key).unwrap()).unwrap();
        assert_eq!(bytes.len(), search_first_bytes);
        std::hint::black_box(bytes);
        search_times.push(elapsed(start));
    }
    let catalog_memory = memory();

    // Independent buffers force genuine allocation, not 48 references to the
    // same Bytes backing. These are synthetic opaque bytes, not real covers.
    let start = Instant::now();
    for index in 0..48 {
        let now = Instant::now();
        artwork_memory_put(
            &state,
            &format!("synthetic-{index}"),
            CachedArtwork {
                bytes: Bytes::from(vec![index as u8; 1024 * 1024]),
                mime: "image/png".into(),
                at: now,
                last_used: now,
            },
        );
    }
    let artwork_fill_ms = elapsed(start);
    let art_memory = memory();
    let (art_entries, art_bytes): (usize, usize) = {
        let cache = state.artwork_memory.lock().unwrap();
        (
            cache.len(),
            cache.values().map(|image| image.bytes.len()).sum(),
        )
    };
    assert_eq!(art_bytes, ARTWORK_MEMORY_BYTES);
    let mut artwork_hits = Vec::new();
    for _ in 0..100 {
        let start = Instant::now();
        let image = artwork_memory_get(&state, "synthetic-47").unwrap();
        assert_eq!(image.bytes.len(), 1024 * 1024);
        std::hint::black_box(image);
        artwork_hits.push(elapsed(start));
    }

    let bytes = Bytes::from(
        (0..2 * 1024 * 1024)
            .map(|n| (n % 251) as u8)
            .collect::<Vec<_>>(),
    );
    let requests = Arc::new(AtomicUsize::new(0));
    let url = format!("http://{fixture_addr}/audio");
    let app = Router::new()
        .route("/audio", get(local_range))
        .with_state(LocalRange {
            bytes: bytes.clone(),
            requests: requests.clone(),
        });
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let track = Arc::new(ProxyTrack::new("synthetic-range"));
    *track.meta.write().await = Some(AudioMeta {
        total_len: bytes.len() as u64,
        mime: "audio/mp4".into(),
        bitrate: Some(130),
        loudness_db: None,
        duration_ms: None,
    });
    let stream = UpstreamStream {
        url,
        headers: HashMap::new(),
        expires_unix: now_unix() + 3600,
        itag: Some(PREFERRED_AUDIO_ITAG),
        mime: "audio/mp4".into(),
        total_len: bytes.len() as u64,
    };
    *track.primary.write().await = Some(stream.clone());
    *track.secondary.write().await = Some(stream);
    let start = Instant::now();
    let cold_ranges =
        futures_util::future::join_all((0..8).map(|_| next_audio_chunk(&track, &state, 0, 65_535)))
            .await;
    let range_first_batch_ms = elapsed(start);
    for chunk in cold_ranges {
        let (chunk, next) = chunk.unwrap().unwrap();
        assert_eq!(next, 65_536);
        assert_eq!(chunk, bytes.slice(..65_536));
    }
    let range_first_upstream_hits = requests.load(Ordering::Relaxed);
    let mut range_cache_times = Vec::new();
    let mut range_seek_times = Vec::new();
    for _ in 0..25 {
        let start = Instant::now();
        let results = futures_util::future::join_all(
            (0..8).map(|_| next_audio_chunk(&track, &state, 0, 65_535)),
        )
        .await;
        for result in results {
            assert_eq!(result.unwrap().unwrap().0, bytes.slice(..65_536));
        }
        range_cache_times.push(elapsed(start));
        let start = Instant::now();
        let results = futures_util::future::join_all((0..8).map(|index| {
            let offset = 524_288 + index * 65_536;
            next_audio_chunk(&track, &state, offset, offset + 65_535)
        }))
        .await;
        for (index, result) in results.into_iter().enumerate() {
            let offset = 524_288 + index * 65_536;
            assert_eq!(
                result.unwrap().unwrap().0,
                bytes.slice(offset..offset + 65_536)
            );
        }
        range_seek_times.push(elapsed(start));
    }
    let final_memory = memory();
    server.abort();
    drop(state);
    let _ = std::fs::remove_dir_all(&dir);
    println!(
        "OLA2_FIXTURE {}",
        json!({"idle":idle_memory,"afterCatalog":catalog_memory,"afterArtwork":art_memory,"afterRange":final_memory,
       "homeColdMs":home_first_ms,"homeWarm":timing(&mut home_times),"homeBytes":home_first_bytes,
       "searchColdMs":search_first_ms,"searchWarm":timing(&mut search_times),"searchBytes":search_first_bytes,
       "enrichFirstMs":enrichment_first_ms,"enrichWarm":timing(&mut enrich_times),"artworkFillMs":artwork_fill_ms,"artworkEntries":art_entries,"artworkBytes":art_bytes,"artworkWarm":timing(&mut artwork_hits),
       "rangeColdBatchMs":range_first_batch_ms,"rangeFirstUpstreamHits":range_first_upstream_hits,"rangeWarmBatch":timing(&mut range_cache_times),"rangeSeekBatch":timing(&mut range_seek_times),"rangeTotalUpstreamHits":requests.load(Ordering::Relaxed),
       "workers":tokio::runtime::Handle::current().metrics().num_workers()})
    );
}
