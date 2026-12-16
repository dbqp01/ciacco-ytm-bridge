//! Manual probe: prove a YTM bridge stream enters Ciacco's native audio path.
//!
//! Env:
//!   YTM_PROBE_URL       e.g. http://127.0.0.1:47919
//!   YTM_PROBE_TOKEN     bridge bearer token
//!   YTM_PROBE_TRACK     remote track id already resolvable by the bridge
//!   YTM_PROBE_LOCAL_FLAC path to a synthetic local FLAC
//!
//! Run:
//!   cargo test --manifest-path probe/Cargo.toml -- --nocapture
//!   (point CARGO_TARGET_DIR at the Ciacco target dir to reuse build artifacts)

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ciacco_core::audio::decoder::SymphoniaDecoder;
use ciacco_core::audio::HttpStreamOptions;
use ciacco_core::models::{EqSettings, Track};
use ciacco_core::{AppPaths, CiaccoCore, CoreBootConfig, PlayerCommand, SettingsPatch};

struct PrintSink;

impl ciacco_core::EventSink for PrintSink {
    fn emit(&self, event: ciacco_core::CoreEvent) {
        if let ciacco_core::CoreEvent::PlaybackWarning {
            title,
            plugin_id,
            skipped,
            ..
        } = event
        {
            eprintln!("PlaybackWarning [{plugin_id}/{title}] skipped={skipped}");
        }
    }
}

fn wait_for<F: Fn(&ciacco_core::PlayerSnapshot) -> bool>(
    core: &CiaccoCore,
    timeout: Duration,
    predicate: F,
) -> ciacco_core::PlayerSnapshot {
    let deadline = Instant::now() + timeout;
    loop {
        let snap = core.snapshot();
        if predicate(&snap) {
            return snap;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting; last snapshot: {snap:?}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Minimal localhost POST helper so the probe does not pull an HTTP client crate.
fn http_post_json(base: &str, path: &str, token: &str, body: &str) -> String {
    let authority = base
        .trim_start_matches("http://")
        .trim_end_matches('/')
        .to_string();
    let mut stream = TcpStream::connect(&authority).expect("connect bridge");
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: {authority}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    let (head, payload) = raw.split_once("\r\n\r\n").expect("HTTP response");
    assert!(head.starts_with("HTTP/1.1 200"), "unexpected response: {head}");
    payload.to_string()
}

#[test]
fn ytm_bridge_stream_plays_natively_in_queue() {
    let (Ok(base), Ok(token), Ok(track_id), Ok(local_flac)) = (
        std::env::var("YTM_PROBE_URL"),
        std::env::var("YTM_PROBE_TOKEN"),
        std::env::var("YTM_PROBE_TRACK"),
        std::env::var("YTM_PROBE_LOCAL_FLAC"),
    ) else {
        eprintln!("skipping: YTM_PROBE_* env not set");
        return;
    };
    assert!(std::path::Path::new(&local_flac).is_file());

    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = std::env::temp_dir().join(format!("ciacco-ytm-probe-{nanos}"));
    let paths = AppPaths::from_root(&root, root.join("Playlists"));
    let core = CiaccoCore::boot_desktop(
        paths,
        CoreBootConfig {
            enable_audio: true,
            enable_agent_api: false,
            enable_sync: false,
        },
        std::sync::Arc::new(PrintSink),
    )
    .expect("boot desktop core with audio");

    let plugin_dir = root.join("plugin-src");
    std::fs::create_dir_all(&plugin_dir).unwrap();
    std::fs::write(
        plugin_dir.join("manifest.json"),
        serde_json::json!({
            "id": "ytm-probe",
            "name": "YTM Probe",
            "version": "0.1.0",
            "apiVersion": 1,
            "runtime": "http",
            "endpoint": base,
            "capabilities": ["search", "stream"],
            "allowLocalhost": true,
            "configSchema": [
                { "key": "bearerToken", "label": "Token", "type": "string", "secret": true }
            ]
        })
        .to_string(),
    )
    .unwrap();
    core.plugins
        .install_from_dir(&plugin_dir)
        .expect("install probe plugin");
    core.plugins
        .set_config(
            "ytm-probe",
            serde_json::json!({ "bearerToken": token }),
            Some(true),
        )
        .expect("configure probe plugin");

    // Enable EQ so the same DSP chain is active over local + remote audio.
    let mut eq = EqSettings::default();
    eq.enabled = true;
    eq.bands[0] = 3.0;
    core.patch_settings(SettingsPatch {
        eq_enabled: Some(true),
        equalizer: Some(eq),
        ..Default::default()
    })
    .expect("enable EQ");

    let local = Track {
        id: 0,
        path: local_flac.clone(),
        file_name: "local.flac".into(),
        title: "Local Fixture".into(),
        artists: vec!["Ciacco Probe".into()],
        duration_ms: 4_000,
        ..Default::default()
    };
    let remote = Track {
        id: 0,
        path: format!("plugin://ytm-probe/{track_id}"),
        file_name: track_id.clone(),
        title: "Remote YTM Track".into(),
        artists: vec!["Remote".into()],
        ..Default::default()
    };

    println!("queue: local -> remote -> local");
    let started = core
        .player
        .play_queue(vec![local.clone(), remote.clone(), local.clone()], 0)
        .expect("start local track");
    assert!(started.playing && started.queue_len == 3);

    // Local FLAC plays through the engine, position advances, EQ active.
    let snap = wait_for(&core, Duration::from_secs(5), |s| s.position_ms >= 700);
    assert!(snap.playing && !snap.paused && snap.queue_index == 0);
    println!(
        "local flac playing at {} ms (dur {})",
        snap.position_ms, snap.duration_ms
    );

    core.dispatch(PlayerCommand::Pause).unwrap();
    let paused = core.snapshot();
    assert!(paused.paused);
    std::thread::sleep(Duration::from_millis(250));
    let still = core.snapshot();
    assert!(
        still.position_ms.abs_diff(paused.position_ms) < 150,
        "paused position moved: {} -> {}",
        paused.position_ms,
        still.position_ms
    );
    core.dispatch(PlayerCommand::Resume).unwrap();
    let resumed = wait_for(&core, Duration::from_secs(3), |s| {
        !s.paused && s.position_ms > paused.position_ms
    });
    println!("local paused/resumed at {} ms", resumed.position_ms);
    core.dispatch(PlayerCommand::Seek { position_ms: 2000 })
        .unwrap();
    let seeked = wait_for(&core, Duration::from_secs(3), |s| s.position_ms >= 1900);
    println!("local seeked to {} ms", seeked.position_ms);

    // Skip to the remote YTM track: resolution must go through the plugin
    // contract, HTTP Range decode through Symphonia, same engine and EQ.
    core.dispatch(PlayerCommand::Next).unwrap();
    let remote_snap = wait_for(&core, Duration::from_secs(30), |s| {
        s.queue_index == 1 && s.playing && s.position_ms >= 800
    });
    assert!(!remote_snap.paused);
    assert!(
        remote_snap.duration_ms > 60_000,
        "remote MP4 duration not read: {}",
        remote_snap.duration_ms
    );
    let progress = core.audio.get_progress().expect("audio progress");
    println!(
        "remote track playing at {} / {} ms, meters level={:.4}",
        remote_snap.position_ms, remote_snap.duration_ms, progress.level
    );
    assert!(progress.level > 0.0, "meters silent on remote audio");

    core.dispatch(PlayerCommand::Pause).unwrap();
    assert!(core.snapshot().paused);
    core.dispatch(PlayerCommand::Resume).unwrap();
    core.dispatch(PlayerCommand::Seek {
        position_ms: 45_000,
    })
    .unwrap();
    let remote_seek = wait_for(&core, Duration::from_secs(10), |s| s.position_ms >= 44_000);
    println!(
        "remote seeked to {} / {} ms",
        remote_seek.position_ms, remote_seek.duration_ms
    );

    // Advance to the final local row: remote never polluted the queue.
    core.dispatch(PlayerCommand::Next).unwrap();
    let back = wait_for(&core, Duration::from_secs(10), |s| {
        s.queue_index == 2 && s.playing && s.position_ms >= 300
    });
    assert_eq!(back.queue_len, 3);
    println!("back on local row at {} ms — PASS", back.position_ms);

    core.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn ytm_bridge_resolved_stream_decodes_and_seeks() {
    let (Ok(base), Ok(token), Ok(track_id)) = (
        std::env::var("YTM_PROBE_URL"),
        std::env::var("YTM_PROBE_TOKEN"),
        std::env::var("YTM_PROBE_TRACK"),
    ) else {
        eprintln!("skipping: YTM_PROBE_* env not set");
        return;
    };
    let body = format!("{{\"remoteId\":\"{track_id}\",\"quality\":null}}");
    let resolved: serde_json::Value =
        serde_json::from_str(&http_post_json(&base, "/v1/streams/resolve", &token, &body)).unwrap();
    let url = resolved["url"].as_str().expect("resolved url");
    let headers = resolved["headers"]
        .as_object()
        .map(|obj| {
            obj.iter()
                .filter_map(|(k, v)| v.as_str().map(|v| (k.clone(), v.to_string())))
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let opts = HttpStreamOptions {
        headers,
        mime_hint: resolved["mime"].as_str().map(ToOwned::to_owned),
        extension_hint: None,
        internet: None,
    };
    let mut dec = SymphoniaDecoder::open_url(url, opts).expect("open remote media");
    assert!(dec.sample_rate() >= 22_050);
    assert!(dec.channels() >= 1);
    assert!(dec.duration_ms() > 60_000);
    let mut pcm = Vec::new();
    let mut packets = 0;
    while packets < 32 {
        if !dec.decode_next(&mut pcm).expect("decode packet") {
            break;
        }
        assert!(!pcm.is_empty());
        pcm.clear();
        packets += 1;
    }
    assert!(packets >= 8, "decoded only {packets} packets");
    let seeked = dec.seek(30_000).expect("seek remote mp4");
    assert!(
        (29_000..=31_500).contains(&seeked),
        "unexpected seek target {seeked}"
    );
    let mut post = Vec::new();
    assert!(dec.decode_next(&mut post).expect("decode after seek"));
    assert!(!post.is_empty());
    println!(
        "raw decoder: sr={} ch={} dur={} ms, seeked={} ms — PASS",
        dec.sample_rate(),
        dec.channels(),
        dec.duration_ms(),
        seeked
    );
}

#[test]
fn ytm_bridge_sidecar_credential_is_read_by_host() {
    let (Ok(base), Ok(token)) = (
        std::env::var("YTM_PROBE_URL"),
        std::env::var("YTM_PROBE_TOKEN"),
    ) else {
        eprintln!("skipping: YTM_PROBE_* env not set");
        return;
    };
    let root = std::env::temp_dir().join(format!(
        "ciacco-ytm-auto-token-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let dir = root.join("ytm-probe");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("sidecar.json"),
        serde_json::json!({
            "pluginId": "ytm-probe",
            "origin": base.trim_end_matches('/'),
            "token": token
        })
        .to_string(),
    )
    .unwrap();
    std::env::set_var("CIACCO_PLUGIN_TOKEN_DIR", &root);

    let manifest: ciacco_core::plugins::PluginManifest = serde_json::from_value(
        serde_json::json!({
            "id": "ytm-probe",
            "name": "YTM Probe",
            "version": "0.1.0",
            "apiVersion": 1,
            "runtime": "http",
            "endpoint": base.trim_end_matches('/'),
            "capabilities": ["auth", "search"],
            "allowLocalhost": true
        }),
    )
    .unwrap();
    let adapter = ciacco_core::plugins::runtime_http::HttpPluginAdapter::new(
        manifest,
        std::collections::HashMap::new(),
    )
    .expect("adapter with auto token");
    let result = ciacco_core::plugins::PluginProvider::search(&adapter, "daft punk", "track", 0)
        .expect("search authenticated with auto-read token");
    assert!(!result.items.is_empty(), "expected search results");

    std::env::remove_var("CIACCO_PLUGIN_TOKEN_DIR");
    let _ = std::fs::remove_dir_all(&root);
    println!("sidecar credential read by host — PASS");
}

#[test]
fn ytm_bridge_download_and_playlist_import_use_native_library() {
    use ciacco_core::plugins::{PluginPlaylist, PluginSearchItem, PluginTrack};

    let (Ok(base), Ok(token), Ok(track_id)) = (
        std::env::var("YTM_PROBE_URL"),
        std::env::var("YTM_PROBE_TOKEN"),
        std::env::var("YTM_PROBE_TRACK"),
    ) else {
        eprintln!("skipping: YTM_PROBE_* env not set");
        return;
    };
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let root = std::env::temp_dir().join(format!("ciacco-ytm-library-probe-{nanos}"));
    let paths = AppPaths::from_root(&root, root.join("Playlists"));
    let core = CiaccoCore::boot_desktop(
        paths,
        CoreBootConfig {
            enable_audio: false,
            enable_agent_api: false,
            enable_sync: false,
        },
        std::sync::Arc::new(PrintSink),
    )
    .expect("boot core without audio");
    core.patch_settings(SettingsPatch {
        internet_enabled: Some(true),
        ..Default::default()
    })
    .expect("enable network permission");

    let source = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("dist")
        .join("plugin");
    core.plugins
        .install_from_dir(&source)
        .expect("install actual ytm-bridge manifest");
    core.plugins
        .set_config(
            "ytm-bridge",
            serde_json::json!({ "baseUrl": base, "bearerToken": token }),
            Some(true),
        )
        .expect("enable actual ytm-bridge manifest");

    let found = core
        .plugins
        .search("ytm-bridge", "daft punk", "track", 0)
        .expect("search through installed manifest");
    let track = found
        .items
        .into_iter()
        .find_map(|item| match item {
            PluginSearchItem::Track(track) if track.remote_id == track_id => Some(track),
            _ => None,
        })
        .unwrap_or_else(|| PluginTrack {
            remote_id: track_id.clone(),
            title: "Instant Crush (feat. Julian Casablancas)".into(),
            artists: vec!["Daft Punk".into(), "Julian Casablancas".into()],
            album: "Random Access Memories".into(),
            duration_ms: 338_000,
            artwork_url: None,
        });
    let downloaded = core
        .download_plugin_track("ytm-bridge", &track, None)
        .expect("download through installed manifest");
    assert!(downloaded.bytes_written > 100_000);
    assert!(std::path::Path::new(&downloaded.local_path).is_file());
    assert!(
        core.db
            .get_tracks(None)
            .expect("read indexed library")
            .iter()
            .any(|local| local.path == downloaded.local_path),
        "downloaded track was not indexed"
    );

    let playlists = core
        .plugins
        .search("ytm-bridge", "daft punk", "playlist", 0)
        .expect("search playlists");
    let playlist = playlists
        .items
        .into_iter()
        .find_map(|item| match item {
            PluginSearchItem::Playlist(playlist) => Some(playlist),
            _ => None,
        })
        .unwrap_or(PluginPlaylist {
            remote_id: "RDCLAK5uy_n20FRYQXNt1p1wS55Nj2r14IouO5weaYU".into(),
            title: "Presenting Daft Punk".into(),
            track_count: Some(35),
            artwork_url: None,
        });
    let imported = core
        .import_plugin_playlist("ytm-bridge", &playlist.remote_id, Some("E2E Playlist"))
        .expect("import playlist through installed manifest");
    assert_eq!(imported.playlist_name, "E2E Playlist");
    assert!(imported.total_tracks > 0);
    assert!(std::path::Path::new(&imported.playlist_path).is_file());
    assert!(
        imported
            .missing_uris
            .iter()
            .all(|uri| uri.starts_with("plugin://ytm-bridge/")),
        "unexpected missing URI"
    );

    println!(
        "downloaded {} bytes; imported {} tracks ({} remote-only) — PASS",
        downloaded.bytes_written, imported.total_tracks, imported.remote_only
    );
    core.shutdown();
    let _ = std::fs::remove_dir_all(&root);
}
