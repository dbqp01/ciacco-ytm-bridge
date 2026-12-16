use std::time::Duration;

use reqwest::header::{HeaderValue, USER_AGENT};
use rustypipe::client::{ClientType, RustyPipe};

#[tokio::main]
async fn main() {
    let video_id = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "khnokW3Mw24".to_string());
    let cache = std::env::temp_dir().join(format!("rp-isolated-{}", std::process::id()));
    let rp = RustyPipe::builder()
        .storage_dir(&cache)
        .no_reporter()
        .build()
        .expect("build rustypipe");
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let ua = rp.query().user_agent(ClientType::Ios).into_owned();

    let cases: Vec<(&str, Vec<(&str, &str)>)> = vec![
        ("0-1048575", vec![]),
        ("1048576-2097151", vec![]),
        ("2097152-3145727", vec![]),
        ("0-6126037", vec![]),
        ("1048576-2097151 rn=1", vec![("rn", "1")]),
        ("2097152-3145727 rn=2", vec![("rn", "2")]),
        ("header 2m", vec![]),
    ];
    for (label, extra) in cases {
        let player = rp
            .query()
            .player_from_client(&video_id, ClientType::Ios)
            .await
            .expect("player");
        let Some(stream) = player
            .audio_streams
            .iter()
            .filter(|s| s.drm_track_type.is_none())
            .find(|s| s.itag == 251)
            .or_else(|| {
                player
                    .audio_streams
                    .iter()
                    .filter(|s| s.drm_track_type.is_none())
                    .max_by_key(|s| s.size)
            })
        else {
            println!("{label}: no stream");
            continue;
        };
        let mut url = reqwest::Url::parse(&stream.url).unwrap();
        let header_range = label.starts_with("header");
        if !header_range {
            let range = label.split_whitespace().next().unwrap();
            url.query_pairs_mut().append_pair("range", range);
        }
        for (k, v) in &extra {
            url.query_pairs_mut().append_pair(k, v);
        }
        let mut req = http
            .get(url)
            .header(USER_AGENT, HeaderValue::from_str(&ua).unwrap())
            .timeout(Duration::from_secs(30));
        if header_range {
            req = req.header("Range", "bytes=2097152-2359295");
        }
        match req.send().await {
            Ok(resp) => {
                let status = resp.status().as_u16();
                let clen = resp
                    .headers()
                    .get("content-length")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("-")
                    .to_string();
                let len = resp.bytes().await.map(|b| b.len()).unwrap_or(0);
                println!("{label}: {status} bytes={len} content-length={clen}");
            }
            Err(err) => println!("{label}: ERR {err}"),
        }
    }
    let _ = std::fs::remove_dir_all(cache);
}
