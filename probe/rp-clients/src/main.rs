use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderValue, RANGE, USER_AGENT};
use rustypipe::client::{ClientType, RustyPipe};
use rustypipe::model::AudioStream;

fn url_summary(raw: &str) -> String {
    let Ok(url) = reqwest::Url::parse(raw) else {
        return "invalid-url".into();
    };
    let host = url.host_str().unwrap_or("?");
    let keys: Vec<_> = url.query_pairs().map(|(k, _)| k.into_owned()).collect();
    format!(
        "host={host} itag={:?} keys={}",
        url.query_pairs()
            .find_map(|(k, v)| (k == "itag").then(|| v.into_owned())),
        keys.join(",")
    )
}

async fn probe_stream(
    client: &reqwest::Client,
    rp: &RustyPipe,
    client_type: ClientType,
    stream: &AudioStream,
) -> String {
    let mut headers = HeaderMap::new();
    headers.insert(
        USER_AGENT,
        HeaderValue::from_str(&rp.query().user_agent(client_type)).unwrap(),
    );
    let mut out = Vec::new();
    for (label, range) in [
        ("0", "bytes=0-1023"),
        ("2m", "bytes=2000000-2001023"),
        ("5m", "bytes=5000000-5001023"),
    ] {
        let mut h = headers.clone();
        h.insert(RANGE, HeaderValue::from_str(range).unwrap());
        match client
            .get(&stream.url)
            .headers(h)
            .timeout(Duration::from_secs(15))
            .send()
            .await
        {
            Ok(resp) => {
                let status = resp.status().as_u16();
                let cr = resp
                    .headers()
                    .get("content-range")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("-")
                    .to_string();
                let len = resp.bytes().await.map(|b| b.len()).unwrap_or(0);
                out.push(format!("{label}:{status}/{len}/{cr}"));
            }
            Err(err) => out.push(format!("{label}:ERR({err})")),
        }
    }
    for (label, param) in [
        ("p0", "0-262143"),
        ("p1m", "0-1048575"),
        ("p2m", "0-2097151"),
        ("p4m", "0-4194303"),
        ("p6m", "0-6000000"),
        ("full", "0-6126037"),
        ("o256k", "262144-524287"),
        ("o2m", "2097152-2359295"),
        ("o5m", "5242880-5505023"),
    ] {
        let mut url = reqwest::Url::parse(&stream.url).expect("valid stream url");
        url.query_pairs_mut().append_pair("range", param);
        match client
            .get(url)
            .headers(headers.clone())
            .timeout(Duration::from_secs(20))
            .send()
            .await
        {
            Ok(resp) => {
                let status = resp.status().as_u16();
                let clen = resp
                    .headers()
                    .get("content-length")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("-")
                    .to_string();
                let bytes = resp.bytes().await.unwrap_or_default();
                let len = bytes.len();
                if status == 200 {
                    out.push(format!("{label}:{status}/{len}/cl={clen}"));
                } else {
                    let preview = String::from_utf8_lossy(&bytes[..bytes.len().min(120)])
                        .replace(['\r', '\n'], " ");
                    out.push(format!("{label}:{status}/{len}/cl={clen}/body={preview}"));
                }
            }
            Err(err) => out.push(format!("{label}:ERR({err})")),
        }
    }
    out.join(" ")
}

#[tokio::main]
async fn main() {
    let video_id = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "khnokW3Mw24".to_string());
    let cache = std::env::temp_dir().join(format!("rp-clients-probe-{}", std::process::id()));
    let rp = RustyPipe::builder()
        .storage_dir(&cache)
        .no_reporter()
        .build()
        .expect("build rustypipe");
    println!("video={video_id} cache={}", cache.display());
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    for client in [ClientType::Ios] {
        println!("\n=== {client:?} ===");
        match rp.query().player_from_client(&video_id, client).await {
            Ok(player) => {
                println!(
                    "OK client={:?} streams={} valid_until={}",
                    player.client_type,
                    player.audio_streams.len(),
                    player.valid_until
                );
                for s in &player.audio_streams {
                    println!(
                        "  itag={} bitrate={} mime={} fmt={:?} codec={:?} size={} drm={:?} {}",
                        s.itag,
                        s.bitrate,
                        s.mime,
                        s.format,
                        s.codec,
                        s.size,
                        s.drm_track_type,
                        url_summary(&s.url)
                    );
                }
                if let Some(best) = player
                    .audio_streams
                    .iter()
                    .filter(|s| s.drm_track_type.is_none())
                    .max_by_key(|s| s.bitrate)
                {
                    tokio::time::sleep(Duration::from_secs(6)).await;
                    println!(
                        "  RANGE {}",
                        probe_stream(&http, &rp, client, best).await
                    );
                }
            }
            Err(err) => println!("ERR {err:?}"),
        }
    }
}
