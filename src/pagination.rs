//! Deterministic, conservative merging for items repeated across paginated responses.
//!
//! Empty IDs have no identity: every occurrence is retained. For a non-empty ID,
//! duplicate entries merge only when their explicit title/version and credits are
//! compatible. Missing metadata is compatible with a later complete value; two
//! different explicit values describe different rows and are both retained.

use std::collections::HashMap;

use crate::{PluginAlbum, PluginArtist, PluginPlaylist, PluginSearchItem, PluginTrack};

/// Search and radio are candidate sets, not ordered playlist occurrences.
/// Remove only exact raw rows before expensive enrichment; preserve distinct
/// metadata variants, case-sensitive IDs, and unidentified rows.
pub(crate) fn dedup_exact_tracks(
    items: Vec<rustypipe::model::TrackItem>,
) -> Vec<rustypipe::model::TrackItem> {
    let mut output = Vec::<rustypipe::model::TrackItem>::with_capacity(items.len());
    let mut by_id: HashMap<String, Vec<usize>> = HashMap::new();
    for item in items {
        if !item.id.trim().is_empty() {
            let positions = by_id.entry(item.id.clone()).or_default();
            if positions.iter().any(|&index| output[index] == item) {
                continue;
            }
            positions.push(output.len());
        }
        output.push(item);
    }
    output
}

/// An item that can be merged conservatively across page boundaries.
///
/// `same_variant` must distinguish meaningful versions and credits, while
/// `merge_missing` must never overwrite meaningful data with placeholders.
pub(crate) trait MergeItem {
    /// A stable, non-empty ID, or `None` when the occurrence must be retained as-is.
    fn identity(&self) -> Option<String>;
    fn same_variant(&self, other: &Self) -> bool;
    fn completeness(&self) -> usize;
    fn merge_missing(&mut self, fallback: &Self);
}

/// Flattens pages in encounter order and merges equivalent repeated items.
///
/// The first occurrence fixes the output position. The most complete duplicate
/// supplies its values first, with other duplicates filling only missing fields;
/// equal completeness keeps the earlier record. No hash-map iteration affects
/// output order. Empty or whitespace-only IDs are never deduplicated.
pub(crate) fn merge_pages<T, I, J>(pages: I) -> Vec<T>
where
    T: MergeItem,
    I: IntoIterator<Item = J>,
    J: IntoIterator<Item = T>,
{
    let mut output = Vec::new();
    let mut identities: HashMap<String, Vec<usize>> = HashMap::new();

    for item in pages.into_iter().flatten() {
        let Some(identity) = item.identity() else {
            output.push(item);
            continue;
        };

        let equivalent = identities.get(&identity).and_then(|positions| {
            positions
                .iter()
                .copied()
                .find(|&position| output[position].same_variant(&item))
        });
        if let Some(position) = equivalent {
            let current = &mut output[position];
            if item.completeness() > current.completeness() {
                let mut richest = item;
                richest.merge_missing(current);
                *current = richest;
            } else {
                current.merge_missing(&item);
            }
            continue;
        }

        let position = output.len();
        output.push(item);
        identities.entry(identity).or_default().push(position);
    }

    output
}

fn stable_id(raw: &str) -> Option<String> {
    let id = raw.trim();
    (!id.is_empty()).then(|| id.to_string())
}

fn normalized(value: &str) -> Option<String> {
    let normalized = value
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase();
    (!normalized.is_empty()).then_some(normalized)
}

fn normalized_title(title: &str, remote_id: &str) -> Option<String> {
    normalized(title).filter(|title| Some(title.as_str()) != normalized(remote_id).as_deref())
}

fn compatible_text(left: &str, right: &str) -> bool {
    match (normalized(left), normalized(right)) {
        (Some(left), Some(right)) => left == right,
        _ => true,
    }
}

fn compatible_titles(left: &PluginTrack, right: &PluginTrack) -> bool {
    match (
        normalized_title(&left.title, &left.remote_id),
        normalized_title(&right.title, &right.remote_id),
    ) {
        (Some(left), Some(right)) => left == right,
        _ => true,
    }
}

fn normalized_credits(credits: &[String]) -> Option<Vec<String>> {
    let credits = credits
        .iter()
        .filter_map(|credit| normalized(credit))
        .collect::<Vec<_>>();
    (!credits.is_empty()).then_some(credits)
}

fn compatible_credits(left: &[String], right: &[String]) -> bool {
    match (normalized_credits(left), normalized_credits(right)) {
        (Some(left), Some(right)) => left == right,
        _ => true,
    }
}

fn fill_text(current: &mut String, fallback: &str) {
    if current.trim().is_empty() && !fallback.trim().is_empty() {
        current.clear();
        current.push_str(fallback);
    }
}

fn fill_track_title(current: &mut PluginTrack, fallback: &PluginTrack) {
    if normalized_title(&current.title, &current.remote_id).is_none()
        && normalized_title(&fallback.title, &fallback.remote_id).is_some()
    {
        current.title = fallback.title.clone();
    }
}

fn fill_optional_text(current: &mut Option<String>, fallback: &Option<String>) {
    let missing = current
        .as_deref()
        .is_none_or(|value| value.trim().is_empty());
    if missing {
        if let Some(value) = fallback.as_ref().filter(|value| !value.trim().is_empty()) {
            *current = Some(value.clone());
        }
    }
}

fn fill_credits(current: &mut Vec<String>, fallback: &[String]) {
    if normalized_credits(current).is_none() && normalized_credits(fallback).is_some() {
        *current = fallback.to_vec();
    }
}

impl MergeItem for PluginTrack {
    fn identity(&self) -> Option<String> {
        stable_id(&self.remote_id)
    }

    fn same_variant(&self, other: &Self) -> bool {
        compatible_titles(self, other)
            && compatible_credits(&self.artists, &other.artists)
            && compatible_text(&self.album, &other.album)
    }

    fn completeness(&self) -> usize {
        usize::from(normalized_title(&self.title, &self.remote_id).is_some())
            + normalized_credits(&self.artists).map_or(0, |artists| artists.len())
            + usize::from(normalized(&self.album).is_some())
            + usize::from(self.duration_ms > 0)
            + usize::from(
                self.artwork_url
                    .as_deref()
                    .is_some_and(|url| !url.trim().is_empty()),
            )
            + usize::from(
                self.mime_type
                    .as_deref()
                    .is_some_and(|mime| !mime.trim().is_empty()),
            )
            + usize::from(self.bitrate.is_some_and(|bitrate| bitrate > 0))
            + usize::from(self.lossless.is_some())
    }

    fn merge_missing(&mut self, fallback: &Self) {
        fill_track_title(self, fallback);
        fill_credits(&mut self.artists, &fallback.artists);
        fill_text(&mut self.album, &fallback.album);
        if self.duration_ms == 0 {
            self.duration_ms = fallback.duration_ms;
        }
        fill_optional_text(&mut self.artwork_url, &fallback.artwork_url);
        fill_optional_text(&mut self.mime_type, &fallback.mime_type);
        if self.bitrate.is_none_or(|bitrate| bitrate == 0)
            && fallback.bitrate.is_some_and(|bitrate| bitrate > 0)
        {
            self.bitrate = fallback.bitrate;
        }
        if self.lossless.is_none() {
            self.lossless = fallback.lossless;
        }
    }
}

impl MergeItem for PluginAlbum {
    fn identity(&self) -> Option<String> {
        stable_id(&self.remote_id)
    }

    fn same_variant(&self, other: &Self) -> bool {
        compatible_text(&self.title, &other.title)
            && compatible_credits(&self.artists, &other.artists)
    }

    fn completeness(&self) -> usize {
        usize::from(normalized(&self.title).is_some())
            + normalized_credits(&self.artists).map_or(0, |artists| artists.len())
            + usize::from(self.year.is_some())
            + usize::from(
                self.artwork_url
                    .as_deref()
                    .is_some_and(|url| !url.trim().is_empty()),
            )
    }

    fn merge_missing(&mut self, fallback: &Self) {
        fill_text(&mut self.title, &fallback.title);
        fill_credits(&mut self.artists, &fallback.artists);
        if self.year.is_none() {
            self.year = fallback.year;
        }
        fill_optional_text(&mut self.artwork_url, &fallback.artwork_url);
    }
}

impl MergeItem for PluginPlaylist {
    fn identity(&self) -> Option<String> {
        stable_id(&self.remote_id)
    }

    fn same_variant(&self, other: &Self) -> bool {
        compatible_text(&self.title, &other.title)
    }

    fn completeness(&self) -> usize {
        usize::from(normalized(&self.title).is_some())
            + usize::from(self.track_count.is_some())
            + usize::from(
                self.artwork_url
                    .as_deref()
                    .is_some_and(|url| !url.trim().is_empty()),
            )
    }

    fn merge_missing(&mut self, fallback: &Self) {
        fill_text(&mut self.title, &fallback.title);
        if self.track_count.is_none() {
            self.track_count = fallback.track_count;
        }
        fill_optional_text(&mut self.artwork_url, &fallback.artwork_url);
    }
}

impl MergeItem for PluginArtist {
    fn identity(&self) -> Option<String> {
        stable_id(&self.remote_id)
    }

    fn same_variant(&self, other: &Self) -> bool {
        compatible_text(&self.name, &other.name)
    }

    fn completeness(&self) -> usize {
        usize::from(normalized(&self.name).is_some())
            + usize::from(self.subscriber_count.is_some())
            + usize::from(
                self.artwork_url
                    .as_deref()
                    .is_some_and(|url| !url.trim().is_empty()),
            )
    }

    fn merge_missing(&mut self, fallback: &Self) {
        fill_text(&mut self.name, &fallback.name);
        fill_optional_text(&mut self.artwork_url, &fallback.artwork_url);
        if self.subscriber_count.is_none() {
            self.subscriber_count = fallback.subscriber_count;
        }
    }
}

fn typed_identity(kind: &str, identity: Option<String>) -> Option<String> {
    identity.map(|id| {
        let mut typed = String::with_capacity(kind.len() + 1 + id.len());
        typed.push_str(kind);
        typed.push('\0');
        typed.push_str(&id);
        typed
    })
}

impl MergeItem for PluginSearchItem {
    fn identity(&self) -> Option<String> {
        match self {
            Self::Track(item) => typed_identity("track", item.identity()),
            Self::Album(item) => typed_identity("album", item.identity()),
            Self::Playlist(item) => typed_identity("playlist", item.identity()),
            Self::Artist(item) => typed_identity("artist", item.identity()),
        }
    }

    fn same_variant(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Track(left), Self::Track(right)) => left.same_variant(right),
            (Self::Album(left), Self::Album(right)) => left.same_variant(right),
            (Self::Playlist(left), Self::Playlist(right)) => left.same_variant(right),
            (Self::Artist(left), Self::Artist(right)) => left.same_variant(right),
            _ => false,
        }
    }

    fn completeness(&self) -> usize {
        match self {
            Self::Track(item) => item.completeness(),
            Self::Album(item) => item.completeness(),
            Self::Playlist(item) => item.completeness(),
            Self::Artist(item) => item.completeness(),
        }
    }

    fn merge_missing(&mut self, fallback: &Self) {
        match (self, fallback) {
            (Self::Track(current), Self::Track(fallback)) => current.merge_missing(fallback),
            (Self::Album(current), Self::Album(fallback)) => current.merge_missing(fallback),
            (Self::Playlist(current), Self::Playlist(fallback)) => current.merge_missing(fallback),
            (Self::Artist(current), Self::Artist(fallback)) => current.merge_missing(fallback),
            _ => unreachable!("identities prevent merging different search item kinds"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    fn track(id: &str) -> PluginTrack {
        PluginTrack {
            remote_id: id.into(),
            title: id.into(),
            artists: Vec::new(),
            album: String::new(),
            duration_ms: 0,
            artwork_url: None,
            mime_type: None,
            bitrate: None,
            lossless: None,
        }
    }

    fn rich_track(id: &str) -> PluginTrack {
        PluginTrack {
            remote_id: id.into(),
            title: "Song".into(),
            artists: vec!["Artist".into()],
            album: "Album".into(),
            duration_ms: 123_000,
            artwork_url: Some("http://127.0.0.1/artwork/1".into()),
            mime_type: Some("audio/webm".into()),
            bitrate: Some(160_000),
            lossless: Some(false),
        }
    }

    fn snapshot(items: impl serde::Serialize) -> Value {
        serde_json::to_value(items).unwrap()
    }

    #[test]
    fn exact_raw_duplicate_filter_preserves_variants_and_order() {
        let raw: rustypipe::model::TrackItem = serde_json::from_value(json!({
            "id": "CaseSensitive", "name": "Synthetic track", "duration": 123,
            "cover": [], "artists": [], "artist_id": null, "album": null,
            "view_count": null, "track_type": "track", "track_nr": null, "by_va": false
        }))
        .unwrap();
        let mut alternate = raw.clone();
        alternate.name = "Synthetic track (Live)".into();
        let mut case_distinct = raw.clone();
        case_distinct.id = "casesensitive".into();
        let mut unidentified = raw.clone();
        unidentified.id.clear();
        let rows = dedup_exact_tracks(vec![
            raw.clone(),
            alternate.clone(),
            raw.clone(),
            case_distinct.clone(),
            unidentified.clone(),
            unidentified.clone(),
        ]);
        assert_eq!(
            rows,
            vec![
                raw,
                alternate,
                case_distinct,
                unidentified.clone(),
                unidentified
            ]
        );
    }

    #[test]
    fn richest_duplicate_wins_at_the_first_position_in_either_page_order() {
        let sparse = track("same");
        let rich = rich_track("same");
        let forward = merge_pages([vec![sparse.clone()], vec![rich.clone()]]);
        let reverse = merge_pages([vec![rich.clone()], vec![sparse]]);
        assert_eq!(forward.len(), 1);
        assert_eq!(snapshot(&forward), snapshot(&reverse));
        assert_eq!(snapshot(&forward[0]), snapshot(&rich));

        let anchored = merge_pages([
            vec![track("first"), track("same")],
            vec![rich_track("same"), track("last")],
        ]);
        let ids = anchored
            .iter()
            .map(|item| item.remote_id.as_str())
            .collect::<Vec<_>>();
        assert_eq!(ids, ["first", "same", "last"]);
        assert_eq!(anchored[1].title, "Song");
    }

    #[test]
    fn merge_fills_missing_fields_without_replacing_present_values() {
        let mut sparse = track("same");
        sparse.artwork_url = Some(" ".into());
        sparse.mime_type = Some(String::new());
        sparse.bitrate = Some(0);
        sparse.lossless = Some(true);
        let mut complete = rich_track("same");
        complete.lossless = None;
        let merged = merge_pages([vec![sparse], vec![complete]]);
        assert_eq!(merged.len(), 1);
        let item = &merged[0];
        assert_eq!(item.title, "Song");
        assert_eq!(item.artists, ["Artist"]);
        assert_eq!(item.album, "Album");
        assert_eq!(item.duration_ms, 123_000);
        assert_eq!(
            item.artwork_url.as_deref(),
            Some("http://127.0.0.1/artwork/1")
        );
        assert_eq!(item.mime_type.as_deref(), Some("audio/webm"));
        assert_eq!(item.bitrate, Some(160_000));
        // `false` and `true` are information; only `None` is missing.
        assert_eq!(item.lossless, Some(true));
    }

    #[test]
    fn explicit_versions_albums_and_credits_are_not_collapsed() {
        let original = rich_track("same");
        let mut live = original.clone();
        live.title = "Song (Live)".into();
        let mut other_credit = original.clone();
        other_credit.artists = vec!["Featured Artist".into()];
        let mut other_album = original.clone();
        other_album.album = "Live at somewhere".into();
        let merged = merge_pages([vec![original, live, other_credit, other_album]]);
        assert_eq!(merged.len(), 4);
        assert_eq!(merged[0].title, "Song");
        assert_eq!(merged[1].title, "Song (Live)");
        assert_eq!(merged[2].artists, ["Featured Artist"]);
        assert_eq!(merged[3].album, "Live at somewhere");
    }

    #[test]
    fn missing_variant_metadata_merges_but_does_not_unite_two_explicit_variants() {
        let rich = rich_track("same");
        let mut sparse = track("same");
        sparse.title.clear();
        let mut live = rich.clone();
        live.title = "Song (Live)".into();
        let merged = merge_pages([vec![rich, live, sparse]]);
        assert_eq!(merged.len(), 2);
        assert_eq!(merged[0].title, "Song");
        assert_eq!(merged[1].title, "Song (Live)");
    }

    #[test]
    fn empty_ids_and_case_distinct_remote_ids_are_not_equivalent() {
        let merged = merge_pages([vec![
            track(""),
            track(""),
            track("   "),
            track("CaseSensitive"),
            track("casesensitive"),
            track("same"),
            rich_track("same"),
        ]]);
        assert_eq!(merged.len(), 6);
        assert_eq!(merged[0].remote_id, "");
        assert_eq!(merged[1].remote_id, "");
        assert_eq!(merged[2].remote_id, "   ");
        assert_eq!(merged[3].remote_id, "CaseSensitive");
        assert_eq!(merged[4].remote_id, "casesensitive");
        assert_eq!(merged[5].title, "Song");
    }

    #[test]
    fn normalized_duplicate_labels_still_merge() {
        let mut first = rich_track("same");
        first.title = "  SONG  ".into();
        first.artists = vec!["ARTIST".into()];
        let mut second = rich_track("same");
        second.title = "song".into();
        second.artists = vec!["artist".into()];
        second.album.clear();
        second.artwork_url = None;
        let merged = merge_pages([vec![first.clone(), second]]);
        assert_eq!(merged.len(), 1);
        // Equal completeness is settled by encounter order, not hash order.
        assert_eq!(merged[0].title, first.title);
        assert_eq!(merged[0].album, "Album");
    }

    #[test]
    fn search_identities_include_kind_and_merge_each_metadata_shape() {
        let track_item = PluginSearchItem::Track(rich_track("shared"));
        let mut sparse_album = PluginAlbum {
            remote_id: "shared".into(),
            title: "Album".into(),
            artists: Vec::new(),
            year: None,
            artwork_url: None,
        };
        let complete_album = PluginAlbum {
            remote_id: "shared".into(),
            title: "Album".into(),
            artists: vec!["Artist".into()],
            year: Some(2024),
            artwork_url: Some("cover".into()),
        };
        let playlist = PluginSearchItem::Playlist(PluginPlaylist {
            remote_id: "playlist".into(),
            title: String::new(),
            track_count: None,
            artwork_url: None,
        });
        let rich_playlist = PluginSearchItem::Playlist(PluginPlaylist {
            remote_id: "playlist".into(),
            title: "Playlist".into(),
            track_count: Some(12),
            artwork_url: Some("cover".into()),
        });
        let artist = PluginSearchItem::Artist(PluginArtist {
            remote_id: "artist".into(),
            name: "Artist".into(),
            artwork_url: None,
            subscriber_count: None,
        });
        let rich_artist = PluginSearchItem::Artist(PluginArtist {
            remote_id: "artist".into(),
            name: "Artist".into(),
            artwork_url: Some("avatar".into()),
            subscriber_count: Some(42),
        });
        let merged = merge_pages([vec![
            track_item,
            PluginSearchItem::Album(sparse_album.clone()),
            playlist,
            artist,
            PluginSearchItem::Album(complete_album),
            rich_playlist,
            rich_artist,
        ]]);
        assert_eq!(merged.len(), 4);
        assert!(matches!(merged[0], PluginSearchItem::Track(_)));
        assert!(matches!(merged[1], PluginSearchItem::Album(_)));
        assert!(matches!(merged[2], PluginSearchItem::Playlist(_)));
        assert!(matches!(merged[3], PluginSearchItem::Artist(_)));
        assert_eq!(
            snapshot(&merged[1]),
            json!({
                "kind": "album",
                "remoteId": "shared",
                "title": "Album",
                "artists": ["Artist"],
                "year": 2024,
                "artworkUrl": "cover"
            })
        );

        sparse_album.title = "Different explicit album".into();
        let preserved = merge_pages([vec![
            PluginSearchItem::Album(sparse_album),
            PluginSearchItem::Album(PluginAlbum {
                remote_id: "shared".into(),
                title: "Album".into(),
                artists: Vec::new(),
                year: None,
                artwork_url: None,
            }),
        ]]);
        assert_eq!(preserved.len(), 2);
    }
}
