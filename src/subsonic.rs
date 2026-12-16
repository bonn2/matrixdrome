use std::{collections::HashSet, env};

use anyhow::{Context, Result, bail};
use futures_util::{StreamExt, stream};
use md5::{Digest, Md5};
use rand::{Rng, distr::Alphanumeric};
use reqwest::{Client, Url};
use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Track {
    pub id: String,
    pub title: String,
    pub artist: String,
    pub album: String,
    pub duration_seconds: u64,
    pub cover_art: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Artist {
    pub id: String,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Playlist {
    pub id: String,
    pub name: String,
    pub song_count: u64,
    pub duration_seconds: u64,
}

#[derive(Clone, Copy)]
enum AuthMode {
    Token,
    Plaintext,
}

#[derive(Clone)]
pub struct SubsonicClient {
    http: Client,
    server: Url,
    username: String,
    password: String,
    auth_mode: AuthMode,
}

impl SubsonicClient {
    pub fn from_env() -> Result<Self> {
        let server = Url::parse(&required_env("SUBSONIC_SERVER")?)
            .context("SUBSONIC_SERVER must be a valid URL")?;
        if !matches!(server.scheme(), "http" | "https") {
            bail!("SUBSONIC_SERVER must use http or https");
        }

        let auth_mode = match env::var("SUBSONIC_AUTH_MODE")
            .unwrap_or_else(|_| "token".to_owned())
            .to_ascii_lowercase()
            .as_str()
        {
            "token" => AuthMode::Token,
            "plaintext" => AuthMode::Plaintext,
            _ => bail!("SUBSONIC_AUTH_MODE must be 'token' or 'plaintext'"),
        };

        Ok(Self {
            http: Client::builder()
                .build()
                .context("failed to create Subsonic HTTP client")?,
            server,
            username: required_env("SUBSONIC_USER")?,
            password: required_env("SUBSONIC_PASSWORD")?,
            auth_mode,
        })
    }

    fn endpoint(&self, method: &str, params: &[(&str, &str)]) -> Result<Url> {
        let mut endpoint = self.server.clone();
        {
            let mut path = endpoint
                .path_segments_mut()
                .map_err(|_| anyhow::anyhow!("SUBSONIC_SERVER cannot be used as a base URL"))?;
            path.pop_if_empty();
            path.push("rest");
            path.push(&format!("{method}.view"));
        }

        let mut query = endpoint.query_pairs_mut();
        query
            .append_pair("u", &self.username)
            .append_pair("v", "1.16.1")
            .append_pair("c", "matrixdrome")
            .append_pair("f", "json");
        match self.auth_mode {
            AuthMode::Plaintext => {
                query.append_pair("p", &self.password);
            }
            AuthMode::Token => {
                let salt: String = rand::rng()
                    .sample_iter(&Alphanumeric)
                    .take(16)
                    .map(char::from)
                    .collect();
                let digest = Md5::digest(format!("{}{salt}", self.password).as_bytes());
                query
                    .append_pair("t", &format!("{digest:x}"))
                    .append_pair("s", &salt);
            }
        }
        for (name, value) in params {
            query.append_pair(name, value);
        }
        drop(query);
        Ok(endpoint)
    }

    async fn call(&self, method: &str, params: &[(&str, &str)]) -> Result<Value> {
        let endpoint = self.endpoint(method, params)?;
        let response =
            self.http.get(endpoint).send().await.map_err(|_| {
                anyhow::anyhow!("Subsonic request failed before receiving a response")
            })?;
        if !response.status().is_success() {
            bail!("Subsonic request returned HTTP {}", response.status());
        }

        let envelope: Value = response
            .json()
            .await
            .map_err(|_| anyhow::anyhow!("Subsonic returned invalid JSON"))?;
        let response = envelope
            .get("subsonic-response")
            .ok_or_else(|| anyhow::anyhow!("Subsonic response is missing its envelope"))?;
        if response.get("status").and_then(Value::as_str) != Some("ok") {
            let message = response
                .get("error")
                .and_then(|error| error.get("message"))
                .and_then(Value::as_str)
                .unwrap_or("unknown Subsonic API error");
            bail!("Subsonic API error: {message}");
        }
        Ok(response.clone())
    }

    pub async fn search_track(&self, query: &str) -> Result<Track> {
        self.search_tracks(query)
            .await?
            .into_iter()
            .next()
            .with_context(|| format!("No songs matched '{query}'"))
    }

    pub async fn search_tracks(&self, query: &str) -> Result<Vec<Track>> {
        let tracks = self.search_track_query(query).await?;
        if !tracks.is_empty() {
            return Ok(tracks);
        }

        let candidates = self
            .search_track_queries(fallback_track_terms(query))
            .await?;
        let similar = rank_similar_tracks(query, candidates);
        if !similar.is_empty() {
            return Ok(similar);
        }

        let candidates = self
            .search_track_queries(fallback_track_fragments(query))
            .await?;
        Ok(rank_similar_tracks(query, candidates))
    }

    async fn search_track_query(&self, query: &str) -> Result<Vec<Track>> {
        let response = self
            .call(
                "search3",
                &[
                    ("query", query),
                    ("songCount", "10"),
                    ("albumCount", "0"),
                    ("artistCount", "0"),
                ],
            )
            .await?;
        let Some(songs) = response
            .get("searchResult3")
            .and_then(|result| result.get("song"))
        else {
            return Ok(Vec::new());
        };
        Ok(all_or_many(songs)
            .into_iter()
            .filter_map(parse_track)
            .take(10)
            .collect())
    }

    async fn search_track_queries(&self, queries: Vec<String>) -> Result<Vec<Track>> {
        let results = stream::iter(queries)
            .map(|query| async move { self.search_track_query(&query).await })
            .buffer_unordered(4)
            .collect::<Vec<_>>()
            .await;

        let mut seen = HashSet::new();
        let mut tracks = Vec::new();
        for result in results {
            for track in result? {
                if seen.insert(track.id.clone()) {
                    tracks.push(track);
                }
            }
        }
        Ok(tracks)
    }

    pub async fn random_track(&self) -> Result<Track> {
        let response = self.call("getRandomSongs", &[("size", "1")]).await?;
        let songs = response
            .get("randomSongs")
            .and_then(|result| result.get("song"))
            .context("Subsonic returned no random song")?;
        first_or_many(songs)
            .and_then(parse_track)
            .context("Subsonic returned an invalid random song")
    }

    pub async fn stream(&self, track: &Track) -> Result<reqwest::Response> {
        let endpoint = self.endpoint("stream", &[("id", &track.id), ("format", "raw")])?;
        let response = self.http.get(endpoint).send().await.map_err(|_| {
            anyhow::anyhow!("Subsonic audio request failed before receiving a response")
        })?;
        if !response.status().is_success() {
            bail!("Subsonic audio request returned HTTP {}", response.status());
        }
        Ok(response)
    }

    pub async fn cover_art_bytes(&self, cover_id: &str, size: u32) -> Result<Vec<u8>> {
        let endpoint = self
            .endpoint("getCoverArt", &[("id", cover_id), ("size", &size.to_string())])?;
        let response = self.http.get(endpoint).send().await.map_err(|_| {
            anyhow::anyhow!("Subsonic cover art request failed before receiving a response")
        })?;
        if !response.status().is_success() {
            bail!("Subsonic cover art request returned HTTP {}", response.status());
        }
        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .to_owned();
        if content_type.contains("json") || content_type.contains("xml") {
            bail!(
                "Subsonic cover art request returned a {content_type} error envelope instead of image bytes"
            );
        }
        let bytes = response.bytes().await.map_err(|_| {
            anyhow::anyhow!("Subsonic cover art response body could not be read")
        })?;
        Ok(bytes.to_vec())
    }

    pub async fn playlists(&self) -> Result<Vec<Playlist>> {
        let response = self.call("getPlaylists", &[]).await?;
        let Some(items) = response
            .get("playlists")
            .and_then(|playlists| playlists.get("playlist"))
        else {
            return Ok(Vec::new());
        };
        Ok(all_or_many(items)
            .into_iter()
            .filter_map(parse_playlist)
            .collect())
    }

    pub async fn playlist_tracks(&self, name: &str) -> Result<Vec<Track>> {
        let playlist = self
            .playlists()
            .await?
            .into_iter()
            .find(|playlist| playlist.name.eq_ignore_ascii_case(name))
            .with_context(|| format!("playlist '{name}' was not found"))?;
        self.playlist_tracks_by_id(&playlist.id).await
    }

    pub async fn playlist_tracks_by_id(&self, playlist_id: &str) -> Result<Vec<Track>> {
        let response = self.call("getPlaylist", &[("id", playlist_id)]).await?;
        let Some(entries) = response
            .get("playlist")
            .and_then(|playlist| playlist.get("entry"))
        else {
            return Ok(Vec::new());
        };
        Ok(all_or_many(entries)
            .into_iter()
            .filter_map(parse_track)
            .collect())
    }

    pub async fn discography(&self, artist_query: &str) -> Result<Vec<Track>> {
        let artist = self
            .search_artists(artist_query)
            .await?
            .into_iter()
            .next()
            .with_context(|| format!("No artist matched '{artist_query}'"))?;
        self.artist_discography(&artist).await
    }

    pub async fn search_artists(&self, query: &str) -> Result<Vec<Artist>> {
        let response = self.call("getArtists", &[]).await?;
        let Some(indexes) = response
            .get("artists")
            .and_then(|artists| artists.get("index"))
        else {
            return Ok(Vec::new());
        };
        let artists = all_or_many(indexes)
            .into_iter()
            .filter_map(|index| index.get("artist"))
            .flat_map(all_or_many)
            .filter_map(parse_artist)
            .collect();
        Ok(rank_similar_artists(query, artists))
    }

    pub async fn artist_discography(&self, artist: &Artist) -> Result<Vec<Track>> {
        let response = self.call("getArtist", &[("id", &artist.id)]).await?;
        let albums = response
            .get("artist")
            .and_then(|artist| artist.get("album"))
            .map(all_or_many)
            .unwrap_or_default();

        let mut tracks = Vec::new();
        for album in albums {
            let Some(album_id) = string_field(album, "id") else {
                continue;
            };
            let response = self.call("getAlbum", &[("id", &album_id)]).await?;
            if let Some(songs) = response.get("album").and_then(|album| album.get("song")) {
                tracks.extend(all_or_many(songs).into_iter().filter_map(parse_track));
            }
        }
        if tracks.is_empty() {
            bail!("No tracks found for artist '{}'", artist.name);
        }
        Ok(tracks)
    }
}

fn fallback_track_terms(query: &str) -> Vec<String> {
    let normalized_query = normalize_search_text(query);
    let mut seen = HashSet::new();
    let words = query
        .split_whitespace()
        .map(|word| {
            word.chars()
                .filter(|character| character.is_alphanumeric())
                .collect::<String>()
        })
        .filter(|word| !word.is_empty())
        .filter(|word| normalize_search_text(word) != normalized_query)
        .collect::<Vec<_>>();
    let mut terms = Vec::new();

    for phrase_len in (2..=3).rev() {
        for start in 0..words.len().saturating_sub(phrase_len - 1) {
            let phrase = words[start..start + phrase_len].join(" ");
            if seen.insert(normalize_search_text(&phrase)) {
                terms.push(phrase);
            }
        }
    }
    for word in words {
        if word.chars().count() >= 3 && seen.insert(normalize_search_text(&word)) {
            terms.push(word);
        }
    }
    terms.into_iter().take(10).collect()
}

fn fallback_track_fragments(query: &str) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut fragments = Vec::new();
    for word in query.split_whitespace() {
        let normalized = normalize_search_text(word);
        let characters = normalized.chars().collect::<Vec<_>>();
        if characters.len() == 3 {
            for omitted in 0..characters.len() {
                let fragment = characters
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| *index != omitted)
                    .map(|(_, character)| character)
                    .collect::<String>();
                if seen.insert(fragment.clone()) {
                    fragments.push(fragment);
                }
            }
        } else if characters.len() >= 4 {
            for start in 0..=characters.len() - 3 {
                let fragment = characters[start..start + 3].iter().collect::<String>();
                if seen.insert(fragment.clone()) {
                    fragments.push(fragment);
                }
            }
        }
    }
    if fragments.len() <= 8 {
        return fragments;
    }
    (0..8)
        .map(|index| {
            let position = index * (fragments.len() - 1) / 7;
            fragments[position].clone()
        })
        .collect()
}

fn rank_similar_tracks(query: &str, tracks: Vec<Track>) -> Vec<Track> {
    let query = normalize_search_text(query);
    let query_chars = query.chars().collect::<Vec<_>>();
    let threshold = (query_chars.len() / 4).max(1);
    let mut candidates = tracks
        .into_iter()
        .enumerate()
        .filter_map(|(index, track)| {
            let title = normalize_search_text(&track.title);
            let artist = normalize_search_text(&track.artist);
            let album = normalize_search_text(&track.album);
            let artist_title = format!("{artist}{title}");
            let title_artist = format!("{title}{artist}");
            let full_metadata = format!("{artist}{title}{album}");
            let full_metadata_reversed = format!("{title}{album}{artist}");
            let distance = [
                title,
                artist,
                album,
                artist_title,
                title_artist,
                full_metadata,
                full_metadata_reversed,
            ]
            .iter()
            .map(|value| edit_distance(&query_chars, &value.chars().collect::<Vec<_>>()))
            .min()?;
            (distance <= threshold).then_some((distance, index, track))
        })
        .collect::<Vec<_>>();
    candidates.sort_by_key(|(distance, index, _)| (*distance, *index));
    candidates
        .into_iter()
        .take(10)
        .map(|(_, _, track)| track)
        .collect()
}

fn rank_similar_artists(query: &str, artists: Vec<Artist>) -> Vec<Artist> {
    let query = normalize_search_text(query);
    let query_chars = query.chars().collect::<Vec<_>>();
    let threshold = (query_chars.len() / 4).max(1);
    let mut candidates = artists
        .into_iter()
        .enumerate()
        .filter_map(|(index, artist)| {
            let name = normalize_search_text(&artist.name);
            let distance = edit_distance(&query_chars, &name.chars().collect::<Vec<_>>());
            (distance <= threshold).then_some((distance, index, artist))
        })
        .collect::<Vec<_>>();
    candidates.sort_by_key(|(distance, index, _)| (*distance, *index));
    candidates
        .into_iter()
        .take(10)
        .map(|(_, _, artist)| artist)
        .collect()
}

fn normalize_search_text(value: &str) -> String {
    value
        .chars()
        .filter(|character| character.is_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect()
}

fn edit_distance(left: &[char], right: &[char]) -> usize {
    let mut previous = (0..=right.len()).collect::<Vec<_>>();
    for (left_index, left_char) in left.iter().enumerate() {
        let mut current = vec![left_index + 1; right.len() + 1];
        for (right_index, right_char) in right.iter().enumerate() {
            current[right_index + 1] = (previous[right_index + 1] + 1)
                .min(current[right_index] + 1)
                .min(previous[right_index] + usize::from(left_char != right_char));
        }
        previous = current;
    }
    previous[right.len()]
}

fn required_env(name: &str) -> Result<String> {
    let value = env::var(name).with_context(|| format!("missing required setting {name}"))?;
    if value.trim().is_empty() {
        bail!("required setting {name} must not be empty");
    }
    Ok(value)
}

fn all_or_many(value: &Value) -> Vec<&Value> {
    match value {
        Value::Array(values) => values.iter().collect(),
        Value::Object(_) => vec![value],
        _ => Vec::new(),
    }
}

fn first_or_many(value: &Value) -> Option<&Value> {
    match value {
        Value::Array(values) => values.first(),
        Value::Object(_) => Some(value),
        _ => None,
    }
}

fn string_field(value: &Value, key: &str) -> Option<String> {
    value.get(key).and_then(|field| {
        field
            .as_str()
            .map(str::to_owned)
            .or_else(|| field.as_u64().map(|n| n.to_string()))
    })
}

fn parse_track(value: &Value) -> Option<Track> {
    Some(Track {
        id: string_field(value, "id")?,
        title: string_field(value, "title")?,
        artist: string_field(value, "artist").unwrap_or_else(|| "Unknown artist".to_owned()),
        album: string_field(value, "album").unwrap_or_else(|| "Unknown album".to_owned()),
        duration_seconds: value
            .get("duration")
            .and_then(Value::as_u64)
            .unwrap_or_default(),
        cover_art: string_field(value, "coverArt"),
    })
}

fn parse_artist(value: &Value) -> Option<Artist> {
    Some(Artist {
        id: string_field(value, "id")?,
        name: string_field(value, "name")?,
    })
}

fn parse_playlist(value: &Value) -> Option<Playlist> {
    Some(Playlist {
        id: string_field(value, "id")?,
        name: string_field(value, "name")?,
        song_count: value
            .get("songCount")
            .and_then(Value::as_u64)
            .unwrap_or_default(),
        duration_seconds: value
            .get("duration")
            .and_then(Value::as_u64)
            .unwrap_or_default(),
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        all_or_many, fallback_track_fragments, fallback_track_terms, parse_artist, parse_playlist,
        parse_track, rank_similar_tracks,
    };

    #[test]
    fn parses_single_and_multiple_subsonic_results() {
        let single =
            json!({"id": "1", "title": "Song", "artist": "Artist", "coverArt": "art-1"});
        let many = json!([single.clone(), {"id": "2", "title": "Other"}]);

        let parsed = parse_track(all_or_many(&single)[0]).unwrap();
        assert_eq!(parsed.title, "Song");
        assert_eq!(parsed.cover_art.as_deref(), Some("art-1"));
        assert_eq!(all_or_many(&many).len(), 2);
    }

    #[test]
    fn parses_playlist_metadata() {
        let playlist = json!({"id": 9, "name": "Favorites", "songCount": 4, "duration": 1234});
        assert_eq!(
            parse_playlist(&playlist).unwrap(),
            super::Playlist {
                id: "9".to_owned(),
                name: "Favorites".to_owned(),
                song_count: 4,
                duration_seconds: 1234
            }
        );
        let without_duration = json!({"id": 9, "name": "Favorites", "songCount": 4});
        assert_eq!(
            parse_playlist(&without_duration).unwrap().duration_seconds,
            0
        );
    }

    #[test]
    fn parses_artist_metadata() {
        let artist = json!({"id": "17", "name": "Miles Davis"});
        assert_eq!(
            parse_artist(&artist).unwrap(),
            super::Artist {
                id: "17".to_owned(),
                name: "Miles Davis".to_owned()
            }
        );
    }

    #[test]
    fn suggests_tracks_when_a_query_has_a_one_letter_typo() {
        let tracks = vec![super::Track {
            id: "1".to_owned(),
            title: "Smells Like Teen Spirit".to_owned(),
            artist: "Nirvana".to_owned(),
            album: "Nevermind".to_owned(),
            duration_seconds: 301,
            cover_art: None,
        }];
        assert_eq!(
            rank_similar_tracks("Smelps Like Teen Spirit", tracks)[0].title,
            "Smells Like Teen Spirit"
        );
        let reversed = vec![super::Track {
            id: "2".to_owned(),
            title: "All My Loving".to_owned(),
            artist: "The Beatles".to_owned(),
            album: "With the Beatles".to_owned(),
            duration_seconds: 180,
            cover_art: None,
        }];
        assert_eq!(
            rank_similar_tracks("All My Roving The Beatles", reversed)[0].title,
            "All My Loving"
        );
    }

    #[test]
    fn fallback_search_terms_include_adjacent_word_phrases() {
        let terms = fallback_track_terms("the beatles all my roving");
        assert!(terms.contains(&"all my roving".to_owned()));
        assert!(terms.contains(&"all my".to_owned()));
    }

    #[test]
    fn generates_bounded_substring_searches_for_fuzzy_track_fallback() {
        let fragments = fallback_track_fragments("smelps");
        assert!(fragments.contains(&"sme".to_owned()));
        assert!(fragments.len() <= 8);
    }
}
