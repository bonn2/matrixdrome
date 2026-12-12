use std::env;

use anyhow::{Context, Result, bail};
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
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Playlist {
    pub id: String,
    pub name: String,
    pub song_count: u64,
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
        let songs = response
            .get("searchResult3")
            .and_then(|result| result.get("song"))
            .ok_or_else(|| anyhow::anyhow!("No songs matched '{query}'"))?;
        first_or_many(songs)
            .and_then(parse_track)
            .ok_or_else(|| anyhow::anyhow!("No songs matched '{query}'"))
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
        let response = self.call("getPlaylist", &[("id", &playlist.id)]).await?;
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
        let response = self
            .call(
                "search3",
                &[
                    ("query", artist_query),
                    ("songCount", "0"),
                    ("albumCount", "0"),
                    ("artistCount", "10"),
                ],
            )
            .await?;
        let artist = response
            .get("searchResult3")
            .and_then(|result| result.get("artist"))
            .and_then(first_or_many)
            .ok_or_else(|| anyhow::anyhow!("No artist matched '{artist_query}'"))?;
        let artist_id = string_field(artist, "id")
            .with_context(|| format!("artist '{artist_query}' has no Subsonic ID"))?;
        let response = self.call("getArtist", &[("id", &artist_id)]).await?;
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
            bail!("No tracks found for artist '{artist_query}'");
        }
        Ok(tracks)
    }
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
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{all_or_many, parse_playlist, parse_track};

    #[test]
    fn parses_single_and_multiple_subsonic_results() {
        let single = json!({"id": "1", "title": "Song", "artist": "Artist"});
        let many = json!([single.clone(), {"id": "2", "title": "Other"}]);

        assert_eq!(parse_track(all_or_many(&single)[0]).unwrap().title, "Song");
        assert_eq!(all_or_many(&many).len(), 2);
    }

    #[test]
    fn parses_playlist_metadata() {
        let playlist = json!({"id": 9, "name": "Favorites", "songCount": 4});
        assert_eq!(
            parse_playlist(&playlist).unwrap(),
            super::Playlist {
                id: "9".to_owned(),
                name: "Favorites".to_owned(),
                song_count: 4
            }
        );
    }
}
