use std::{
    collections::{HashMap, VecDeque},
    env,
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, bail};
use rand::seq::SliceRandom;
use reqwest::{Client, Url};
use serde::Deserialize;
use serde_json::{Value, json};

use matrixdrome::command::{Command, ParseError};
use matrixdrome::subsonic::{SubsonicClient, Track};

static TRANSACTION_COUNTER: AtomicU64 = AtomicU64::new(0);

struct Config {
    homeserver: Url,
    user_id: String,
    access_token: String,
    room_id: Option<String>,
    prefix: String,
}

impl Config {
    fn load() -> Result<Self> {
        if Path::new(".env").exists() {
            dotenvy::from_path(".env").context("failed to load .env")?;
        }

        let homeserver = Url::parse(&required_env("MATRIX_HOMESERVER")?)
            .context("MATRIX_HOMESERVER must be a valid URL")?;
        if !matches!(homeserver.scheme(), "http" | "https") {
            bail!("MATRIX_HOMESERVER must use http or https");
        }

        let prefix = env::var("BOT_PREFIX").unwrap_or_else(|_| "!".to_owned());
        if prefix.is_empty() {
            bail!("BOT_PREFIX must not be empty");
        }

        Ok(Self {
            homeserver,
            user_id: required_env("MATRIX_USER_ID")?,
            access_token: required_env("MATRIX_ACCESS_TOKEN")?,
            room_id: env::var("MATRIX_ROOM_ID")
                .ok()
                .filter(|room_id| !room_id.trim().is_empty()),
            prefix,
        })
    }
}

fn required_env(name: &str) -> Result<String> {
    let value = env::var(name).with_context(|| format!("missing required setting {name}"))?;
    if value.trim().is_empty() {
        bail!("required setting {name} must not be empty");
    }
    Ok(value)
}

struct MatrixClient {
    http: Client,
    homeserver: Url,
    access_token: String,
    user_id: String,
}

#[derive(Default)]
struct PlayerState {
    queue: VecDeque<Track>,
    autoplay: bool,
}

impl MatrixClient {
    fn new(config: Config) -> Result<Self> {
        Ok(Self {
            http: Client::builder()
                .build()
                .context("failed to create HTTP client")?,
            homeserver: config.homeserver,
            access_token: config.access_token,
            user_id: config.user_id,
        })
    }

    fn endpoint(&self, segments: &[&str]) -> Result<Url> {
        let mut endpoint = self.homeserver.clone();
        {
            let mut path = endpoint
                .path_segments_mut()
                .map_err(|_| anyhow::anyhow!("homeserver URL cannot be used as a base URL"))?;
            path.pop_if_empty();
            for segment in segments {
                path.push(segment);
            }
        }
        Ok(endpoint)
    }

    async fn whoami(&self) -> Result<WhoAmI> {
        self.http
            .get(self.endpoint(&["_matrix", "client", "v3", "account", "whoami"])?)
            .bearer_auth(&self.access_token)
            .send()
            .await
            .context("Matrix whoami request failed")?
            .error_for_status()
            .context("Matrix rejected the bot access token")?
            .json()
            .await
            .context("invalid Matrix whoami response")
    }

    async fn sync(
        &self,
        since: Option<&str>,
        timeout_ms: u64,
        timeline_limit: u64,
    ) -> Result<SyncResponse> {
        let mut endpoint = self.endpoint(&["_matrix", "client", "v3", "sync"])?;
        {
            let mut query = endpoint.query_pairs_mut();
            query
                .append_pair("timeout", &timeout_ms.to_string())
                .append_pair(
                    "filter",
                    &json!({"room": {"timeline": {"limit": timeline_limit}}}).to_string(),
                );
            if let Some(since) = since {
                query.append_pair("since", since);
            }
        }

        self.http
            .get(endpoint)
            .bearer_auth(&self.access_token)
            .send()
            .await
            .context("Matrix sync request failed")?
            .error_for_status()
            .context("Matrix sync returned an error")?
            .json()
            .await
            .context("invalid Matrix sync response")
    }

    async fn send_message(&self, room_id: &str, body: &str) -> Result<()> {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .context("system clock is before UNIX epoch")?
            .as_millis();
        let transaction_id = format!(
            "matrixdrome-{timestamp}-{}",
            TRANSACTION_COUNTER.fetch_add(1, Ordering::Relaxed)
        );
        self.http
            .put(self.endpoint(&[
                "_matrix",
                "client",
                "v3",
                "rooms",
                room_id,
                "send",
                "m.room.message",
                &transaction_id,
            ])?)
            .bearer_auth(&self.access_token)
            .json(&json!({"msgtype": "m.text", "body": body}))
            .send()
            .await
            .context("failed to send Matrix reply")?
            .error_for_status()
            .context("Matrix rejected the bot reply")?;
        Ok(())
    }
}

#[derive(Deserialize)]
struct WhoAmI {
    user_id: String,
}

#[derive(Deserialize)]
struct SyncResponse {
    next_batch: String,
    #[serde(default)]
    rooms: SyncRooms,
}

#[derive(Default, Deserialize)]
struct SyncRooms {
    #[serde(default)]
    join: HashMap<String, JoinedRoom>,
}

#[derive(Default, Deserialize)]
struct JoinedRoom {
    #[serde(default)]
    timeline: Timeline,
}

#[derive(Default, Deserialize)]
struct Timeline {
    #[serde(default)]
    events: Vec<MatrixEvent>,
}

#[derive(Deserialize)]
struct MatrixEvent {
    #[serde(rename = "type")]
    event_type: String,
    sender: String,
    #[serde(default)]
    content: Value,
}

async fn run() -> Result<()> {
    let config = Config::load()?;
    let room_filter = config.room_id.clone();
    let prefix = config.prefix.clone();
    let client = MatrixClient::new(config)?;
    let subsonic = SubsonicClient::from_env()?;
    let mut players = HashMap::<String, PlayerState>::new();

    let identity = client.whoami().await?;
    if identity.user_id != client.user_id {
        bail!(
            "MATRIX_USER_ID does not match the account for MATRIX_ACCESS_TOKEN (expected {})",
            identity.user_id
        );
    }

    println!("Connected to Matrix as {}", identity.user_id);

    let initial_sync = client.sync(None, 0, 0).await?;
    let mut next_batch = initial_sync.next_batch;

    loop {
        let sync = client.sync(Some(&next_batch), 30_000, 20).await?;
        next_batch = sync.next_batch;

        for (room_id, room) in sync.rooms.join {
            if room_filter
                .as_deref()
                .is_some_and(|allowed| allowed != room_id)
            {
                continue;
            }
            let player = players.entry(room_id.clone()).or_default();

            for event in room.timeline.events {
                if event.event_type != "m.room.message" || event.sender == client.user_id {
                    continue;
                }

                let Some(body) = event.content.get("body").and_then(Value::as_str) else {
                    continue;
                };
                let result = match Command::parse(body, &prefix) {
                    Ok(Some(command)) => {
                        match handle_command(&command, &subsonic, player, &prefix).await {
                            Ok(response) => response,
                            Err(error) => {
                                eprintln!("command failed: {error:#}");
                                format!("Command failed: {error}")
                            }
                        }
                    }
                    Ok(None) => continue,
                    Err(ParseError::MissingArgument(name)) => {
                        format!("Usage: {prefix}{name} <search>")
                    }
                    Err(ParseError::Unknown(_)) | Err(ParseError::Empty) => {
                        format!("Unknown command. Use {prefix}help.")
                    }
                };

                client.send_message(&room_id, &result).await?;
            }
        }
    }
}

async fn handle_command(
    command: &Command,
    subsonic: &SubsonicClient,
    player: &mut PlayerState,
    prefix: &str,
) -> Result<String> {
    let response = match command {
        Command::Play(query) => {
            let track = subsonic.search_track(query).await?;
            let title = display_track(&track);
            player.queue.push_back(track);
            format!("Queued {title}. Live call playback is not connected yet.")
        }
        Command::Next(query) => {
            let track = subsonic.search_track(query).await?;
            let title = display_track(&track);
            player.queue.push_front(track);
            format!("Added {title} to the front of the queue.")
        }
        Command::Disco(artist) => {
            let tracks = subsonic.discography(artist).await?;
            let count = tracks.len();
            player.queue.extend(tracks);
            format!("Queued {count} tracks from {artist}.")
        }
        Command::Queue => {
            if player.queue.is_empty() {
                "The queue is empty.".to_owned()
            } else {
                let tracks = player
                    .queue
                    .iter()
                    .take(10)
                    .enumerate()
                    .map(|(index, track)| format!("{}. {}", index + 1, display_track(track)))
                    .collect::<Vec<_>>()
                    .join("\n");
                let remaining = player.queue.len().saturating_sub(10);
                if remaining > 0 {
                    format!(
                        "Queue ({} tracks):\n{tracks}\n…and {remaining} more.",
                        player.queue.len()
                    )
                } else {
                    format!("Queue ({} tracks):\n{tracks}", player.queue.len())
                }
            }
        }
        Command::Clear => {
            let cleared = player.queue.len();
            player.queue.clear();
            format!("Cleared {cleared} queued tracks.")
        }
        Command::Shuffle => {
            player.queue.make_contiguous().shuffle(&mut rand::rng());
            format!("Shuffled {} queued tracks.", player.queue.len())
        }
        Command::Skip => match player.queue.pop_front() {
            Some(track) => format!(
                "Removed {} from the queue. Live call playback is not connected yet.",
                display_track(&track)
            ),
            None => "The queue is empty.".to_owned(),
        },
        Command::Stop => {
            let stopped = player.queue.len();
            player.queue.clear();
            format!("Stopped and cleared {stopped} queued tracks.")
        }
        Command::ToggleAutoplay => {
            player.autoplay = !player.autoplay;
            format!(
                "Autoplay {}. Automatic track playback is not connected yet.",
                if player.autoplay {
                    "enabled"
                } else {
                    "disabled"
                }
            )
        }
        Command::Playlists => {
            let playlists = subsonic.playlists().await?;
            if playlists.is_empty() {
                "No playlists found.".to_owned()
            } else {
                let list = playlists
                    .iter()
                    .map(|playlist| format!("{} ({} tracks)", playlist.name, playlist.song_count))
                    .collect::<Vec<_>>()
                    .join("\n");
                format!("Available playlists:\n{list}")
            }
        }
        Command::Playlist(name) => {
            let tracks = subsonic.playlist_tracks(name).await?;
            let count = tracks.len();
            player.queue.extend(tracks);
            format!("Queued {count} tracks from playlist {name}.")
        }
        Command::Help => {
            format!(
                "Commands: {prefix}play <search>, {prefix}next <search>, {prefix}disco <artist>, {prefix}queue, {prefix}clear, {prefix}shuffle, {prefix}skip, {prefix}stop, {prefix}autoplay, {prefix}playlists, {prefix}playlist <name>."
            )
        }
    };
    Ok(response)
}

fn display_track(track: &Track) -> String {
    format!("{} — {}", track.artist, track.title)
}

#[tokio::main]
async fn main() {
    if let Err(error) = run().await {
        eprintln!("matrixdrome stopped: {error:#}");
        std::process::exit(1);
    }
}
