use std::{
    collections::{HashMap, VecDeque},
    env,
    path::Path,
    sync::Arc,
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, bail};
use rand::seq::SliceRandom;
use reqwest::{Client, Url};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use matrixdrome::audio::LiveKitAudioPublisher;
use matrixdrome::command::{Command, ParseError};
use matrixdrome::rtc::MatrixRtcSession;
use matrixdrome::subsonic::{SubsonicClient, Track};

static TRANSACTION_COUNTER: AtomicU64 = AtomicU64::new(0);

struct Config {
    homeserver: Url,
    user_id: String,
    access_token: String,
    room_id: Option<String>,
    prefix: String,
    device_id: Option<String>,
    rtc_service_url: Option<String>,
    ffmpeg_path: String,
    audio_max_bitrate_kbps: u64,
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
            device_id: optional_env("MATRIX_DEVICE_ID"),
            rtc_service_url: optional_env("MATRIXRTC_SERVICE_URL"),
            ffmpeg_path: env::var("FFMPEG_PATH").unwrap_or_else(|_| "ffmpeg".to_owned()),
            audio_max_bitrate_kbps: parse_audio_max_bitrate_kbps(
                optional_env("AUDIO_MAX_BITRATE_KBPS").as_deref(),
            )?,
        })
    }
}

fn optional_env(name: &str) -> Option<String> {
    env::var(name).ok().filter(|value| !value.trim().is_empty())
}

fn required_env(name: &str) -> Result<String> {
    let value = env::var(name).with_context(|| format!("missing required setting {name}"))?;
    if value.trim().is_empty() {
        bail!("required setting {name} must not be empty");
    }
    Ok(value)
}

fn parse_audio_max_bitrate_kbps(value: Option<&str>) -> Result<u64> {
    let Some(value) = value else {
        return Ok(128);
    };
    let bitrate = value
        .parse::<u64>()
        .context("AUDIO_MAX_BITRATE_KBPS must be an integer")?;
    if !(6..=510).contains(&bitrate) {
        bail!("AUDIO_MAX_BITRATE_KBPS must be between 6 and 510");
    }
    Ok(bitrate)
}

#[derive(Clone)]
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
    worker_running: bool,
    current: Option<String>,
    cancellation: Option<CancellationToken>,
}

#[derive(Clone)]
struct PlaybackConfig {
    device_id: Option<String>,
    rtc_service_url: Option<String>,
    ffmpeg_path: String,
    audio_max_bitrate_kbps: u64,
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
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .map_err(|_| anyhow::anyhow!("failed to install the Rustls AWS-LC crypto provider"))?;

    let config = Config::load()?;
    let room_filter = config.room_id.clone();
    let prefix = config.prefix.clone();
    let playback_config = PlaybackConfig {
        device_id: config.device_id.clone(),
        rtc_service_url: config.rtc_service_url.clone(),
        ffmpeg_path: config.ffmpeg_path.clone(),
        audio_max_bitrate_kbps: config.audio_max_bitrate_kbps,
    };
    let client = MatrixClient::new(config)?;
    let subsonic = SubsonicClient::from_env()?;
    let mut players = HashMap::<String, Arc<Mutex<PlayerState>>>::new();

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
            let player = players
                .entry(room_id.clone())
                .or_insert_with(|| Arc::new(Mutex::new(PlayerState::default())))
                .clone();

            for event in room.timeline.events {
                if event.event_type != "m.room.message" || event.sender == client.user_id {
                    continue;
                }

                let Some(body) = event.content.get("body").and_then(Value::as_str) else {
                    continue;
                };
                let result = match Command::parse(body, &prefix) {
                    Ok(Some(command)) => {
                        match handle_command(
                            &command,
                            &subsonic,
                            player.clone(),
                            &prefix,
                            &room_id,
                            &client,
                            &playback_config,
                        )
                        .await
                        {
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
    player: Arc<Mutex<PlayerState>>,
    prefix: &str,
    room_id: &str,
    matrix: &MatrixClient,
    playback: &PlaybackConfig,
) -> Result<String> {
    let response = match command {
        Command::Play(query) => {
            let track = subsonic.search_track(query).await?;
            let title = display_track(&track);
            player.lock().await.queue.push_back(track);
            format!("Queued {title}.")
        }
        Command::Next(query) => {
            let track = subsonic.search_track(query).await?;
            let title = display_track(&track);
            player.lock().await.queue.push_front(track);
            format!("Added {title} to the front of the queue.")
        }
        Command::Disco(artist) => {
            let tracks = subsonic.discography(artist).await?;
            let count = tracks.len();
            player.lock().await.queue.extend(tracks);
            format!("Queued {count} tracks from {artist}.")
        }
        Command::Queue => {
            let state = player.lock().await;
            if state.queue.is_empty() && state.current.is_none() {
                "The queue is empty.".to_owned()
            } else {
                let mut lines = Vec::new();
                if let Some(current) = &state.current {
                    lines.push(format!("Now playing: {current}"));
                }
                lines.extend(
                    state
                        .queue
                        .iter()
                        .take(10)
                        .enumerate()
                        .map(|(index, track)| format!("{}. {}", index + 1, display_track(track))),
                );
                let remaining = state.queue.len().saturating_sub(10);
                let tracks = lines.join("\n");
                if remaining > 0 {
                    format!(
                        "Queue ({} tracks):\n{tracks}\n…and {remaining} more.",
                        state.queue.len()
                    )
                } else {
                    format!("Queue ({} tracks):\n{tracks}", state.queue.len())
                }
            }
        }
        Command::Clear => {
            let mut state = player.lock().await;
            let cleared = state.queue.len();
            state.queue.clear();
            format!("Cleared {cleared} queued tracks.")
        }
        Command::Shuffle => {
            let mut state = player.lock().await;
            state.queue.make_contiguous().shuffle(&mut rand::rng());
            format!("Shuffled {} queued tracks.", state.queue.len())
        }
        Command::Skip => {
            let mut state = player.lock().await;
            if let Some(current) = &state.current {
                if let Some(cancellation) = &state.cancellation {
                    cancellation.cancel();
                }
                format!("Skipped {current}.")
            } else {
                match state.queue.pop_front() {
                    Some(track) => format!("Removed {} from the queue.", display_track(&track)),
                    None => "The queue is empty.".to_owned(),
                }
            }
        }
        Command::Stop => {
            let mut state = player.lock().await;
            let stopped = state.queue.len();
            state.queue.clear();
            state.autoplay = false;
            if let Some(cancellation) = &state.cancellation {
                cancellation.cancel();
            }
            format!("Stopped playback and cleared {stopped} queued tracks.")
        }
        Command::ToggleAutoplay => {
            let mut state = player.lock().await;
            state.autoplay = !state.autoplay;
            format!(
                "Autoplay {}.",
                if state.autoplay {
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
            player.lock().await.queue.extend(tracks);
            format!("Queued {count} tracks from playlist {name}.")
        }
        Command::Help => {
            format!(
                "Commands: {prefix}play <search>, {prefix}next <search>, {prefix}disco <artist>, {prefix}queue, {prefix}clear, {prefix}shuffle, {prefix}skip, {prefix}stop, {prefix}autoplay, {prefix}playlists, {prefix}playlist <name>."
            )
        }
    };

    if matches!(
        command,
        Command::Play(_)
            | Command::Next(_)
            | Command::Disco(_)
            | Command::Playlist(_)
            | Command::ToggleAutoplay
    ) {
        start_player_if_needed(
            room_id.to_owned(),
            player,
            matrix.clone(),
            subsonic.clone(),
            playback.clone(),
        )
        .await;
    }

    Ok(response)
}

async fn start_player_if_needed(
    room_id: String,
    player: Arc<Mutex<PlayerState>>,
    matrix: MatrixClient,
    subsonic: SubsonicClient,
    playback: PlaybackConfig,
) {
    let should_start = {
        let mut state = player.lock().await;
        if state.worker_running || (state.queue.is_empty() && !state.autoplay) {
            false
        } else {
            state.worker_running = true;
            true
        }
    };
    if !should_start {
        return;
    }

    tokio::spawn(async move {
        loop {
            let result =
                run_playback_session(&room_id, &player, &matrix, &subsonic, &playback).await;
            if let Err(error) = result {
                eprintln!("playback failed in {room_id}: {error:#}");
                let mut state = player.lock().await;
                state.worker_running = false;
                state.current = None;
                state.cancellation = None;
                drop(state);
                if let Err(send_error) = matrix
                    .send_message(&room_id, &format!("Playback failed: {error}"))
                    .await
                {
                    eprintln!("failed to report playback error in {room_id}: {send_error:#}");
                }
                break;
            }

            let mut state = player.lock().await;
            if state.queue.is_empty() && !state.autoplay {
                state.worker_running = false;
                state.current = None;
                state.cancellation = None;
                break;
            }
        }
    });
}

async fn run_playback_session(
    room_id: &str,
    player: &Arc<Mutex<PlayerState>>,
    matrix: &MatrixClient,
    subsonic: &SubsonicClient,
    playback: &PlaybackConfig,
) -> Result<()> {
    let rtc = MatrixRtcSession::join(
        matrix.http.clone(),
        matrix.homeserver.clone(),
        matrix.access_token.clone(),
        &matrix.user_id,
        room_id,
        playback.device_id.as_deref(),
        playback.rtc_service_url.as_deref(),
    )
    .await?;
    let audio = match LiveKitAudioPublisher::connect(
        &rtc.livekit_url,
        &rtc.livekit_jwt,
        playback.audio_max_bitrate_kbps * 1_000,
    )
    .await
    {
        Ok(audio) => audio,
        Err(error) => {
            if let Err(leave_error) = rtc.leave().await {
                bail!("{error:#}; additionally failed to leave MatrixRTC call: {leave_error:#}");
            }
            return Err(error).context("could not connect the LiveKit audio publisher");
        }
    };

    let rtc = Arc::new(rtc);
    let renewal_stop = CancellationToken::new();
    let renewal_abort = CancellationToken::new();
    let renewal_task = tokio::spawn(renew_call_membership(
        Arc::clone(&rtc),
        renewal_stop.clone(),
        renewal_abort.clone(),
    ));
    let playback_result = playback_loop(
        room_id,
        player,
        matrix,
        subsonic,
        playback,
        &audio,
        &renewal_abort,
    )
    .await;
    renewal_stop.cancel();
    let renewal_result = match renewal_task.await {
        Ok(result) => result,
        Err(error) => Err(error).context("MatrixRTC membership renewal task failed"),
    };
    if let Err(error) = audio.disconnect().await {
        eprintln!("failed to disconnect LiveKit in {room_id}: {error:#}");
    }
    if let Err(error) = rtc.leave().await {
        eprintln!("failed to leave MatrixRTC in {room_id}: {error:#}");
    }
    playback_result?;
    renewal_result
}

async fn renew_call_membership(
    rtc: Arc<MatrixRtcSession>,
    stop: CancellationToken,
    abort_playback: CancellationToken,
) -> Result<()> {
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(30 * 60));
    interval.tick().await;
    loop {
        tokio::select! {
            _ = stop.cancelled() => return Ok(()),
            _ = interval.tick() => {
                if let Err(error) = rtc.renew_membership().await {
                    abort_playback.cancel();
                    return Err(error);
                }
            }
        }
    }
}

async fn playback_loop(
    room_id: &str,
    player: &Arc<Mutex<PlayerState>>,
    matrix: &MatrixClient,
    subsonic: &SubsonicClient,
    playback: &PlaybackConfig,
    audio: &LiveKitAudioPublisher,
    renewal_abort: &CancellationToken,
) -> Result<()> {
    loop {
        if renewal_abort.is_cancelled() {
            return Ok(());
        }
        let next = {
            let mut state = player.lock().await;
            if let Some(track) = state.queue.pop_front() {
                Some(track)
            } else if state.autoplay {
                None
            } else {
                return Ok(());
            }
        };
        let track = match next {
            Some(track) => track,
            None => subsonic.random_track().await?,
        };
        let title = display_track(&track);
        let cancellation = renewal_abort.child_token();
        {
            let mut state = player.lock().await;
            if renewal_abort.is_cancelled() {
                state.queue.push_front(track);
                return Ok(());
            }
            state.current = Some(title.clone());
            state.cancellation = Some(cancellation.clone());
        }
        if let Err(error) = matrix
            .send_message(room_id, &format!("Now playing: {title}"))
            .await
        {
            let mut state = player.lock().await;
            state.queue.push_front(track);
            state.current = None;
            state.cancellation = None;
            return Err(error).context("failed to announce the current track");
        }

        let stream = match subsonic.stream(&track).await {
            Ok(stream) => stream,
            Err(error) => {
                player.lock().await.queue.push_front(track);
                return Err(error);
            }
        };
        if renewal_abort.is_cancelled() {
            let mut state = player.lock().await;
            state.queue.push_front(track);
            state.current = None;
            state.cancellation = None;
            return Ok(());
        }
        match audio
            .play_stream(&playback.ffmpeg_path, stream, cancellation)
            .await
        {
            Ok(true) => {}
            Ok(false) => {
                let mut state = player.lock().await;
                if renewal_abort.is_cancelled() {
                    state.queue.push_front(track);
                    state.current = None;
                    state.cancellation = None;
                    return Ok(());
                }
            }
            Err(error) => {
                player.lock().await.queue.push_front(track);
                return Err(error);
            }
        }
        let mut state = player.lock().await;
        state.current = None;
        state.cancellation = None;
    }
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

#[cfg(test)]
mod tests {
    use super::parse_audio_max_bitrate_kbps;

    #[test]
    fn audio_bitrate_defaults_to_normal_stereo_rate() {
        assert_eq!(parse_audio_max_bitrate_kbps(None).unwrap(), 128);
    }

    #[test]
    fn accepts_configured_audio_bitrate_within_supported_range() {
        assert_eq!(parse_audio_max_bitrate_kbps(Some("256")).unwrap(), 256);
        assert_eq!(parse_audio_max_bitrate_kbps(Some("510")).unwrap(), 510);
    }

    #[test]
    fn rejects_invalid_audio_bitrate_values() {
        assert!(parse_audio_max_bitrate_kbps(Some("high")).is_err());
        assert!(parse_audio_max_bitrate_kbps(Some("511")).is_err());
        assert!(parse_audio_max_bitrate_kbps(Some("5")).is_err());
    }
}
