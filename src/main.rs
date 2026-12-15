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
use matrixdrome::subsonic::{Artist, Playlist, SubsonicClient, Track};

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
    pending_selection: Option<PendingSelection>,
    autoplay: bool,
    worker_running: bool,
    current: Option<Track>,
    cancellation: Option<CancellationToken>,
    cover_cache: HashMap<String, String>,
}

enum PendingSelection {
    Tracks { tracks: Vec<Track>, add_next: bool },
    Artists(Vec<Artist>),
    Playlists(Vec<Playlist>),
}

impl PendingSelection {
    fn len(&self) -> usize {
        match self {
            Self::Tracks { tracks, .. } => tracks.len(),
            Self::Artists(artists) => artists.len(),
            Self::Playlists(playlists) => playlists.len(),
        }
    }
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

    async fn send_formatted_message(
        &self,
        room_id: &str,
        body: &str,
        html: Option<&str>,
    ) -> Result<()> {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .context("system clock is before UNIX epoch")?
            .as_millis();
        let transaction_id = format!(
            "matrixdrome-{timestamp}-{}",
            TRANSACTION_COUNTER.fetch_add(1, Ordering::Relaxed)
        );
        let mut content = json!({"msgtype": "m.text", "body": body});
        if let Some(html) = html {
            content["format"] = json!("org.matrix.custom.html");
            content["formatted_body"] = json!(html);
        }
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
            .json(&content)
            .send()
            .await
            .context("failed to send Matrix reply")?
            .error_for_status()
            .context("Matrix rejected the bot reply")?;
        Ok(())
    }

    async fn upload_media(&self, bytes: &[u8], content_type: &str, filename: &str) -> Result<String> {
        let mut url = self.endpoint(&["_matrix", "media", "v3", "upload"])?;
        url.query_pairs_mut().append_pair("filename", filename);
        let response = self
            .http
            .post(url)
            .bearer_auth(&self.access_token)
            .header(reqwest::header::CONTENT_TYPE, content_type)
            .body(bytes.to_vec())
            .send()
            .await
            .context("Matrix media upload request failed")?
            .error_for_status()
            .context("Matrix rejected the media upload")?
            .json::<Value>()
            .await
            .context("invalid Matrix media upload response")?;
        response
            .get("content_uri")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .context("Matrix media upload response is missing content_uri")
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
                    Err(ParseError::InvalidArgument("pick")) => {
                        format!("Usage: {prefix}pick <positive result number>")
                    }
                    Err(ParseError::InvalidArgument(name)) => {
                        format!("Invalid argument for {prefix}{name}.")
                    }
                    Err(ParseError::Unknown(_)) | Err(ParseError::Empty) => {
                        format!("Unknown command. Use {prefix}help.")
                    }
                };

                let html = format_reply_html(&result);
                client
                    .send_formatted_message(&room_id, &result, Some(&html))
                    .await?;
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
    let mut should_start_player = false;
    let response = match command {
        Command::Play(query) | Command::Next(query) => {
            let add_next = matches!(command, Command::Next(_));
            let results = subsonic.search_tracks(query).await?;
            let (response, start_player) =
                present_track_results(&player, query, results, prefix, add_next).await;
            should_start_player = start_player;
            response
        }
        Command::Pick(selection) => {
            let (response, start_player) =
                pick_result(*selection, &player, subsonic, prefix).await?;
            should_start_player = start_player;
            response
        }
        Command::Disco(artist) => {
            let artists = subsonic.search_artists(artist).await?;
            if let Some(index) = unique_name_match(
                artist,
                artists.iter().map(|candidate| candidate.name.as_str()),
            ) {
                let artist = &artists[index];
                let tracks = subsonic.artist_discography(artist).await?;
                let count = tracks.len();
                player.lock().await.queue.extend(tracks);
                should_start_player = true;
                format!("Queued {count} tracks from {}.", artist.name)
            } else if artists.is_empty() {
                player.lock().await.pending_selection = None;
                format!("No similar artists found for '{artist}'.")
            } else {
                let response = format_artist_results(&artists, prefix);
                player.lock().await.pending_selection = Some(PendingSelection::Artists(artists));
                response
            }
        }
        Command::Queue => {
            let state = player.lock().await;
            if state.queue.is_empty() && state.current.is_none() {
                "The queue is empty.".to_owned()
            } else {
                let mut lines = Vec::new();
                if let Some(current) = &state.current {
                    lines.push(format!("Now playing: {}", display_track(current)));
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
                format!("Skipped {}.", display_track(current))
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
            let playlists = similar_playlists(name, subsonic.playlists().await?);
            if let Some(index) = unique_name_match(
                name,
                playlists.iter().map(|playlist| playlist.name.as_str()),
            ) {
                let playlist = &playlists[index];
                let tracks = subsonic.playlist_tracks_by_id(&playlist.id).await?;
                if tracks.is_empty() {
                    return Ok(format!("Playlist {} is empty.", playlist.name));
                }
                let count = tracks.len();
                player.lock().await.queue.extend(tracks);
                should_start_player = true;
                format!("Queued {count} tracks from playlist {}.", playlist.name)
            } else if playlists.is_empty() {
                player.lock().await.pending_selection = None;
                format!("No similar playlists found for '{name}'.")
            } else {
                let response = format_playlist_results(&playlists, prefix);
                player.lock().await.pending_selection =
                    Some(PendingSelection::Playlists(playlists));
                response
            }
        }
        Command::Help => {
            format!(
                "Commands: {prefix}play <track search>, {prefix}next <track search>, {prefix}disco <artist>, {prefix}playlist <name>, {prefix}pick <number>, {prefix}queue, {prefix}clear, {prefix}shuffle, {prefix}skip, {prefix}stop, {prefix}autoplay, {prefix}playlists."
            )
        }
    };

    if matches!(command, Command::ToggleAutoplay) {
        should_start_player = true;
    }

    if should_start_player {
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

async fn present_track_results(
    player: &Arc<Mutex<PlayerState>>,
    query: &str,
    tracks: Vec<Track>,
    prefix: &str,
    add_next: bool,
) -> (String, bool) {
    if tracks.is_empty() {
        player.lock().await.pending_selection = None;
        return ("No matching tracks found.".to_owned(), false);
    }

    let mut state = player.lock().await;
    if let Some(index) = unique_exact_match(query, &tracks) {
        let track = tracks[index].clone();
        let title = display_track(&track);
        state.pending_selection = None;
        if add_next {
            state.queue.push_front(track);
            (
                format!("Exact match; added {title} to the front of the queue."),
                true,
            )
        } else {
            state.queue.push_back(track);
            (format!("Exact match; queued {title}."), true)
        }
    } else {
        let response = format_search_results(&tracks, prefix, add_next);
        state.pending_selection = Some(PendingSelection::Tracks { tracks, add_next });
        (response, false)
    }
}

async fn pick_result(
    selection: usize,
    player: &Arc<Mutex<PlayerState>>,
    subsonic: &SubsonicClient,
    prefix: &str,
) -> Result<(String, bool)> {
    let pending = {
        let mut state = player.lock().await;
        let Some(pending) = state.pending_selection.take() else {
            return Ok((
                format!(
                    "There are no pending results. Use {prefix}play, {prefix}next, {prefix}disco, or {prefix}playlist first."
                ),
                false,
            ));
        };
        if selection > pending.len() {
            let result_count = pending.len();
            state.pending_selection = Some(pending);
            return Ok((format!("Choose a result from 1 to {result_count}."), false));
        }
        pending
    };

    match pending {
        PendingSelection::Tracks {
            mut tracks,
            add_next,
        } => {
            let track = tracks.remove(selection - 1);
            let title = display_track(&track);
            let mut state = player.lock().await;
            if add_next {
                state.queue.push_front(track);
                Ok((format!("Added {title} to the front of the queue."), true))
            } else {
                state.queue.push_back(track);
                Ok((format!("Queued {title}."), true))
            }
        }
        PendingSelection::Artists(mut artists) => {
            let artist = artists.remove(selection - 1);
            let tracks = subsonic.artist_discography(&artist).await?;
            let count = tracks.len();
            player.lock().await.queue.extend(tracks);
            Ok((format!("Queued {count} tracks from {}.", artist.name), true))
        }
        PendingSelection::Playlists(mut playlists) => {
            let playlist = playlists.remove(selection - 1);
            let tracks = subsonic.playlist_tracks_by_id(&playlist.id).await?;
            if tracks.is_empty() {
                return Ok((format!("Playlist {} is empty.", playlist.name), false));
            }
            let count = tracks.len();
            player.lock().await.queue.extend(tracks);
            Ok((
                format!("Queued {count} tracks from playlist {}.", playlist.name),
                true,
            ))
        }
    }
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
                let message = format!("Playback failed: {error}");
                let html = format_reply_html(&message);
                if let Err(send_error) = matrix
                    .send_formatted_message(&room_id, &message, Some(&html))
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
            state.current = Some(track.clone());
            state.cancellation = Some(cancellation.clone());
        }
        let cover_mxc = {
            let mut state = player.lock().await;
            match cover_mxc_for_track(subsonic, matrix, &mut state.cover_cache, &track).await {
                Some(uri) => Some(uri),
                None => fallback_cover_mxc(matrix, &mut state.cover_cache).await,
            }
        };
        let html = format_now_playing_html(&track, cover_mxc.as_deref());
        if let Err(error) = matrix
            .send_formatted_message(room_id, &format!("Now playing: {title}"), Some(&html))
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

fn html_escape(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for character in value.chars() {
        match character {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&#39;"),
            other => escaped.push(other),
        }
    }
    escaped
}

fn format_now_playing_html(track: &Track, cover_mxc: Option<&str>) -> String {
    let artist = html_escape(&track.artist);
    let title = html_escape(&track.title);
    let album = html_escape(&track.album);
    let details = format!("<b>{artist}</b><br><i>{title}</i><br><em>{album}</em>");
    match cover_mxc {
        Some(uri) => format!(
            r#"<b>🎵 Now playing</b><br><table><tr><td><img src="{uri}" width="96" height="96" alt="Album cover"></td><td>{details}</td></tr></table>"#
        ),
        None => format!("<b>🎵 Now playing</b><br>{details}"),
    }
}

fn format_reply_html(body: &str) -> String {
    let mut lines = body.lines();
    let Some(first) = lines.next() else {
        return html_escape(body);
    };
    let header = if first.ends_with(':') {
        format!("<b>{}</b>", html_escape(first))
    } else {
        html_escape(first)
    };
    let rest = lines.map(html_escape).collect::<Vec<_>>().join("<br>");
    if rest.is_empty() {
        header
    } else {
        format!("{header}<br>{rest}")
    }
}

async fn cover_mxc_for_track(
    subsonic: &SubsonicClient,
    matrix: &MatrixClient,
    cache: &mut HashMap<String, String>,
    track: &Track,
) -> Option<String> {
    let Some(cover_id) = track.cover_art.as_deref() else {
        eprintln!(
            "no coverArt id on track '{}' — using fallback art for the announcement",
            track.title
        );
        return None;
    };
    if let Some(uri) = cache.get(cover_id) {
        return Some(uri.clone());
    }
    let bytes = match subsonic.cover_art_bytes(cover_id, 300).await {
        Ok(bytes) => bytes,
        Err(error) => {
            eprintln!("cover art fetch failed for {cover_id}: {error:#}");
            return None;
        }
    };
    let content_type = if bytes.starts_with(&[0x89, b'P', b'N', b'G']) {
        "image/png"
    } else {
        "image/jpeg"
    };
    let uri = match matrix.upload_media(&bytes, content_type, "cover.jpg").await {
        Ok(uri) => uri,
        Err(error) => {
            eprintln!("cover art upload failed for {cover_id}: {error:#}");
            return None;
        }
    };
    eprintln!("uploaded cover art {cover_id} as {uri}");
    cache.insert(cover_id.to_owned(), uri.clone());
    Some(uri)
}

const FALLBACK_COVER_PNG: &[u8] = include_bytes!("../assets/no-cover-art.png");
const FALLBACK_COVER_CACHE_KEY: &str = "\u{0}fallback-cover";

async fn fallback_cover_mxc(
    matrix: &MatrixClient,
    cache: &mut HashMap<String, String>,
) -> Option<String> {
    if let Some(uri) = cache.get(FALLBACK_COVER_CACHE_KEY) {
        return Some(uri.clone());
    }
    let content_type = if FALLBACK_COVER_PNG.starts_with(&[0x89, b'P', b'N', b'G']) {
        "image/png"
    } else {
        "image/jpeg"
    };
    let uri = matrix
        .upload_media(FALLBACK_COVER_PNG, content_type, "no-cover-art.png")
        .await
        .ok()?;
    eprintln!("using the bundled disc icon as filler cover art: {uri}");
    cache.insert(FALLBACK_COVER_CACHE_KEY.to_owned(), uri.clone());
    Some(uri)
}

fn unique_exact_match(query: &str, tracks: &[Track]) -> Option<usize> {
    let query = normalize_search_text(query);
    let mut exact_matches = tracks.iter().enumerate().filter(|(_, track)| {
        normalize_search_text(&track.title) == query
            || normalize_search_text(&format!("{} {}", track.artist, track.title)) == query
            || normalize_search_text(&format!("{} {}", track.title, track.artist)) == query
    });
    let (index, _) = exact_matches.next()?;
    exact_matches.next().is_none().then_some(index)
}

fn unique_name_match<'a>(query: &str, names: impl Iterator<Item = &'a str>) -> Option<usize> {
    let query = normalize_search_text(query);
    let mut exact_matches = names
        .enumerate()
        .filter(|(_, name)| normalize_search_text(name) == query);
    let (index, _) = exact_matches.next()?;
    exact_matches.next().is_none().then_some(index)
}

fn similar_playlists(query: &str, playlists: Vec<Playlist>) -> Vec<Playlist> {
    let normalized_query = normalize_search_text(query);
    if normalized_query.is_empty() {
        return Vec::new();
    }
    let query_chars = normalized_query.chars().collect::<Vec<_>>();
    let mut candidates = playlists
        .into_iter()
        .enumerate()
        .filter_map(|(index, playlist)| {
            let normalized_name = normalize_search_text(&playlist.name);
            let name_chars = normalized_name.chars().collect::<Vec<_>>();
            let distance = edit_distance(&query_chars, &name_chars);
            let threshold = (query_chars.len().max(name_chars.len()) / 3).max(2);
            (normalized_name.contains(&normalized_query)
                || normalized_query.contains(&normalized_name)
                || distance <= threshold)
                .then_some((distance, index, playlist))
        })
        .collect::<Vec<_>>();
    candidates.sort_by_key(|(distance, index, _)| (*distance, *index));
    candidates
        .into_iter()
        .take(10)
        .map(|(_, _, playlist)| playlist)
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

fn normalize_search_text(value: &str) -> String {
    value
        .chars()
        .filter(|character| character.is_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect()
}

fn format_search_results(tracks: &[Track], prefix: &str, add_next: bool) -> String {
    let results = tracks
        .iter()
        .enumerate()
        .map(|(index, track)| {
            format!(
                "{}. {} — {} ({})",
                index + 1,
                track.artist,
                track.title,
                track.album
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    let action = if add_next { "add it next" } else { "queue it" };
    format!("Search results:\n{results}\nChoose a track to {action} with {prefix}pick <number>.")
}

fn format_artist_results(artists: &[Artist], prefix: &str) -> String {
    let results = artists
        .iter()
        .enumerate()
        .map(|(index, artist)| format!("{}. {}", index + 1, artist.name))
        .collect::<Vec<_>>()
        .join("\n");
    format!("Similar artists:\n{results}\nChoose an artist with {prefix}pick <number>.")
}

fn format_playlist_results(playlists: &[Playlist], prefix: &str) -> String {
    let results = playlists
        .iter()
        .enumerate()
        .map(|(index, playlist)| {
            format!(
                "{}. {} ({} tracks)",
                index + 1,
                playlist.name,
                playlist.song_count
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    format!("Similar playlists:\n{results}\nChoose a playlist with {prefix}pick <number>.")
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
    use super::{
        format_now_playing_html, format_reply_html, html_escape, parse_audio_max_bitrate_kbps,
        similar_playlists, unique_exact_match, unique_name_match,
    };
    use matrixdrome::subsonic::{Playlist, Track};

    fn track(id: &str, artist: &str, title: &str) -> Track {
        Track {
            id: id.to_owned(),
            title: title.to_owned(),
            artist: artist.to_owned(),
            album: "Album".to_owned(),
            duration_seconds: 180,
            cover_art: None,
        }
    }

    #[test]
    fn detects_a_unique_exact_title_or_artist_title_match() {
        let tracks = [
            track("1", "Miles Davis", "Blue in Green"),
            track("2", "Miles Davis", "So What"),
        ];
        assert_eq!(unique_exact_match("blue in green", &tracks), Some(0));
        assert_eq!(
            unique_exact_match("Miles Davis - So What", &tracks),
            Some(1)
        );
        assert_eq!(unique_exact_match("So What Miles Davis", &tracks), Some(1));
    }

    #[test]
    fn does_not_auto_select_when_exact_match_is_ambiguous() {
        let tracks = [
            track("1", "Artist", "Song"),
            track("2", "Other Artist", "Song"),
        ];
        assert_eq!(unique_exact_match("Song", &tracks), None);
    }

    #[test]
    fn matches_artist_or_playlist_names_exactly_and_ignores_duplicate_names() {
        let names = ["Miles Davis", "Miles Davies"];
        assert_eq!(unique_name_match("miles-davis", names.into_iter()), Some(0));
        assert_eq!(
            unique_name_match("Miles Davis", ["Miles Davis", "Miles Davis"].into_iter()),
            None
        );
    }

    #[test]
    fn finds_similarly_spelled_playlist_names() {
        let playlists = vec![
            Playlist {
                id: "1".to_owned(),
                name: "Jazz Favorites".to_owned(),
                song_count: 12,
            },
            Playlist {
                id: "2".to_owned(),
                name: "Heavy Metal".to_owned(),
                song_count: 8,
            },
        ];
        let matches = similar_playlists("Jazz Favourite", playlists);
        assert_eq!(matches.len(), 1);
        assert_eq!(matches[0].name, "Jazz Favorites");
    }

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

    #[test]
    fn escapes_html_special_characters() {
        assert_eq!(
            html_escape(r#"A & B <c> "d" e'"#),
            "A &amp; B &lt;c&gt; &quot;d&quot; e&#39;"
        );
    }

    #[test]
    fn builds_an_embed_style_now_playing_message() {
        let track = track("1", "Kerrin Connolly", "Fly in My Room");
        let html = format_now_playing_html(&track, None);
        assert!(html.starts_with("<b>🎵 Now playing</b>"));
        assert!(html.contains("<b>Kerrin Connolly</b><br><i>Fly in My Room</i>"));
        assert!(!html.contains("<img"));
        assert!(!html.contains("<table"));
        assert!(!html.contains("<blockquote"));

        let with_cover = format_now_playing_html(&track, Some("mxc://example.org/abc"));
        assert!(with_cover.contains("<table>"));
        let header_position = with_cover
            .find("Now playing")
            .expect("now playing header present");
        let table_position = with_cover.find("<table>").expect("table present");
        assert!(header_position < table_position);
        let image_position = with_cover.find("<img").expect("cover image present");
        assert!(image_position > table_position);
        assert!(with_cover.contains(r#"<img src="mxc://example.org/abc" width="96" height="96""#));
        assert!(!with_cover.contains("<blockquote"));
    }

    #[test]
    fn escapes_metadata_in_now_playing_html() {
        let track = track("1", "Artist & Co", "<b>Song</b>");
        let html = format_now_playing_html(&track, None);
        assert!(html.contains("Artist &amp; Co"));
        assert!(html.contains("&lt;b&gt;Song&lt;/b&gt;"));
    }

    #[test]
    fn wraps_replies_with_bold_headers_and_line_breaks() {
        let html = format_reply_html("Search results:\n1. A — B (C)");
        assert!(html.starts_with("<b>Search results:</b><br>"));
        assert!(html.contains("1. A — B (C)"));
        assert!(!html.contains("<blockquote"));

        let single = format_reply_html("Cleared 3 queued tracks.");
        assert_eq!(single, "Cleared 3 queued tracks.");
    }
}
