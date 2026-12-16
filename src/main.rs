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
    selection_announcements: HashMap<String, PendingSelection>,
    last_notice: Option<(Track, String)>,
    queue_card: Option<QueueCard>,
    playlist_listing: Option<Vec<Playlist>>,
    playlist_card: Option<PlaylistCard>,
    last_count_html: Option<String>,
}

#[derive(Clone)]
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

/// Which counted command confirmation is being reported, carrying the track
/// count so the plain-text body and the embed HTML stay in lockstep.
enum CountedNotice {
    Cleared(usize),
    Stopped(usize),
    Shuffled(usize),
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

    async fn send_event(
        &self,
        room_id: &str,
        event_type: &str,
        content: &Value,
    ) -> Result<String> {
        let response = self
            .send_event_request(room_id, event_type, content)
            .await?;
        Self::event_id_from_response(response).await
    }

    /// Builds and fires the send request without awaiting the response, so
    /// callers can pipeline several events and await them later while keeping
    /// the request order (and therefore the event order in the room).
    async fn send_event_request(
        &self,
        room_id: &str,
        event_type: &str,
        content: &Value,
    ) -> Result<reqwest::Response> {
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .context("system clock is before UNIX epoch")?
            .as_millis();
        let transaction_id = format!(
            "matrixdrome-{timestamp}-{}",
            TRANSACTION_COUNTER.fetch_add(1, Ordering::Relaxed)
        );
        let response = self
            .http
            .put(self.endpoint(&[
                "_matrix",
                "client",
                "v3",
                "rooms",
                room_id,
                "send",
                event_type,
                &transaction_id,
            ])?)
            .bearer_auth(&self.access_token)
            .json(content)
            .send()
            .await
            .context("failed to send Matrix event")?;
        Ok(response)
    }

    async fn event_id_from_response(response: reqwest::Response) -> Result<String> {
        let response = response
            .error_for_status()
            .context("Matrix rejected the bot event")?
            .json::<Value>()
            .await
            .context("invalid Matrix send response")?;
        response
            .get("event_id")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .context("Matrix send response is missing event_id")
    }

    async fn send_formatted_message(
        &self,
        room_id: &str,
        body: &str,
        html: Option<&str>,
    ) -> Result<String> {
        let mut content = json!({"msgtype": "m.text", "body": body});
        if let Some(html) = html {
            content["format"] = json!("org.matrix.custom.html");
            content["formatted_body"] = json!(html);
        }
        self.send_event(room_id, "m.room.message", &content).await
    }

    async fn add_reaction(
        &self,
        room_id: &str,
        target_event_id: &str,
        key: &str,
    ) -> Result<reqwest::Response> {
        self.send_event_request(
            room_id,
            "m.reaction",
            &json!({
                "m.relates_to": {
                    "rel_type": "m.annotation",
                    "event_id": target_event_id,
                    "key": key,
                }
            }),
        )
        .await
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
                if event.sender == client.user_id {
                    continue;
                }

                if event.event_type == "m.reaction"
                    || event.event_type == "m.poll.response"
                    || event.event_type == "org.matrix.msc3381.poll.response"
                {
                    if let Some((target, direction)) = queue_arrow_direction(&event) {
                        let is_queue_card = {
                            let state = player.lock().await;
                            state
                                .queue_card
                                .as_ref()
                                .is_some_and(|card| card.event_id == target)
                        };
                        if is_queue_card {
                            apply_queue_page_event(
                                &target,
                                direction,
                                player.clone(),
                                &client,
                                &room_id,
                            )
                            .await;
                            continue;
                        }
                        let is_playlist_card = {
                            let state = player.lock().await;
                            state
                                .playlist_card
                                .as_ref()
                                .is_some_and(|card| card.event_id == target)
                        };
                        if is_playlist_card {
                            apply_playlist_page_event(
                                &target,
                                direction,
                                player.clone(),
                                &client,
                                &room_id,
                            )
                            .await;
                            continue;
                        }
                    }
                    let Some((event_id, selection)) = selection_from_event(&event) else {
                        continue;
                    };
                    let Some(start_player) = apply_selection_event(
                        &event_id,
                        selection,
                        player.clone(),
                        &subsonic,
                        &client,
                        &room_id,
                    )
                    .await
                    else {
                        continue;
                    };
                    if start_player {
                        start_player_if_needed(
                            room_id.clone(),
                            player.clone(),
                            client.clone(),
                            subsonic.clone(),
                            playback_config.clone(),
                        )
                        .await;
                    }
                    continue;
                }

                if event.event_type != "m.room.message" {
                    continue;
                }

                let Some(body) = event.content.get("body").and_then(Value::as_str) else {
                    continue;
                };
                let mut register_selection = false;
                let mut help_output = false;
                let mut queue_output = false;
                let mut playlist_output = false;
                let mut counted_output = false;
                let mut autoplay_output = false;
                let result = match Command::parse(body, &prefix) {
                    Ok(Some(command)) => {
                        register_selection = matches!(
                            command,
                            Command::Play(_)
                                | Command::Next(_)
                                | Command::Disco(_)
                                | Command::Playlist(_)
                        );
                        help_output = matches!(command, Command::Help);
                        queue_output = matches!(command, Command::Queue);
                        playlist_output = matches!(command, Command::Playlists);
                        counted_output =
                            matches!(command, Command::Clear | Command::Stop | Command::Shuffle);
                        autoplay_output = matches!(command, Command::ToggleAutoplay);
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
                                Some(format!("Command failed: {error}"))
                            }
                        }
                    }
                    Ok(None) => continue,
                    Err(ParseError::MissingArgument(name)) => {
                        Some(format!("Usage: {prefix}{name} <search>"))
                    }
                    Err(ParseError::InvalidArgument("pick")) => {
                        Some(format!("Usage: {prefix}pick <positive result number>"))
                    }
                    Err(ParseError::InvalidArgument(name)) => {
                        Some(format!("Invalid argument for {prefix}{name}."))
                    }
                    Err(ParseError::Unknown(_)) | Err(ParseError::Empty) => {
                        Some(format!("Unknown command. Use {prefix}help."))
                    }
                };

                let Some(result) = result else {
                    continue;
                };
                let html = {
                    let mut state = player.lock().await;
                    match state.last_notice.take() {
                        Some((track, header)) => {
                            let cover = match cover_mxc_for_track(
                                &subsonic,
                                &client,
                                &mut state.cover_cache,
                                &track,
                            )
                            .await
                            {
                                Some(uri) => Some(uri),
                                None => fallback_cover_mxc(&client, &mut state.cover_cache).await,
                            };
                            format_queued_html(&header, &track, cover.as_deref())
                        }
                        None => {
                            if register_selection {
                                format_selection_html(&result)
                            } else if help_output {
                                format_help_html(&prefix)
                            } else if queue_output {
                                if state.queue.is_empty() && state.current.is_none() {
                                    format_reply_html(&result)
                                } else {
                                    let tracks: Vec<Track> =
                                        state.queue.iter().cloned().collect();
                                    format_queue_html(
                                        state.current.as_ref(),
                                        &tracks,
                                        1,
                                        QUEUE_PAGE_SIZE,
                                    )
                                }
                            } else if playlist_output {
                                match state.playlist_listing.as_ref() {
                                    Some(playlists) => {
                                        format_playlists_html(playlists, 1, PLAYLIST_PAGE_SIZE)
                                    }
                                    None => format_reply_html(&result),
                                }
                            } else if counted_output {
                                state
                                    .last_count_html
                                    .take()
                                    .unwrap_or_else(|| format_reply_html(&result))
                            } else if autoplay_output {
                                autoplay_notice(state.autoplay).1
                            } else {
                                format_reply_html(&result)
                            }
                        }
                    }
                };
                let event_id = client
                    .send_formatted_message(&room_id, &result, Some(&html))
                    .await?;
                if register_selection {
                    let pending = {
                        let mut state = player.lock().await;
                        let pending = state.pending_selection.clone();
                        if pending.is_some() {
                            state.selection_announcements.clear();
                            state
                                .selection_announcements
                                .insert(event_id.clone(), pending.clone().unwrap());
                        }
                        pending
                    };
                    if let Some(pending) = pending {
                        seed_selection_reactions(&client, &room_id, &event_id, pending.len()).await;
                    }
                }
                if queue_output {
                    let arrow_keys = {
                        let mut state = player.lock().await;
                        let pages = page_count(state.queue.len(), QUEUE_PAGE_SIZE);
                        if pages > 1 {
                            state.queue_card =
                                Some(QueueCard { event_id: event_id.clone(), page: 1 });
                            queue_pagination_keys(pages)
                        } else {
                            state.queue_card = None;
                            Vec::new()
                        }
                    };
                    if !arrow_keys.is_empty() {
                        seed_reactions(&client, &room_id, &event_id, &arrow_keys).await;
                    }
                }
                if playlist_output {
                    let arrow_keys = {
                        let mut state = player.lock().await;
                        let pages = state
                            .playlist_listing
                            .as_ref()
                            .map_or(1, |playlists| {
                                page_count(playlists.len(), PLAYLIST_PAGE_SIZE)
                            });
                        if pages > 1 {
                            state.playlist_card =
                                Some(PlaylistCard { event_id: event_id.clone(), page: 1 });
                            queue_pagination_keys(pages)
                        } else {
                            state.playlist_card = None;
                            Vec::new()
                        }
                    };
                    if !arrow_keys.is_empty() {
                        seed_reactions(&client, &room_id, &event_id, &arrow_keys).await;
                    }
                }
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
) -> Result<Option<String>> {
    let mut should_start_player = false;
    let response = match command {
        Command::Play(query) | Command::Next(query) => {
            let add_next = matches!(command, Command::Next(_));
            let results = subsonic.search_tracks(query).await?;
            let (response, start_player) =
                present_track_results(&player, query, results, prefix, add_next).await;
            should_start_player = start_player;
            Some(response)
        }
        Command::Pick(selection) => {
            let (response, start_player) =
                pick_result(*selection, &player, subsonic, prefix).await?;
            should_start_player = start_player;
            Some(response)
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
                let mut state = player.lock().await;
                state.queue.extend(tracks);
                state.pending_selection = None;
                should_start_player = true;
                Some(format!("Queued {count} tracks from {}.", artist.name))
            } else if artists.is_empty() {
                player.lock().await.pending_selection = None;
                Some(format!("No similar artists found for '{artist}'."))
            } else {
                let response = format_artist_results(&artists, prefix);
                player.lock().await.pending_selection =
                    Some(PendingSelection::Artists(artists));
                Some(response)
            }
        }
        Command::Queue => {
            let state = player.lock().await;
            if state.queue.is_empty() && state.current.is_none() {
                Some("📥 Queue:\nThe queue is empty.".to_owned())
            } else {
                let tracks: Vec<Track> = state.queue.iter().cloned().collect();
                Some(format_queue_text(
                    state.current.as_ref(),
                    &tracks,
                    1,
                    QUEUE_PAGE_SIZE,
                ))
            }
        }
        Command::Clear => {
            let mut state = player.lock().await;
            let cleared = state.queue.len();
            state.queue.clear();
            let (text, html) = counted_notice(&CountedNotice::Cleared(cleared));
            state.last_count_html = Some(html);
            Some(text)
        }
        Command::Shuffle => {
            let mut state = player.lock().await;
            state.queue.make_contiguous().shuffle(&mut rand::rng());
            let (text, html) = counted_notice(&CountedNotice::Shuffled(state.queue.len()));
            state.last_count_html = Some(html);
            Some(text)
        }
        Command::Skip => {
            let mut state = player.lock().await;
            if let Some(current) = &state.current {
                if let Some(cancellation) = &state.cancellation {
                    cancellation.cancel();
                }
                Some(format!("Skipped {}.", display_track(current)))
            } else {
                match state.queue.pop_front() {
                    Some(track) => {
                        Some(format!("Removed {} from the queue.", display_track(&track)))
                    }
                    None => Some("The queue is empty.".to_owned()),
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
            let (text, html) = counted_notice(&CountedNotice::Stopped(stopped));
            state.last_count_html = Some(html);
            Some(text)
        }
        Command::ToggleAutoplay => {
            let mut state = player.lock().await;
            state.autoplay = !state.autoplay;
            Some(autoplay_notice(state.autoplay).0)
        }
        Command::Playlists => {
            let playlists = subsonic.playlists().await?;
            if playlists.is_empty() {
                Some("No playlists found.".to_owned())
            } else {
                let body = format_playlists_text(&playlists, 1, PLAYLIST_PAGE_SIZE);
                let mut state = player.lock().await;
                state.playlist_listing = Some(playlists);
                Some(body)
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
                    return Ok(Some(format!("Playlist {} is empty.", playlist.name)));
                }
                let count = tracks.len();
                let mut state = player.lock().await;
                state.queue.extend(tracks);
                state.pending_selection = None;
                should_start_player = true;
                Some(format!("Queued {count} tracks from playlist {}.", playlist.name))
            } else if playlists.is_empty() {
                player.lock().await.pending_selection = None;
                Some(format!("No similar playlists found for '{name}'."))
            } else {
                let response = format_playlist_results(&playlists, prefix);
                player.lock().await.pending_selection =
                    Some(PendingSelection::Playlists(playlists));
                Some(response)
            }
        }
        Command::Help => Some(format_help_text(prefix)),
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
    let exact = unique_exact_match(query, &tracks);
    let single = tracks.len() == 1;
    if let Some(index) = exact.or(single.then_some(0)) {
        let track = tracks[index].clone();
        state.pending_selection = None;
        let (message, header) = queued_notice(&track, add_next, exact.is_some());
        state.last_notice = Some((track.clone(), header));
        if add_next {
            state.queue.push_front(track);
        } else {
            state.queue.push_back(track);
        }
        (message, true)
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
        state.selection_announcements.clear();
        pending
    };

    apply_selection(pending, selection, subsonic, player.clone()).await
}

async fn apply_selection(
    pending: PendingSelection,
    selection: usize,
    subsonic: &SubsonicClient,
    player: Arc<Mutex<PlayerState>>,
) -> Result<(String, bool)> {
    match pending {
        PendingSelection::Tracks {
            mut tracks,
            add_next,
        } => {
            let track = tracks.remove(selection - 1);
            let (message, header) = queued_notice(&track, add_next, false);
            let mut state = player.lock().await;
            state.last_notice = Some((track.clone(), header));
            if add_next {
                state.queue.push_front(track);
            } else {
                state.queue.push_back(track);
            }
            Ok((message, true))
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
            r#"<b>🎵 Now playing:</b><br><table><tr><td><img src="{uri}" width="96" height="96" alt="Album cover"></td><td>{details}</td></tr></table>"#
        ),
        None => format!("<b>🎵 Now playing:</b><br>{details}"),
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

/// Wraps the numbered result lines of a selection announcement in a table so
/// very long names scroll sideways instead of wrapping into a wall of text.
/// The header stays bold above the table and the trailing hint lines stay
/// plain below it; single-line bodies fall back to the plain reply format.
fn format_selection_html(body: &str) -> String {
    let mut lines = body.lines();
    let Some(header) = lines.next() else {
        return html_escape(body);
    };
    let header_html = if header.ends_with(':') {
        format!("<b>{}</b>", html_escape(header))
    } else {
        html_escape(header)
    };
    let mut rows = Vec::new();
    let mut trailing = Vec::new();
    let mut in_results = true;
    for line in lines {
        let numbered = line
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_digit())
            && line.contains(". ");
        if in_results && numbered {
            rows.push(format!(
                "<tr><td style=\"white-space:nowrap\">{}</td></tr>",
                html_escape(line)
            ));
        } else {
            in_results = false;
            trailing.push(html_escape(line));
        }
    }
    if rows.is_empty() {
        return format_reply_html(body);
    }
    let table = format!(
        "<div style=\"overflow-x:auto\"><table><tbody>{rows}</tbody></table></div>",
        rows = rows.join("")
    );
    let trailing_html = trailing.join("<br>");
    if trailing_html.is_empty() {
        format!("{header_html}<br>{table}")
    } else {
        format!("{header_html}<br>{table}{trailing_html}")
    }
}

async fn apply_selection_event(
    event_id: &str,
    selection: usize,
    player: Arc<Mutex<PlayerState>>,
    subsonic: &SubsonicClient,
    matrix: &MatrixClient,
    room_id: &str,
) -> Option<bool> {
    let pending = {
        let mut state = player.lock().await;
        let pending = state.selection_announcements.remove(event_id)?;
        state.pending_selection = None;
        pending
    };
    if selection > pending.len() {
        let mut state = player.lock().await;
        state
            .selection_announcements
            .insert(event_id.to_owned(), pending);
        return None;
    }
    let outcome = apply_selection(pending, selection, subsonic, player.clone())
        .await
        .ok()?;
    let html = {
        let mut state = player.lock().await;
        match state.last_notice.take() {
            Some((track, header)) => {
                let cover =
                    match cover_mxc_for_track(subsonic, matrix, &mut state.cover_cache, &track)
                        .await
                    {
                        Some(uri) => Some(uri),
                        None => fallback_cover_mxc(matrix, &mut state.cover_cache).await,
                    };
                format_queued_html(&header, &track, cover.as_deref())
            }
            None => format_reply_html(&outcome.0),
        }
    };
    match matrix
        .send_formatted_message(room_id, &outcome.0, Some(&html))
        .await
    {
        Ok(_event_id) => Some(outcome.1),
        Err(error) => {
            eprintln!("failed to report the selection in {room_id}: {error:#}");
            None
        }
    }
}

/// Page the live queue card in place: clamp the new page against the current
/// queue, rebuild the body and HTML, edit the original message via m.replace,
/// then hide the arrow that no longer moves and seed the one that does.
async fn apply_queue_page_event(
    event_id: &str,
    direction: i64,
    player: Arc<Mutex<PlayerState>>,
    matrix: &MatrixClient,
    room_id: &str,
) -> Option<()> {
    let stored = {
        let state = player.lock().await;
        state
            .queue_card
            .as_ref()
            .filter(|card| card.event_id == event_id)
            .cloned()
    }?;

    let (body, html, pages, new_page, emptied) = {
        let state = player.lock().await;
        let current = state.current.clone();
        let tracks: Vec<Track> = state.queue.iter().cloned().collect();
        let pages = page_count(tracks.len(), QUEUE_PAGE_SIZE);
        let new_page = advance_page(stored.page, direction, pages);
        let emptied = state.queue.is_empty() && state.current.is_none();
        let body = if emptied {
            "📥 Queue:\nThe queue is empty.".to_owned()
        } else {
            format_queue_text(current.as_ref(), &tracks, new_page, QUEUE_PAGE_SIZE)
        };
        let html = if emptied {
            format_reply_html("📥 Queue:\nThe queue is empty.")
        } else {
            format_queue_html(current.as_ref(), &tracks, new_page, QUEUE_PAGE_SIZE)
        };
        (body, html, pages, new_page, emptied)
    };

    // Post the next page as a fresh message rather than editing in place: some
    // Element builds render an m.replace edit as a broken standalone message,
    // while a normal message always renders. The new card becomes the live one;
    // arrows on older page messages are ignored because queue_card moves on.
    let new_event_id = match matrix
        .send_formatted_message(room_id, &body, Some(&html))
        .await
    {
        Ok(new_event_id) => new_event_id,
        Err(error) => {
            eprintln!("failed to page the queue card in {room_id}: {error:#}");
            return None;
        }
    };

    {
        let mut state = player.lock().await;
        state.queue_card = if emptied {
            None
        } else {
            Some(QueueCard {
                event_id: new_event_id.clone(),
                page: new_page,
            })
        };
    }

    if !emptied {
        let keys = queue_pagination_keys(pages);
        if !keys.is_empty() {
            seed_reactions(matrix, room_id, &new_event_id, &keys).await;
        }
    }
    Some(())
}

/// Page the live playlist card: clamp the new page against the stored listing,
/// rebuild the body and HTML, post the next page as a fresh message that
/// becomes the live card, then seed the pagination arrows on it.
async fn apply_playlist_page_event(
    event_id: &str,
    direction: i64,
    player: Arc<Mutex<PlayerState>>,
    matrix: &MatrixClient,
    room_id: &str,
) -> Option<()> {
    let stored = {
        let state = player.lock().await;
        state
            .playlist_card
            .as_ref()
            .filter(|card| card.event_id == event_id)
            .cloned()
    }?;

    let (body, html, pages, new_page) = {
        let state = player.lock().await;
        let playlists = state.playlist_listing.clone()?;
        let pages = page_count(playlists.len(), PLAYLIST_PAGE_SIZE);
        let new_page = advance_page(stored.page, direction, pages);
        let body = format_playlists_text(&playlists, new_page, PLAYLIST_PAGE_SIZE);
        let html = format_playlists_html(&playlists, new_page, PLAYLIST_PAGE_SIZE);
        (body, html, pages, new_page)
    };

    // Post the next page as a fresh message rather than editing in place, the
    // same way the queue card does: the new card becomes the live one and
    // arrows on older page messages are ignored because playlist_card moves on.
    let new_event_id = match matrix
        .send_formatted_message(room_id, &body, Some(&html))
        .await
    {
        Ok(new_event_id) => new_event_id,
        Err(error) => {
            eprintln!("failed to page the playlist card in {room_id}: {error:#}");
            return None;
        }
    };

    {
        let mut state = player.lock().await;
        state.playlist_card = Some(PlaylistCard {
            event_id: new_event_id.clone(),
            page: new_page,
        });
    }

    let keys = queue_pagination_keys(pages);
    if !keys.is_empty() {
        seed_reactions(matrix, room_id, &new_event_id, &keys).await;
    }
    Some(())
}

/// Fire reaction requests in order without awaiting each one, then await the
/// responses together: the room receives the reactions in key order while the
/// round-trips overlap instead of running serially.
async fn seed_reactions(matrix: &MatrixClient, room_id: &str, event_id: &str, keys: &[&str]) {
    let mut responses = Vec::with_capacity(keys.len());
    for key in keys {
        match matrix.add_reaction(room_id, event_id, key).await {
            Ok(response) => responses.push(Ok(response)),
            Err(error) => {
                eprintln!("failed to seed reaction {key} on {event_id}: {error:#}");
                responses.push(Err(anyhow::anyhow!("request failed")));
            }
        }
    }
    for (key, response) in keys.iter().zip(responses) {
        if let Err(error) = response {
            eprintln!("failed to seed reaction {key} on {event_id}: {error:#}");
            continue;
        }
        if let Err(error) = MatrixClient::event_id_from_response(response.unwrap()).await {
            eprintln!("failed to seed reaction {key} on {event_id}: {error:#}");
        }
    }
}

async fn seed_selection_reactions(
    matrix: &MatrixClient,
    room_id: &str,
    event_id: &str,
    option_count: usize,
) {
    let keys: Vec<&'static str> = (1..=option_count.min(10))
        .filter_map(reaction_key_for_index)
        .collect();
    seed_reactions(matrix, room_id, event_id, &keys).await;
}

fn reaction_key_for_index(index: usize) -> Option<&'static str> {
    match index {
        1 => Some("1️⃣"),
        2 => Some("2️⃣"),
        3 => Some("3️⃣"),
        4 => Some("4️⃣"),
        5 => Some("5️⃣"),
        6 => Some("6️⃣"),
        7 => Some("7️⃣"),
        8 => Some("8️⃣"),
        9 => Some("9️⃣"),
        10 => Some("🔟"),
        _ => None,
    }
}

fn index_for_reaction_key(key: &str) -> Option<usize> {
    match key {
        "1️⃣" | "1" => Some(1),
        "2️⃣" | "2" => Some(2),
        "3️⃣" | "3" => Some(3),
        "4️⃣" | "4" => Some(4),
        "5️⃣" | "5" => Some(5),
        "6️⃣" | "6" => Some(6),
        "7️⃣" | "7" => Some(7),
        "8️⃣" | "8" => Some(8),
        "9️⃣" | "9" => Some(9),
        "🔟" | "10" => Some(10),
        _ => None,
    }
}

fn selection_from_event(event: &MatrixEvent) -> Option<(String, usize)> {
    match event.event_type.as_str() {
        "m.reaction" => {
            let relates = event.content.get("m.relates_to")?;
            let event_id = relates.get("event_id").and_then(Value::as_str)?;
            let key = relates.get("key").and_then(Value::as_str)?;
            Some((event_id.to_owned(), index_for_reaction_key(key)?))
        }
        "m.poll.response" | "org.matrix.msc3381.poll.response" => {
            let relates = event.content.get("m.relates_to")?;
            let event_id = relates.get("event_id").and_then(Value::as_str)?;
            let selections = event
                .content
                .get("m.selections")
                .and_then(Value::as_array)
                .or_else(|| {
                    event
                        .content
                        .get("org.matrix.msc3381.poll.response")
                        .and_then(|block| block.get("answers"))
                        .and_then(Value::as_array)
                })?;
            let first = selections.first().and_then(Value::as_str)?;
            Some((event_id.to_owned(), index_for_reaction_key(first)?))
        }
        _ => return None,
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
                track.title,
                track.artist,
                track.album
            )
        })
        .collect::<Vec<_>>()
        .join("\n");
    let action = if add_next { "play next" } else { "add to queue" };
    format!(
        "🔍 Search results:\n{results}\nReact or type {prefix}pick <number> to {action}."
    )
}

fn format_artist_results(artists: &[Artist], prefix: &str) -> String {
    let results = artists
        .iter()
        .enumerate()
        .map(|(index, artist)| format!("{}. {}", index + 1, artist.name))
        .collect::<Vec<_>>()
        .join("\n");
    format!(
        "🎤 Similar artists:\n{results}\nReact or type {prefix}pick <number>."
    )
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
    format!(
        "🎧 Similar playlists:\n{results}\nReact or type {prefix}pick <number>."
    )
}

/// Plain-text body and bold header for a single-track queue confirmation,
/// ordered song → artist → album like the selection lists.
fn queued_notice(track: &Track, add_next: bool, exact: bool) -> (String, String) {
    let description = format!("{} — {} ({})", track.title, track.artist, track.album);
    let (prefix, suffix, header_suffix) = if add_next {
        if exact {
            (
                "Exact match; added ",
                " to the front of the queue.",
                " to the front of the queue:",
            )
        } else {
            ("Added ", " to the front of the queue.", " to the front of the queue:")
        }
    } else if exact {
        ("Exact match; queued ", ".", ":")
    } else {
        ("Queued ", ".", ":")
    };
    (
        format!("{prefix}{description}{suffix}"),
        format!("📥 {}{}", prefix.trim_end(), header_suffix),
    )
}

/// Embed-style confirmation for a queued track: bold header above a scrollable
/// table whose cell stacks song, artist and album in order of importance.
fn format_queued_html(header: &str, track: &Track, cover_mxc: Option<&str>) -> String {
    let title = html_escape(&track.title);
    let artist = html_escape(&track.artist);
    let album = html_escape(&track.album);
    let details = format!("<b>{title}</b><br>{artist}<br><em>{album}</em>");
    match cover_mxc {
        Some(uri) => format!(
            "<b>{header}</b><br><div style=\"overflow-x:auto\"><table><tbody><tr><td><img src=\"{uri}\" width=\"96\" height=\"96\" alt=\"Album cover\"></td><td style=\"white-space:nowrap\">{details}</td></tr></tbody></table></div>"
        ),
        None => format!(
            "<b>{header}</b><br><div style=\"overflow-x:auto\"><table><tbody><tr><td style=\"white-space:nowrap\">{details}</td></tr></tbody></table></div>"
        ),
    }
}

/// Plain-text body and embed HTML for a counted command confirmation
/// (!clear, !stop, !shuffle): a relevant emoji leads the line and the track
/// count is wrapped in a code block, with both forms produced from one place
/// so they never drift apart.
fn counted_notice(notice: &CountedNotice) -> (String, String) {
    match notice {
        CountedNotice::Cleared(count) => (
            format!("🧹 Cleared {count} queued tracks."),
            format!("🧹 Cleared <code>{count}</code> queued tracks."),
        ),
        CountedNotice::Stopped(count) => (
            format!("⏹️ Stopped playback and cleared {count} queued tracks."),
            format!("⏹️ Stopped playback and cleared <code>{count}</code> queued tracks."),
        ),
        CountedNotice::Shuffled(count) => (
            format!("🔀 Shuffled {count} queued tracks."),
            format!("🔀 Shuffled <code>{count}</code> queued tracks."),
        ),
    }
}

/// Plain-text body and embed HTML for the autoplay toggle confirmation: the
/// repeat emoji leads the line and the state word is bolded in the embed,
/// with both forms produced from one place so they never drift apart.
fn autoplay_notice(enabled: bool) -> (String, String) {
    let word = if enabled { "enabled" } else { "disabled" };
    let bold = if enabled { "<b>enabled</b>" } else { "<b>disabled</b>" };
    (
        format!("🔁 Autoplay {word}."),
        format!("🔁 Autoplay {bold}."),
    )
}

/// The help command table: name, argument hint and one-line description in
/// display order, shared by the plain-text and HTML help formatters.
fn command_entries(prefix: &str) -> Vec<(String, &'static str, &'static str)> {
    [
        ("play", "<search>", "Search and queue a track"),
        ("next", "<search>", "Search and queue a track next"),
        ("playlist", "<name>", "Search and queue a playlist"),
        ("disco", "<artist>", "Queue an artist's full discography"),
        ("pick", "<number>", "Pick a track from a search"),
        ("queue", "", "Show the current queue"),
        ("clear", "", "Empty the queue"),
        ("shuffle", "", "Randomize the queue"),
        ("skip", "", "Skip the current track"),
        ("stop", "", "Stop playback and clear the queue"),
        ("autoplay", "", "Toggle autoplay when the queue empties"),
        ("playlists", "", "List all playlists"),
    ]
    .into_iter()
    .map(|(name, args, description)| (format!("{prefix}{name}"), args, description))
    .collect()
}

/// Plain-text help body: emoji header plus one command per line with its
/// argument hint and description, so the fallback text stays readable.
fn format_help_text(prefix: &str) -> String {
    let lines = command_entries(prefix)
        .into_iter()
        .map(|(command, args, description)| {
            if args.is_empty() {
                format!("{command} — {description}")
            } else {
                format!("{command} {args} — {description}")
            }
        })
        .collect::<Vec<_>>()
        .join("\n");
    format!("📖 Commands:\n{lines}")
}

/// Embed-style help: bold emoji header above a scrollable table with one row
/// per command — code-bold command cell beside its argument hint and
/// description.
fn format_help_html(prefix: &str) -> String {
    let rows = command_entries(prefix)
        .into_iter()
        .map(|(command, args, description)| {
            let command_cell = if args.is_empty() {
                format!("<b>{}</b>", html_escape(&command))
            } else {
                format!("<b>{}</b> {}", html_escape(&command), html_escape(args))
            };
            format!(
                "<tr><td><code>{}</code></td><td style=\"white-space:nowrap\">{}</td></tr>",
                command_cell,
                html_escape(description)
            )
        })
        .collect::<Vec<_>>()
        .join("");
    format!(
        "<b>📖 Commands:</b><br><div style=\"overflow-x:auto\"><table><tbody>{rows}</tbody></table></div>",
        rows = rows
    )
}

/// How many queued tracks appear per pagination page of the queue card.
const QUEUE_PAGE_SIZE: usize = 10;

/// How many playlists appear per pagination page of the playlist card.
const PLAYLIST_PAGE_SIZE: usize = 10;

/// The live queue card posted by `!queue`: the event the card lives on and the
/// page currently shown, so ◀️/▶️ reactions can page it in place.
#[derive(Clone)]
struct QueueCard {
    event_id: String,
    page: usize,
}

/// The live playlist card posted by `!playlists`: the event the card lives on
/// and the page currently shown, so ◀️/▶️ reactions can page it in place.
#[derive(Clone)]
struct PlaylistCard {
    event_id: String,
    page: usize,
}

/// Number of pagination pages for `total` tracks, never zero.
fn page_count(total: usize, page_size: usize) -> usize {
    if total == 0 {
        1
    } else {
        (total + page_size - 1) / page_size
    }
}

/// Move `page` by `delta` within `1..=pages`, clamping at the edges.
fn advance_page(page: usize, delta: i64, pages: usize) -> usize {
    let pages = pages.max(1);
    let next = (page as i64 + delta).clamp(1, pages as i64);
    next as usize
}

/// The pagination arrows seeded on a paginated card (queue or playlists):
/// both arrows whenever the listing spans more than one page, none otherwise.
/// Edge presses clamp, so the arrows stay visible rather than being added and
/// removed per page.
fn queue_pagination_keys(pages: usize) -> Vec<&'static str> {
    if pages > 1 {
        vec!["◀️", "▶️"]
    } else {
        Vec::new()
    }
}

/// Pull the target event id and direction out of a ◀️/▶️ reaction, if any.
fn queue_arrow_direction(event: &MatrixEvent) -> Option<(String, i64)> {
    if event.event_type != "m.reaction" {
        return None;
    }
    let relates = event.content.get("m.relates_to")?;
    let event_id = relates.get("event_id").and_then(Value::as_str)?;
    let key = relates.get("key").and_then(Value::as_str)?;
    let direction = match key {
        "◀️" => -1,
        "▶️" => 1,
        _ => return None,
    };
    Some((event_id.to_owned(), direction))
}

/// Format a track duration as m:ss, or h:mm:ss once it passes an hour.
fn format_duration(seconds: u64) -> String {
    let hours = seconds / 3600;
    let minutes = (seconds % 3600) / 60;
    let secs = seconds % 60;
    if hours > 0 {
        format!("{hours}:{minutes:02}:{secs:02}")
    } else {
        format!("{minutes}:{secs:02}")
    }
}

/// Total playback time of every queued track, in seconds.
fn queue_runtime(tracks: &[Track]) -> u64 {
    tracks.iter().map(|track| track.duration_seconds).sum()
}

/// Plain-text queue body: emoji header with track count and full-queue runtime,
/// optional now-playing line, the numbered page slice, and a page footer when
/// the queue spans pages.
fn format_queue_text(
    current: Option<&Track>,
    tracks: &[Track],
    page: usize,
    page_size: usize,
) -> String {
    let total = tracks.len();
    let pages = page_count(total, page_size);
    let page = page.clamp(1, pages);
    let start = (page - 1) * page_size;
    let runtime = queue_runtime(tracks);
    let mut lines =
        vec![format!("📥 Queue ({total} tracks · runtime {}):", format_duration(runtime))];
    if let Some(current) = current {
        lines.push(format!("Now playing: {}", display_track(current)));
    }
    lines.extend(
        tracks[start.min(total)..(start + page_size).min(total)]
            .iter()
            .enumerate()
            .map(|(index, track)| format!("{}. {}", start + index + 1, display_track(track))),
    );
    if pages > 1 {
        lines.push(format!("Page {page}/{pages}"));
    }
    lines.join("\n")
}

/// Embed-style queue card: bold emoji header with track count and full-queue
/// runtime, optional now-playing line, a scrollable nowrap table of
/// position/song/artist/album/duration rows for the current page, and a page
/// footer when the queue spans pages.
fn format_queue_html(
    current: Option<&Track>,
    tracks: &[Track],
    page: usize,
    page_size: usize,
) -> String {
    let total = tracks.len();
    let pages = page_count(total, page_size);
    let page = page.clamp(1, pages);
    let start = (page - 1) * page_size;
    let runtime = queue_runtime(tracks);
    let header = format!(
        "<b>📥 Queue ({total} tracks · runtime {}):</b>",
        format_duration(runtime)
    );
    let mut html = header;
    if let Some(current) = current {
        html.push_str("<br>");
        html.push_str(&format!(
            "<b>🎵 Now playing:</b> {} — <i>{}</i>",
            html_escape(&current.artist),
            html_escape(&current.title)
        ));
    }
    let rows: Vec<String> = tracks[start.min(total)..(start + page_size).min(total)]
        .iter()
        .enumerate()
        .map(|(index, track)| {
            let position = start + index + 1;
            format!(
                "<tr><td style=\"white-space:nowrap\">{position}</td><td style=\"white-space:nowrap\">{}</td><td style=\"white-space:nowrap\">{}</td><td style=\"white-space:nowrap\">{}</td><td style=\"white-space:nowrap\">{}</td></tr>",
                html_escape(&track.title),
                html_escape(&track.artist),
                html_escape(&track.album),
                html_escape(&format_duration(track.duration_seconds))
            )
        })
        .collect();
    html.push_str("<br>");
    html.push_str(&format!(
        "<div style=\"overflow-x:auto\"><table><tbody>{rows}</tbody></table></div>",
        rows = rows.join("")
    ));
    if pages > 1 {
        html.push_str(&format!("Page {page}/{pages}"));
    }
    html
}

/// Plain-text playlist body: emoji header with the playlist count, the
/// numbered page slice with track count and duration per row, and a page
/// footer when the listing spans pages.
fn format_playlists_text(playlists: &[Playlist], page: usize, page_size: usize) -> String {
    let total = playlists.len();
    let pages = page_count(total, page_size);
    let page = page.clamp(1, pages);
    let start = (page - 1) * page_size;
    let mut lines = vec![format!("🎧 Playlists ({total}):")];
    lines.extend(
        playlists[start.min(total)..(start + page_size).min(total)]
            .iter()
            .enumerate()
            .map(|(index, playlist)| {
                format!(
                    "{}. {} ({} tracks · {})",
                    start + index + 1,
                    playlist.name,
                    playlist.song_count,
                    format_duration(playlist.duration_seconds)
                )
            }),
    );
    if pages > 1 {
        lines.push(format!("Page {page}/{pages}"));
    }
    lines.join("\n")
}

/// Embed-style playlist card: bold emoji header with the playlist count above
/// a scrollable nowrap table of position/name/track-count/duration rows for
/// the current page, and a page footer when the listing spans pages.
fn format_playlists_html(playlists: &[Playlist], page: usize, page_size: usize) -> String {
    let total = playlists.len();
    let pages = page_count(total, page_size);
    let page = page.clamp(1, pages);
    let start = (page - 1) * page_size;
    let header = format!("<b>🎧 Playlists ({total}):</b>");
    let mut html = header;
    let rows: Vec<String> = playlists[start.min(total)..(start + page_size).min(total)]
        .iter()
        .enumerate()
        .map(|(index, playlist)| {
            let position = start + index + 1;
            format!(
                "<tr><td style=\"white-space:nowrap\">{position}</td><td style=\"white-space:nowrap\">{}</td><td style=\"white-space:nowrap\">{} tracks</td><td style=\"white-space:nowrap\">{}</td></tr>",
                html_escape(&playlist.name),
                playlist.song_count,
                format_duration(playlist.duration_seconds)
            )
        })
        .collect();
    html.push_str("<br>");
    html.push_str(&format!(
        "<div style=\"overflow-x:auto\"><table><tbody>{rows}</tbody></table></div>",
        rows = rows.join("")
    ));
    if pages > 1 {
        html.push_str(&format!("Page {page}/{pages}"));
    }
    html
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
        PLAYLIST_PAGE_SIZE, QUEUE_PAGE_SIZE, advance_page, autoplay_notice, counted_notice,
        format_duration, format_help_html, format_help_text, format_now_playing_html,
        format_playlists_html, format_playlists_text, format_queue_html, format_queue_text,
        format_queued_html, format_reply_html, format_selection_html, html_escape,
        index_for_reaction_key, page_count, parse_audio_max_bitrate_kbps, present_track_results,
        queued_notice, queue_arrow_direction, queue_pagination_keys, queue_runtime,
        reaction_key_for_index, selection_from_event, similar_playlists, unique_exact_match,
        unique_name_match, CountedNotice, MatrixEvent, PendingSelection, PlayerState,
    };
    use matrixdrome::subsonic::{Playlist, Track};
    use serde_json::json;
    use std::sync::Arc;
    use tokio::sync::Mutex;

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
                duration_seconds: 0,
            },
            Playlist {
                id: "2".to_owned(),
                name: "Heavy Metal".to_owned(),
                song_count: 8,
                duration_seconds: 0,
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
        assert!(html.starts_with("<b>🎵 Now playing:</b>"));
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

    #[test]
    fn maps_reaction_keys_and_poll_answer_ids_to_result_indices() {
        assert_eq!(index_for_reaction_key("1️⃣"), Some(1));
        assert_eq!(index_for_reaction_key("9️⃣"), Some(9));
        assert_eq!(index_for_reaction_key("🔟"), Some(10));
        assert_eq!(index_for_reaction_key("3"), Some(3));
        assert_eq!(index_for_reaction_key("10"), Some(10));
        assert_eq!(index_for_reaction_key("👍"), None);
        assert_eq!(index_for_reaction_key("11"), None);
    }

    #[test]
    fn reaction_keys_round_trip_with_result_indices() {
        for index in 1..=10 {
            let key = reaction_key_for_index(index).expect("key for index");
            assert_eq!(index_for_reaction_key(key), Some(index));
        }
        assert_eq!(reaction_key_for_index(0), None);
        assert_eq!(reaction_key_for_index(11), None);
    }

    #[test]
    fn parses_reactions_into_selections() {
        let reaction = MatrixEvent {
            event_type: "m.reaction".to_owned(),
            sender: "@user:example.org".to_owned(),
            content: json!({
                "m.relates_to": {"rel_type": "m.annotation", "event_id": "$abc", "key": "2️⃣"}
            }),
        };
        assert_eq!(selection_from_event(&reaction), Some(("$abc".to_owned(), 2)));

        let unrelated = MatrixEvent {
            event_type: "m.reaction".to_owned(),
            sender: "@user:example.org".to_owned(),
            content: json!({
                "m.relates_to": {"rel_type": "m.annotation", "event_id": "$abc", "key": "👍"}
            }),
        };
        assert_eq!(selection_from_event(&unrelated), None);
    }

    #[test]
    fn selection_html_wraps_results_in_a_scrollable_table() {
        let body = "🔍 Search results:\n1. Alpha — One (A)\n2. Beta — Two (B)\nReact or type !pick <number> to add to queue.";
        let html = format_selection_html(body);
        assert!(html.starts_with("<b>🔍 Search results:</b>"));
        assert!(html.contains(
            "<div style=\"overflow-x:auto\"><table><tbody><tr><td style=\"white-space:nowrap\">1. Alpha — One (A)</td></tr><tr><td style=\"white-space:nowrap\">2. Beta — Two (B)</td></tr></tbody></table></div>"
        ));
        assert!(html.contains("</div>React or type !pick &lt;number&gt; to add to queue."));
    }

    #[test]
    fn selection_html_falls_back_for_single_line_bodies() {
        let body = "Exact match; queued Alpha — One.";
        assert_eq!(format_selection_html(body), format_reply_html(body));
    }

    #[tokio::test]
    async fn single_search_result_queues_without_a_selection() {
        let player = Arc::new(Mutex::new(PlayerState::default()));
        let tracks = vec![track("t1", "Alpha", "One")];
        let (response, start) = present_track_results(&player, "query", tracks, "!", false).await;
        assert_eq!(response, "Queued One — Alpha (Album).");
        assert!(start);
        let state = player.lock().await;
        assert!(state.pending_selection.is_none());
        assert_eq!(state.queue.len(), 1);
    }

    #[tokio::test]
    async fn single_search_result_adds_to_front_without_a_selection() {
        let player = Arc::new(Mutex::new(PlayerState::default()));
        let tracks = vec![track("t1", "Alpha", "One")];
        let (response, start) = present_track_results(&player, "query", tracks, "!", true).await;
        assert_eq!(response, "Added One — Alpha (Album) to the front of the queue.");
        assert!(start);
        let state = player.lock().await;
        assert!(state.pending_selection.is_none());
        assert_eq!(state.queue.len(), 1);
    }

    #[tokio::test]
    async fn multiple_search_results_keep_the_selection() {
        let player = Arc::new(Mutex::new(PlayerState::default()));
        let tracks = vec![track("t1", "Alpha", "One"), track("t2", "Beta", "Two")];
        let (response, start) = present_track_results(&player, "query", tracks, "!", false).await;
        assert!(response.starts_with("🔍 Search results:"));
        assert!(!start);
        let state = player.lock().await;
        assert!(matches!(
            state.pending_selection,
            Some(PendingSelection::Tracks { .. })
        ));
    }

    #[test]
    fn queued_notice_orders_song_artist_album() {
        let track = track("t1", "Alpha", "One");
        let (text, header) = queued_notice(&track, false, false);
        assert_eq!(text, "Queued One — Alpha (Album).");
        assert_eq!(header, "📥 Queued:");
        let (text, header) = queued_notice(&track, true, false);
        assert_eq!(text, "Added One — Alpha (Album) to the front of the queue.");
        assert_eq!(header, "📥 Added to the front of the queue:");
        let (text, header) = queued_notice(&track, false, true);
        assert_eq!(text, "Exact match; queued One — Alpha (Album).");
        assert_eq!(header, "📥 Exact match; queued:");
    }

    #[test]
    fn counted_notices_lead_with_an_emoji_and_code_wrap_the_count() {
        let (text, html) = counted_notice(&CountedNotice::Cleared(3));
        assert_eq!(text, "🧹 Cleared 3 queued tracks.");
        assert_eq!(html, "🧹 Cleared <code>3</code> queued tracks.");
        let (text, html) = counted_notice(&CountedNotice::Stopped(12));
        assert_eq!(text, "⏹️ Stopped playback and cleared 12 queued tracks.");
        assert_eq!(
            html,
            "⏹️ Stopped playback and cleared <code>12</code> queued tracks."
        );
        let (text, html) = counted_notice(&CountedNotice::Shuffled(7));
        assert_eq!(text, "🔀 Shuffled 7 queued tracks.");
        assert_eq!(html, "🔀 Shuffled <code>7</code> queued tracks.");
        let (text, html) = counted_notice(&CountedNotice::Cleared(0));
        assert_eq!(text, "🧹 Cleared 0 queued tracks.");
        assert_eq!(html, "🧹 Cleared <code>0</code> queued tracks.");
    }

    #[test]
    fn autoplay_notice_bolds_the_state_behind_a_leading_emoji() {
        let (text, html) = autoplay_notice(true);
        assert_eq!(text, "🔁 Autoplay enabled.");
        assert_eq!(html, "🔁 Autoplay <b>enabled</b>.");
        let (text, html) = autoplay_notice(false);
        assert_eq!(text, "🔁 Autoplay disabled.");
        assert_eq!(html, "🔁 Autoplay <b>disabled</b>.");
    }

    #[test]
    fn queued_html_stacks_song_artist_album_in_a_scrollable_table() {
        let track = track("t1", "Alpha", "One");
        let html = format_queued_html("Queued.", &track, None);
        assert!(html.starts_with("<b>Queued.</b>"));
        assert!(html.contains(
            "<div style=\"overflow-x:auto\"><table><tbody><tr><td style=\"white-space:nowrap\"><b>One</b><br>Alpha<br><em>Album</em></td></tr></tbody></table></div>"
        ));
        assert!(!html.contains("<img"));
    }

    #[test]
    fn queued_html_includes_the_cover_image_cell_when_art_exists() {
        let track = track("t1", "Alpha", "One");
        let html = format_queued_html("Queued.", &track, Some("mxc://example.org/abc"));
        assert!(html.contains(
            "<td><img src=\"mxc://example.org/abc\" width=\"96\" height=\"96\" alt=\"Album cover\"></td><td style=\"white-space:nowrap\"><b>One</b><br>Alpha<br><em>Album</em></td>"
        ));
    }

    #[test]
    fn queue_html_renders_a_scrollable_table_with_duration_column() {
        let tracks = vec![track("t1", "Alpha", "One")];
        let html = format_queue_html(None, &tracks, 1, QUEUE_PAGE_SIZE);
        assert!(html.starts_with("<b>📥 Queue (1 tracks · runtime 3:00):</b>"));
        assert!(html.contains(
            "<div style=\"overflow-x:auto\"><table><tbody><tr><td style=\"white-space:nowrap\">1</td><td style=\"white-space:nowrap\">One</td><td style=\"white-space:nowrap\">Alpha</td><td style=\"white-space:nowrap\">Album</td><td style=\"white-space:nowrap\">3:00</td></tr></tbody></table></div>"
        ));
        assert!(!html.contains("Page "));
        assert!(!html.contains("Now playing"));
    }

    #[test]
    fn queue_html_includes_the_now_playing_line_when_a_track_is_current() {
        let current = track("t0", "Zero", "Now");
        let tracks = vec![track("t1", "Alpha", "One")];
        let html = format_queue_html(Some(&current), &tracks, 1, QUEUE_PAGE_SIZE);
        assert!(html.contains("<b>🎵 Now playing:</b> Zero — <i>Now</i>"));
    }

    #[test]
    fn queue_html_pages_beyond_ten_with_a_page_footer() {
        let tracks: Vec<Track> = (0..12)
            .map(|index| track(&format!("t{index}"), "Alpha", "One"))
            .collect();
        let first = format_queue_html(None, &tracks, 1, QUEUE_PAGE_SIZE);
        assert!(first.contains("<td style=\"white-space:nowrap\">1</td>"));
        assert!(first.contains("<td style=\"white-space:nowrap\">10</td>"));
        assert!(!first.contains("<td style=\"white-space:nowrap\">11</td>"));
        assert!(first.contains("</tbody></table></div>Page 1/2"));
        assert!(!first.contains("React"));
        let second = format_queue_html(None, &tracks, 2, QUEUE_PAGE_SIZE);
        assert!(second.contains("<td style=\"white-space:nowrap\">11</td>"));
        assert!(second.contains("<td style=\"white-space:nowrap\">12</td>"));
        assert!(second.contains("Page 2/2"));
    }

    #[test]
    fn queue_text_pages_beyond_ten_with_a_page_footer() {
        let tracks: Vec<Track> = (0..12)
            .map(|index| track(&format!("t{index}"), "Alpha", "One"))
            .collect();
        let text = format_queue_text(None, &tracks, 1, QUEUE_PAGE_SIZE);
        assert!(text.starts_with("📥 Queue (12 tracks · runtime 36:00):\n"));
        assert!(text.contains("1. Alpha — One"));
        assert!(text.contains("Page 1/2"));
        assert!(!text.contains("React"));
    }

    #[test]
    fn playlists_text_pages_beyond_ten_with_a_page_footer() {
        let playlists: Vec<Playlist> = (0..12)
            .map(|index| Playlist {
                id: format!("p{index}"),
                name: format!("Playlist {index}"),
                song_count: 5,
                duration_seconds: 1234,
            })
            .collect();
        let text = format_playlists_text(&playlists, 1, PLAYLIST_PAGE_SIZE);
        assert!(text.starts_with("🎧 Playlists (12):\n"));
        assert!(text.contains("1. Playlist 0 (5 tracks · 20:34)"));
        assert!(text.contains("10. Playlist 9 (5 tracks · 20:34)"));
        assert!(!text.contains("11. Playlist 10"));
        assert!(text.contains("Page 1/2"));
        let second = format_playlists_text(&playlists, 2, PLAYLIST_PAGE_SIZE);
        assert!(second.contains("11. Playlist 10 (5 tracks · 20:34)"));
        assert!(second.contains("12. Playlist 11 (5 tracks · 20:34)"));
        assert!(second.contains("Page 2/2"));
    }

    #[test]
    fn playlists_html_renders_a_scrollable_table_with_a_page_footer() {
        let playlists: Vec<Playlist> = (0..12)
            .map(|index| Playlist {
                id: format!("p{index}"),
                name: format!("Playlist {index}"),
                song_count: 5,
                duration_seconds: 1234,
            })
            .collect();
        let first = format_playlists_html(&playlists, 1, PLAYLIST_PAGE_SIZE);
        assert!(first.starts_with("<b>🎧 Playlists (12):</b>"));
        assert!(first.contains(
            "<div style=\"overflow-x:auto\"><table><tbody><tr><td style=\"white-space:nowrap\">1</td><td style=\"white-space:nowrap\">Playlist 0</td><td style=\"white-space:nowrap\">5 tracks</td><td style=\"white-space:nowrap\">20:34</td></tr>"
        ));
        assert!(first.contains("<td style=\"white-space:nowrap\">10</td>"));
        assert!(!first.contains("<td style=\"white-space:nowrap\">11</td>"));
        assert!(first.contains("</tbody></table></div>Page 1/2"));
        let second = format_playlists_html(&playlists, 2, PLAYLIST_PAGE_SIZE);
        assert!(second.contains("<td style=\"white-space:nowrap\">12</td>"));
        assert!(second.contains("Page 2/2"));
    }

    #[test]
    fn playlists_html_escapes_names_and_skips_the_footer_for_single_pages() {
        let playlists = vec![Playlist {
            id: "1".to_owned(),
            name: "Jazz & <Blues>".to_owned(),
            song_count: 8,
            duration_seconds: 3661,
        }];
        let html = format_playlists_html(&playlists, 1, PLAYLIST_PAGE_SIZE);
        assert!(html.contains("Jazz &amp; &lt;Blues&gt;"));
        assert!(html.contains("<td style=\"white-space:nowrap\">1:01:01</td>"));
        assert!(!html.contains("Page "));
        let text = format_playlists_text(&playlists, 1, PLAYLIST_PAGE_SIZE);
        assert!(text.starts_with("🎧 Playlists (1):\n"));
        assert!(text.contains("Jazz & <Blues> (8 tracks · 1:01:01)"));
        assert!(!text.contains("Page "));
    }

    #[test]
    fn queue_runtime_sums_every_queued_track_duration() {
        let tracks: Vec<Track> = (0..3).map(|index| track(&format!("t{index}"), "A", "B")).collect();
        assert_eq!(queue_runtime(&tracks), 540);
        assert_eq!(queue_runtime(&[]), 0);
    }

    #[test]
    fn page_count_rounds_up_and_never_zero() {
        assert_eq!(page_count(0, QUEUE_PAGE_SIZE), 1);
        assert_eq!(page_count(10, QUEUE_PAGE_SIZE), 1);
        assert_eq!(page_count(11, QUEUE_PAGE_SIZE), 2);
        assert_eq!(page_count(25, QUEUE_PAGE_SIZE), 3);
    }

    #[test]
    fn advance_page_clamps_at_the_edges() {
        assert_eq!(advance_page(1, -1, 3), 1);
        assert_eq!(advance_page(1, 1, 3), 2);
        assert_eq!(advance_page(3, 1, 3), 3);
        assert_eq!(advance_page(3, -1, 3), 2);
        assert_eq!(advance_page(2, 1, 3), 3);
    }

    #[test]
    fn queue_pagination_keys_seed_both_arrows_only_for_multi_page_queues() {
        assert!(queue_pagination_keys(1).is_empty());
        assert_eq!(queue_pagination_keys(2), vec!["◀️", "▶️"]);
        assert_eq!(queue_pagination_keys(5), vec!["◀️", "▶️"]);
    }

    #[test]
    fn format_duration_switches_to_hours_past_an_hour() {
        assert_eq!(format_duration(0), "0:00");
        assert_eq!(format_duration(180), "3:00");
        assert_eq!(format_duration(3661), "1:01:01");
    }

    #[test]
    fn queue_arrow_direction_reads_the_reaction_keys() {
        let back = MatrixEvent {
            event_type: "m.reaction".to_owned(),
            sender: "@user:example.org".to_owned(),
            content: json!({"m.relates_to": {"rel_type": "m.annotation", "event_id": "$abc", "key": "◀️"}}),
        };
        assert_eq!(queue_arrow_direction(&back), Some(("$abc".to_owned(), -1)));
        let forward = MatrixEvent {
            event_type: "m.reaction".to_owned(),
            sender: "@user:example.org".to_owned(),
            content: json!({"m.relates_to": {"rel_type": "m.annotation", "event_id": "$abc", "key": "▶️"}}),
        };
        assert_eq!(queue_arrow_direction(&forward), Some(("$abc".to_owned(), 1)));
        let other = MatrixEvent {
            event_type: "m.reaction".to_owned(),
            sender: "@user:example.org".to_owned(),
            content: json!({"m.relates_to": {"rel_type": "m.annotation", "event_id": "$abc", "key": "👍"}}),
        };
        assert_eq!(queue_arrow_direction(&other), None);
    }

    #[test]
    fn help_text_lists_every_command_with_args_and_description() {
        let text = format_help_text("!");
        assert!(text.starts_with("📖 Commands:\n"));
        for line in [
            "!play <search> — Search and queue a track",
            "!next <search> — Search and queue a track next",
            "!playlist <name> — Search and queue a playlist",
            "!disco <artist> — Queue an artist's full discography",
            "!pick <number> — Pick a track from a search",
            "!queue — Show the current queue",
            "!clear — Empty the queue",
            "!shuffle — Randomize the queue",
            "!skip — Skip the current track",
            "!stop — Stop playback and clear the queue",
            "!autoplay — Toggle autoplay when the queue empties",
            "!playlists — List all playlists",
        ] {
            assert!(text.lines().any(|actual| actual == line));
        }
        assert_eq!(text.lines().count(), 13);
    }

    #[test]
    fn help_html_tables_commands_beside_descriptions() {
        let html = format_help_html("!");
        assert!(html.starts_with("<b>📖 Commands:</b>"));
        assert!(html.contains(
            "<tr><td><code><b>!play</b> &lt;search&gt;</code></td><td style=\"white-space:nowrap\">Search and queue a track</td></tr>"
        ));
        assert!(html.contains(
            "<tr><td><code><b>!queue</b></code></td><td style=\"white-space:nowrap\">Show the current queue</td></tr>"
        ));
        assert!(html.contains("<div style=\"overflow-x:auto\"><table><tbody>"));
        assert!(html.ends_with("</tbody></table></div>"));
    }
}
