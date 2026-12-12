# Matrixdrome

Matrixdrome is a Rust Matrix music bot that controls Subsonic-compatible music in Matrix rooms and publishes audio to Element Call through MatrixRTC/LiveKit.

The initial command contract is:

| Command | Purpose |
| --- | --- |
| `!play <track search>` | Add the best matching song to the room queue and start playback |
| `!next <track search>` | Put the best matching song next in the queue |
| `!disco <artist>` | Queue an artist's discography |
| `!queue` | Show the current queue |
| `!clear` | Clear pending tracks |
| `!shuffle` | Shuffle pending tracks |
| `!skip` | Skip the current track |
| `!stop` | Stop playback, clear the queue, and leave the voice call |
| `!autoplay` | Toggle autoplay |
| `!playlists` | List Subsonic playlists |
| `!playlist <name>` | Queue a playlist |

The bot connects to Matrix, listens for prefixed room messages, resolves songs and playlists from a Subsonic-compatible server, and maintains an in-memory queue per room. It requests the original Subsonic stream (`format=raw`), then converts it to 48 kHz stereo PCM for LiveKit. The maximum Opus bitrate defaults to 128 kbps and can be configured from 6 to 510 kbps. WebRTC may adapt bitrate to network conditions, and Opus is lossy, so this is not bit-perfect FLAC playback. Call membership is renewed every 30 minutes while playback is active. `!stop` stops playback, clears the queue, and leaves the voice call. Queue state is not persisted across restarts. Encrypted call media is not supported.

The homeserver must expose a LiveKit focus. The bot account must be joined to the room and have permission to send `org.matrix.msc3401.call.member` state events (often power level 50 in existing rooms). Make sure the configured FFmpeg binary exists in the bot runtime and that outbound Matrix/LiveKit connectivity, including UDP media traffic, is available.

## Configuration

Populate the required settings in your local `.env` file. The bot reads `MATRIX_HOMESERVER`, `MATRIX_USER_ID`, `MATRIX_ACCESS_TOKEN`, `SUBSONIC_SERVER`, `SUBSONIC_USER`, and `SUBSONIC_PASSWORD`. `MATRIX_ROOM_ID`, `MATRIX_DEVICE_ID`, `MATRIXRTC_SERVICE_URL`, `BOT_PREFIX`, `FFMPEG_PATH`, and `AUDIO_MAX_BITRATE_KBPS` are optional. The audio bitrate defaults to 128 kbps; set `AUDIO_MAX_BITRATE_KBPS` to an integer from 6 to 510 to change its ceiling. `MATRIXRTC_SERVICE_URL` overrides homeserver transport discovery; `FFMPEG_PATH` defaults to `ffmpeg`.

## Development

Rust 2024 edition is required. Run the tests with:

```sh
cargo test
```

## Docker deployment

Docker Compose keeps the bot isolated from other services. Releases are built and published to GitHub Container Registry (GHCR) when a `v*` version tag is pushed. Each release is published with its version number and the rolling `latest` tag; Compose uses a pinned version tag. Install Docker Engine and the Compose plugin in the Proxmox LXC, then copy `.env.example` to `.env` and fill in the values yourself.

The GHCR package must be public for anonymous pulls. If it is private, authenticate on the LXC with a GitHub token that has `read:packages`:

```sh
docker login ghcr.io -u <github-username>
```

From the repository directory, pull and start the released image:

```sh
docker compose pull
docker compose up -d
docker compose logs -f matrixdrome
```

To update to a newly published version, update the image tag in `compose.yaml`, then run `docker compose pull` and `docker compose up -d`. Stop it with `docker compose down`. The container runs as a non-root user, has a read-only root filesystem, drops Linux capabilities, and has memory/CPU limits. Queue state is in memory and will be lost when the container restarts. Allow outbound GitHub Container Registry, Matrix HTTPS, and LiveKit signaling/media traffic from the LXC.

For local development, build the image directly with `docker build -t matrixdrome:local .`; `.dockerignore` keeps `.env` and other environment files out of the build context.

