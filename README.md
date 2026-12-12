# Matrixdrome

Matrixdrome is a Rust Matrix music bot inspired by [Discodrome](https://github.com/7eventy7/discodrome): it will control Subsonic-compatible music in Matrix rooms and publish audio to Element Call through MatrixRTC/LiveKit.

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
| `!stop` | Stop playback and clear the queue |
| `/disconnect` or `!disconnect` | Leave voice and pause playback, preserving the queue |
| `!autoplay` | Toggle autoplay |
| `!playlists` | List Subsonic playlists |
| `!playlist <name>` | Queue a playlist |

The bot connects to Matrix, listens for prefixed room messages, resolves songs and playlists from a Subsonic-compatible server, and maintains an in-memory queue per room. When a queue starts, it joins that room's MatrixRTC compatibility call, obtains a LiveKit token through the homeserver's configured focus, and publishes FFmpeg-decoded audio. Call membership is renewed every 30 minutes while playback is active. `/disconnect` leaves the call and pauses playback without clearing the queue; a subsequent play, playlist, discography, or autoplay action resumes playback. Queue state is not persisted across restarts. Encrypted call media is not supported.

The homeserver must expose a LiveKit focus. The bot account must be joined to the room and have permission to send `org.matrix.msc3401.call.member` state events (often power level 50 in existing rooms). Make sure the configured FFmpeg binary exists in the bot runtime and that outbound Matrix/LiveKit connectivity, including UDP media traffic, is available.

## Secrets and local configuration

I have not opened or accessed `.env`, and this project does not include credentials. Keep your secrets in your local `.env` file; populate it yourself. The bot reads `MATRIX_HOMESERVER`, `MATRIX_USER_ID`, `MATRIX_ACCESS_TOKEN`, `SUBSONIC_SERVER`, `SUBSONIC_USER`, and `SUBSONIC_PASSWORD`. `MATRIX_ROOM_ID`, `MATRIX_DEVICE_ID`, `MATRIXRTC_SERVICE_URL`, `BOT_PREFIX`, and `FFMPEG_PATH` are optional. `MATRIXRTC_SERVICE_URL` overrides homeserver transport discovery; `FFMPEG_PATH` defaults to `ffmpeg`.

## Development

Rust 2024 edition is required. Run the tests with:

```sh
cargo test
```

## Docker deployment

Docker Compose keeps the bot isolated from other services and works the same way for local testing and deployment in your Proxmox LXC. Install Docker Engine and the Compose plugin in the LXC, then copy `.env.example` to `.env` and fill in the values yourself. The `.dockerignore` prevents `.env` and other environment files from entering the image build context.

Build and start the bot from the repository directory:

```sh
docker compose up -d --build
docker compose logs -f matrixdrome
```

Stop it with `docker compose down`. The container runs as a non-root user, has a read-only root filesystem, drops Linux capabilities, and has memory/CPU limits. Queue state is in memory and will be lost when the container restarts. Allow outbound Matrix HTTPS and LiveKit signaling/media traffic from the LXC.

