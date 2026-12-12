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

The bot connects to Matrix, listens for prefixed room messages, resolves songs and playlists from a Subsonic-compatible server, and maintains an in-memory queue per room. It requests the original Subsonic stream (`format=raw`), then converts it to 48 kHz stereo PCM for LiveKit and requests a 510 kbps maximum Opus bitrate. WebRTC may adapt bitrate to network conditions, and Opus is lossy, so this is not bit-perfect FLAC playback. Call membership is renewed every 30 minutes while playback is active. `/disconnect` leaves the call and pauses playback without clearing the queue; a subsequent play, playlist, discography, or autoplay action resumes playback. Queue state is not persisted across restarts. Encrypted call media is not supported.

The homeserver must expose a LiveKit focus. The bot account must be joined to the room and have permission to send `org.matrix.msc3401.call.member` state events (often power level 50 in existing rooms). Make sure the configured FFmpeg binary exists in the bot runtime and that outbound Matrix/LiveKit connectivity, including UDP media traffic, is available.

## Secrets and local configuration

I have not opened or accessed `.env`, and this project does not include credentials. Keep your secrets in your local `.env` file; populate it yourself. The bot reads `MATRIX_HOMESERVER`, `MATRIX_USER_ID`, `MATRIX_ACCESS_TOKEN`, `SUBSONIC_SERVER`, `SUBSONIC_USER`, and `SUBSONIC_PASSWORD`. `MATRIX_ROOM_ID`, `MATRIX_DEVICE_ID`, `MATRIXRTC_SERVICE_URL`, `BOT_PREFIX`, and `FFMPEG_PATH` are optional. `MATRIXRTC_SERVICE_URL` overrides homeserver transport discovery; `FFMPEG_PATH` defaults to `ffmpeg`.

## Development

Rust 2024 edition is required. Run the tests with:

```sh
cargo test
```

## Docker deployment

Docker Compose keeps the bot isolated from other services. The production Compose file pulls the versioned image from the Forgejo Container Registry. Install Docker Engine and the Compose plugin in the Proxmox LXC, then copy `.env.example` to `.env` and fill in the values yourself.

The current Forgejo registry endpoint is HTTP at `192.168.1.101:3000`. Docker requires explicitly allowing this insecure registry on each Docker host. On the Proxmox LXC, add the following property to `/etc/docker/daemon.json`, preserving any existing settings:

```json
{
  "insecure-registries": ["192.168.1.101:3000"]
}
```

Restart Docker after changing its daemon configuration. This can briefly interrupt the other containers on that Docker host. In Docker Desktop, add the same `insecure-registries` entry under **Settings > Docker Engine**, preserving existing JSON settings, and apply the change. HTTP does not encrypt registry traffic; use this only on a trusted network.

Authenticate to Forgejo's registry on the LXC (and on Docker Desktop if building or publishing there):

```sh
docker login 192.168.1.101:3000
```

From the repository directory, pull and start the released image:

```sh
docker compose pull
docker compose up -d
docker compose logs -f matrixdrome
```

To update to a newly published version, update the image tag in `compose.yaml`, then run `docker compose pull` and `docker compose up -d`. Stop it with `docker compose down`. The container runs as a non-root user, has a read-only root filesystem, drops Linux capabilities, and has memory/CPU limits. Queue state is in memory and will be lost when the container restarts. Allow outbound Matrix HTTPS and LiveKit signaling/media traffic from the LXC.

For local development, build the image directly with `docker build -t matrixdrome:local .`; `.dockerignore` keeps `.env` and other environment files out of the build context.

