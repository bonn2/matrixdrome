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

The bot requests the original Subsonic stream (`format=raw`), then converts it to 48 kHz stereo PCM for LiveKit. The maximum Opus bitrate defaults to 128 kbps and can be configured from 6 to 510 kbps with `AUDIO_MAX_BITRATE_KBPS`. WebRTC may adapt bitrate to network conditions, and Opus is lossy, so this is not bit-perfect FLAC playback. Call membership is renewed every 30 minutes while playback is active.

## Requirements and limitations

- Create a dedicated Matrix user for the bot on your homeserver and obtain an access token for that account through a Matrix client or your homeserver's login flow. If registration is disabled, ask your homeserver administrator to create the account. Put its full user ID and token in `.env`.
- Invite the bot account to each room where it should play. Rooms must not be encrypted; encrypted rooms and encrypted messages are unsupported.
- The homeserver must expose a LiveKit focus. Set the bot's room power level to moderator (commonly level 50) so it can send `org.matrix.msc3401.call.member` state events in each room.
- Playback and queues are per room: one track plays at a time in each room, and different rooms can play concurrently. Actual capacity depends on the resources available to the container. Queues are in memory and are lost when the bot restarts.
- `!stop` stops playback, clears that room's queue, and leaves its voice call.

## Run the published container

Install Docker Engine and the Compose plugin in your LXC or Linux host. Create a directory for the bot, then save the following as `compose.yaml` in that directory:

```sh
mkdir matrixdrome
cd matrixdrome
```

```yaml
services:
  matrixdrome:
    image: ghcr.io/lemonjoey/matrixdrome:latest
    container_name: matrixdrome
    volumes:
      - ./.env:/home/matrixdrome/.env:ro
    restart: unless-stopped
```

Create `.env` in the same directory by copying this template and replacing the example values with your own:

```dotenv
# Matrix bot account
MATRIX_HOMESERVER=https://your-matrix-homeserver
MATRIX_USER_ID=@matrixdrome:your-server-name
MATRIX_ACCESS_TOKEN=replace-with-the-bot-account-access-token
# Optional: leave blank to use the device ID returned by Matrix for this token.
# Set explicitly if the homeserver does not return one.
MATRIX_DEVICE_ID=

# Optional room ID to restrict the bot to one room. Leave empty for joined rooms.
MATRIX_ROOM_ID=

# Subsonic-compatible music server (Navidrome, Gonic, Airsonic, etc.)
SUBSONIC_SERVER=https://your-subsonic-server
SUBSONIC_USER=your-subsonic-username
SUBSONIC_PASSWORD=your-subsonic-password
# "token" is recommended; alternatively use "plaintext".
SUBSONIC_AUTH_MODE=token

# Optional behavior
BOT_PREFIX=!
# Opus audio bitrate ceiling in kbps (6-510); defaults to 128 for stereo music.
AUDIO_MAX_BITRATE_KBPS=128
```

Start it and view its logs:

```sh
docker compose pull
docker compose up -d
docker compose logs -f matrixdrome
```

To update to the latest image, run `docker compose pull` and `docker compose up -d`. Stop the bot with `docker compose down`. If you store `.env` somewhere else, change the host-side path in the volume mapping to point to it.

## Development

Rust 2024 edition is required. Run the tests with:

```sh
cargo test
```

## Configuration reference

The required settings are `MATRIX_HOMESERVER`, `MATRIX_USER_ID`, `MATRIX_ACCESS_TOKEN`, `SUBSONIC_SERVER`, `SUBSONIC_USER`, and `SUBSONIC_PASSWORD`. Optional settings are `MATRIX_ROOM_ID` (restricts the bot to one room), `MATRIX_DEVICE_ID`, `MATRIXRTC_SERVICE_URL`, `BOT_PREFIX`, `FFMPEG_PATH`, `SUBSONIC_AUTH_MODE`, and `AUDIO_MAX_BITRATE_KBPS`. The audio bitrate defaults to 128 kbps; set `AUDIO_MAX_BITRATE_KBPS` to an integer from 6 to 510 to change its ceiling. `MATRIXRTC_SERVICE_URL` overrides homeserver transport discovery; `FFMPEG_PATH` defaults to `ffmpeg`. `SUBSONIC_AUTH_MODE` supports `token` (recommended) or `plaintext`.

## Build the container from source

Clone the repository on a machine with Docker Engine and Compose installed. The `.env` file belongs in the repository root, alongside `compose.yaml`:

```sh
git clone https://github.com/lemonjoey/matrixdrome.git
cd matrixdrome
cp .env.example .env
```

Edit `.env` with your own Matrix and Subsonic settings. Save the following as `compose.build.yaml` in the repository root; it overrides the published image with a local build:

```yaml
services:
  matrixdrome:
    build:
      context: .
    image: matrixdrome:local
    pull_policy: build
```

Build and run the local image with both Compose files:

```sh
docker compose -f compose.yaml -f compose.build.yaml up -d --build
docker compose -f compose.yaml -f compose.build.yaml logs -f matrixdrome
```

Stop it with:

```sh
docker compose -f compose.yaml -f compose.build.yaml down
```

The Docker build excludes `.env` from the build context; Compose passes it to the container at runtime.

