# Matrixdrome

Matrixdrome is a Rust Matrix music bot inspired by [Discodrome](https://github.com/7eventy7/discodrome): it will control Subsonic-compatible music in Matrix rooms and publish audio to Element Call through MatrixRTC/LiveKit.

The initial command contract is:

| Command | Purpose |
| --- | --- |
| `!play <track, album, or playlist>` | Add music to the end of the room queue and start playback |
| `!next <track, album, or playlist>` | Put music next in the queue |
| `!disco <artist>` | Queue an artist's discography |
| `!queue` | Show the current queue |
| `!clear` | Clear pending tracks |
| `!shuffle` | Shuffle pending tracks |
| `!skip` | Skip the current track |
| `!stop` | Stop playback and clear the queue |
| `!autoplay` | Toggle autoplay |
| `!playlists` | List Subsonic playlists |
| `!playlist <name>` | Queue a playlist |

The bot currently connects to Matrix, listens for prefixed room messages, resolves Subsonic tracks/playlists/discographies, and keeps independent in-memory queues per room. Queue controls are available, but tracks do not play yet. MatrixRTC membership and LiveKit audio publishing are the next implementation step. The intended call path is MatrixRTC compatibility mode. The homeserver must expose a configured LiveKit focus, and the bot account needs permission to send Matrix call-membership state events in rooms where it plays. Encrypted call media is not part of this initial scope.

## Secrets and local configuration

I have not opened or accessed `.env`, and this project does not include credentials. Keep your secrets in your local `.env` file; populate it yourself. The bot reads `MATRIX_HOMESERVER`, `MATRIX_USER_ID`, `MATRIX_ACCESS_TOKEN`, `SUBSONIC_SERVER`, `SUBSONIC_USER`, and `SUBSONIC_PASSWORD`. `MATRIX_ROOM_ID` and `BOT_PREFIX` are optional.

## Development

Rust 2024 edition is required. Run the focused command-parser tests with:

```sh
cargo test
```

