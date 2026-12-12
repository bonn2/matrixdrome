use std::process::Stdio;

use anyhow::{Context, Result, bail};
use futures_util::StreamExt;
use livekit::{
    Room, RoomOptions,
    options::{AudioEncoding, TrackPublishOptions},
    track::{LocalAudioTrack, LocalTrack, TrackSource},
    webrtc::{
        audio_source::native::NativeAudioSource,
        prelude::{AudioFrame, AudioSourceOptions, RtcAudioSource},
    },
};
use reqwest::Response;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::Command,
};
use tokio_util::sync::CancellationToken;

const SAMPLE_RATE: u32 = 48_000;
const CHANNELS: u32 = 2;
const SAMPLES_PER_FRAME: usize = 960;
const BYTES_PER_FRAME: usize = SAMPLES_PER_FRAME * CHANNELS as usize * std::mem::size_of::<i16>();
const MAX_AUDIO_BITRATE: u64 = 510_000;

pub struct LiveKitAudioPublisher {
    room: Room,
    source: NativeAudioSource,
}

impl LiveKitAudioPublisher {
    pub async fn connect(url: &str, jwt: &str) -> Result<Self> {
        let (room, events) = Room::connect(url, jwt, RoomOptions::default())
            .await
            .context("failed to connect to the MatrixRTC LiveKit room")?;
        drop(events);
        let source =
            NativeAudioSource::new(AudioSourceOptions::default(), SAMPLE_RATE, CHANNELS, 1_000);
        let track = LocalAudioTrack::create_audio_track(
            "matrixdrome-music",
            RtcAudioSource::Native(source.clone()),
        );
        room.local_participant()
            .publish_track(
                LocalTrack::Audio(track),
                TrackPublishOptions {
                    source: TrackSource::Microphone,
                    audio_encoding: Some(AudioEncoding {
                        max_bitrate: MAX_AUDIO_BITRATE,
                    }),
                    ..Default::default()
                },
            )
            .await
            .context("failed to publish the Matrixdrome audio track")?;

        Ok(Self { room, source })
    }

    pub async fn play_stream(
        &self,
        ffmpeg_path: &str,
        response: Response,
        cancellation: CancellationToken,
    ) -> Result<bool> {
        let mut child = Command::new(ffmpeg_path)
            .args([
                "-hide_banner",
                "-loglevel",
                "error",
                "-nostdin",
                "-i",
                "pipe:0",
                "-f",
                "s16le",
                "-ac",
                "2",
                "-ar",
                "48000",
                "pipe:1",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .with_context(|| format!("failed to start FFmpeg at '{ffmpeg_path}'"))?;

        let mut stdin = child
            .stdin
            .take()
            .context("FFmpeg stdin was not available")?;
        let mut stdout = child
            .stdout
            .take()
            .context("FFmpeg stdout was not available")?;
        let mut stream = response.bytes_stream();
        let source = self.source.clone();
        let input_task = tokio::spawn(async move {
            while let Some(chunk) = stream.next().await {
                let chunk = chunk.context("failed to read the Subsonic audio stream")?;
                stdin
                    .write_all(&chunk)
                    .await
                    .context("failed to write audio data to FFmpeg")?;
            }
            Ok::<(), anyhow::Error>(())
        });

        let mut pending = Vec::with_capacity(BYTES_PER_FRAME * 2);
        let mut buffer = [0_u8; 8192];
        loop {
            let count = tokio::select! {
                _ = cancellation.cancelled() => {
                    child.kill().await.context("failed to stop FFmpeg")?;
                    input_task.abort();
                    let _ = input_task.await;
                    let _ = child.wait().await;
                    return Ok(false);
                }
                result = stdout.read(&mut buffer) => {
                    result.context("failed to read decoded audio from FFmpeg")?
                }
            };
            if count == 0 {
                break;
            }
            pending.extend_from_slice(&buffer[..count]);
            while pending.len() >= BYTES_PER_FRAME {
                let frame_bytes = pending.drain(..BYTES_PER_FRAME).collect::<Vec<_>>();
                let samples = frame_bytes
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .copied()
                    .map(i16::from_le_bytes)
                    .collect::<Vec<_>>();
                let frame = AudioFrame {
                    data: samples.into(),
                    sample_rate: SAMPLE_RATE,
                    num_channels: CHANNELS,
                    samples_per_channel: SAMPLES_PER_FRAME as u32,
                };
                source
                    .capture_frame(&frame)
                    .await
                    .context("failed to publish an audio frame to LiveKit")?;
            }
        }

        input_task
            .await
            .context("Subsonic audio stream task panicked")??;
        let status = child.wait().await.context("failed to wait for FFmpeg")?;
        if !status.success() {
            bail!("FFmpeg exited with status {status}");
        }
        if !pending.is_empty() {
            pending.resize(BYTES_PER_FRAME, 0);
            let samples = pending
                .as_chunks::<2>()
                .0
                .iter()
                .copied()
                .map(i16::from_le_bytes)
                .collect::<Vec<_>>();
            let frame = AudioFrame {
                data: samples.into(),
                sample_rate: SAMPLE_RATE,
                num_channels: CHANNELS,
                samples_per_channel: SAMPLES_PER_FRAME as u32,
            };
            self.source
                .capture_frame(&frame)
                .await
                .context("failed to publish final audio frame to LiveKit")?;
        }
        Ok(true)
    }

    pub async fn disconnect(self) -> Result<()> {
        self.room
            .close()
            .await
            .context("failed to disconnect from LiveKit")
    }
}
