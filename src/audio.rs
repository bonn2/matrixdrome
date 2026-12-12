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
        stats::RtcStats,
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
const STEREO_DIAGNOSTIC_SAMPLE_PAIRS: usize = SAMPLE_RATE as usize * 2;

#[derive(Default)]
struct StereoOutputDiagnostic {
    sample_pairs: usize,
    active_pairs: usize,
    distinct_pairs: usize,
}

impl StereoOutputDiagnostic {
    fn observe(&mut self, samples: &[i16]) -> bool {
        for pair in samples.as_chunks::<2>().0 {
            if self.sample_pairs == STEREO_DIAGNOSTIC_SAMPLE_PAIRS {
                break;
            }
            self.sample_pairs += 1;
            if pair[0] != 0 || pair[1] != 0 {
                self.active_pairs += 1;
                if pair[0] != pair[1] {
                    self.distinct_pairs += 1;
                }
            }
        }
        self.sample_pairs == STEREO_DIAGNOSTIC_SAMPLE_PAIRS
    }
}

pub struct LiveKitAudioPublisher {
    room: Room,
    source: NativeAudioSource,
}

impl LiveKitAudioPublisher {
    pub async fn connect(url: &str, jwt: &str, max_bitrate_bps: u64) -> Result<Self> {
        let mut room_options = RoomOptions::default();
        room_options.auto_subscribe = false;
        let (room, events) = Room::connect(url, jwt, room_options)
            .await
            .context("failed to connect to the MatrixRTC LiveKit room")?;
        drop(events);
        eprintln!(
            "LiveKit single-peer connection active: {}",
            room.is_single_peer_connection_active()
        );
        let source =
            NativeAudioSource::new(AudioSourceOptions::default(), SAMPLE_RATE, CHANNELS, 1_000);
        let track = LocalAudioTrack::create_audio_track(
            "matrixdrome-music",
            RtcAudioSource::Native(source.clone()),
        );
        let publication = room
            .local_participant()
            .publish_track(
                LocalTrack::Audio(track),
                TrackPublishOptions {
                    source: TrackSource::Microphone,
                    stereo: true,
                    red: false,
                    audio_encoding: Some(AudioEncoding {
                        max_bitrate: max_bitrate_bps,
                    }),
                    ..Default::default()
                },
            )
            .await
            .context("failed to publish the Matrixdrome audio track")?;
        eprintln!(
            "LiveKit stereo track feature reported: {}",
            publication
                .audio_features()
                .contains(&livekit::prelude::AudioTrackFeature::TfStereo)
        );

        Ok(Self { room, source })
    }

    async fn log_opus_codec_stats(&self) -> Result<()> {
        let stats = self
            .room
            .get_stats()
            .await
            .context("failed to read LiveKit publisher stats")?;
        let mut found_opus = false;
        let mut found_outbound_audio = false;
        for stat in stats.publisher_stats {
            match stat {
                RtcStats::Codec(codec)
                    if codec.codec.mime_type.eq_ignore_ascii_case("audio/opus") =>
                {
                    eprintln!(
                        "LiveKit outbound Opus: channels={}, fmtp={}",
                        codec.codec.channels, codec.codec.sdp_fmtp_line
                    );
                    found_opus = true;
                }
                RtcStats::OutboundRtp(rtp) if rtp.stream.kind == "audio" => {
                    eprintln!(
                        "LiveKit outbound audio RTP: packets={}, bytes={}, active={}",
                        rtp.sent.packets_sent, rtp.sent.bytes_sent, rtp.outbound.active
                    );
                    found_outbound_audio = true;
                }
                _ => {}
            }
        }
        if !found_opus {
            eprintln!("LiveKit publisher stats contain no negotiated Opus codec entry");
        }
        if !found_outbound_audio {
            eprintln!("LiveKit publisher stats contain no outbound audio RTP entry");
        }
        Ok(())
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
        let mut stereo_diagnostic = StereoOutputDiagnostic::default();
        let mut stereo_diagnostic_logged = false;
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
                let stereo_diagnostic_ready =
                    !stereo_diagnostic_logged && stereo_diagnostic.observe(&samples);
                if stereo_diagnostic_ready {
                    eprintln!(
                        "FFmpeg PCM stereo check after 2 seconds: {} of {} non-silent sample pairs differ",
                        stereo_diagnostic.distinct_pairs, stereo_diagnostic.active_pairs
                    );
                }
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
                if stereo_diagnostic_ready {
                    if let Err(error) = self.log_opus_codec_stats().await {
                        eprintln!("failed to inspect LiveKit Opus stats: {error:#}");
                    }
                    stereo_diagnostic_logged = true;
                }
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
