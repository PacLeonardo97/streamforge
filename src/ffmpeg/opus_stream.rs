//! Supervised incremental Opus encoding with bounded packet delivery.
use super::{
    Ffmpeg, local_input,
    ogg_opus::{OggOpusReader, Packet},
    supervise_stream, words,
};
use crate::{CancellationToken, Error, Result};
use std::{ffi::OsString, path::Path, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    process::Command,
    sync::mpsc,
};
/// Opus packet duration supported by libopus. Coded duration is independent of
/// pre-skip and final presentation trimming.
#[derive(Debug, Clone, Copy)]
pub enum FrameDuration {
    /// 2.5 ms.
    Ms2_5,
    /// 5 ms.
    Ms5,
    /// 10 ms.
    Ms10,
    /// 20 ms.
    Ms20,
    /// 40 ms.
    Ms40,
    /// 60 ms.
    Ms60,
}
impl FrameDuration {
    fn microseconds(self) -> &'static str {
        match self {
            Self::Ms2_5 => "2500",
            Self::Ms5 => "5000",
            Self::Ms10 => "10000",
            Self::Ms20 => "20000",
            Self::Ms40 => "40000",
            Self::Ms60 => "60000",
        }
    }
    fn argument(self) -> &'static str {
        match self {
            Self::Ms2_5 => "2.5",
            Self::Ms5 => "5",
            Self::Ms10 => "10",
            Self::Ms20 => "20",
            Self::Ms40 => "40",
            Self::Ms60 => "60",
        }
    }
}
/// Explicit process and media configuration; no shell argument interpolation.
#[derive(Debug, Clone, Copy)]
pub struct Config {
    /// One or two channels, encoded at 48 kHz.
    pub channels: u8,
    /// Target bitrate (6,000..=512,000 bits/s).
    pub bit_rate: u32,
    /// Packet duration.
    pub frame_duration: FrameDuration,
    /// Encoder thread budget (1..=64).
    pub threads: u16,
    /// Replayable input position.
    pub seek: Option<Duration>,
    /// Audio gain (0..=16).
    pub volume: f32,
    /// Pace input using FFmpeg's native-rate reading.
    pub realtime: bool,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            channels: 2,
            bit_rate: 96_000,
            frame_duration: FrameDuration::Ms20,
            threads: 1,
            seek: None,
            volume: 1.0,
            realtime: true,
        }
    }
}
/// Actual locally accepted packet totals. They do not confirm remote rendering.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    /// Compressed payload bytes accepted by the caller's bounded queue.
    pub bytes: u64,
    /// Accepted compressed packets.
    pub packets: u64,
    /// Sum of coded 48 kHz samples, including pre-skip/end padding.
    pub coded_samples: u64,
    /// Sum of presentation samples after both trims.
    pub presentation_samples: u64,
}
impl Ffmpeg {
    /// Encode a local file incrementally into a bounded caller-owned packet queue.
    /// Cancellation, closed/slow sinks, parse errors and subprocess errors trigger
    /// child cleanup. Callers must honor packet trim metadata when decoding;
    /// passing raw bytes to a remote codec does not communicate Ogg trimming.
    pub async fn opus_stream(
        &self,
        input: &Path,
        config: Config,
        sink: &mpsc::Sender<Packet>,
        cancel: &CancellationToken,
    ) -> Result<Stats> {
        let input = local_input(input).await?;
        self.opus_stream_input(
            (input.into_os_string(), "file,pipe"),
            config,
            sink,
            cancel,
            None,
        )
        .await
    }
    /// Encode a policy-owned progressive Range bridge without materializing it.
    #[cfg(feature = "torrent")]
    pub async fn opus_stream_bridge(
        &self,
        input: &crate::torrent::http::Bridge,
        config: Config,
        sink: &mpsc::Sender<Packet>,
        cancel: &CancellationToken,
    ) -> Result<Stats> {
        self.opus_stream_input((input.url().into(), "http,tcp"), config, sink, cancel, None)
            .await
    }
    /// Encode a sequential provider byte stream through owned FFmpeg stdin.
    /// Seeking is explicitly unsupported. The provider retains reader ownership;
    /// this operation bounds transfer buffers and observes read/write inactivity.
    pub async fn opus_stream_reader(
        &self,
        reader: &mut (impl AsyncRead + Unpin + Send),
        config: Config,
        sink: &mpsc::Sender<Packet>,
        cancel: &CancellationToken,
    ) -> Result<Stats> {
        if config.seek.is_some() {
            return Err(Error::Unsupported("seeking a sequential Opus input"));
        }
        self.opus_stream_input(
            ("pipe:0".into(), "pipe"),
            config,
            sink,
            cancel,
            Some(reader),
        )
        .await
    }
    async fn opus_stream_input(
        &self,
        (input, protocols): (OsString, &str),
        config: Config,
        sink: &mpsc::Sender<Packet>,
        cancel: &CancellationToken,
        input_reader: Option<&mut (dyn AsyncRead + Unpin + Send)>,
    ) -> Result<Stats> {
        if !(1..=2).contains(&config.channels)
            || !(6_000..=512_000).contains(&config.bit_rate)
            || !(1..=64).contains(&config.threads)
            || !config.volume.is_finite()
            || !(0.0..=16.0).contains(&config.volume)
        {
            return Err(Error::Invalid("invalid Opus stream configuration".into()));
        }
        let _permit = self.process_permit(cancel).await?;
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let mut args = words(&[
            "-hide_banner",
            "-v",
            "error",
            "-nostdin",
            "-protocol_whitelist",
            protocols,
            "-format_whitelist",
            "matroska,webm,mov,mp3,wav,ogg,flac,aac,avi,mpegts",
        ]);
        if config.realtime {
            args.push("-re".into());
        }
        if let Some(seek) = config.seek {
            args.extend(words(&["-ss", &seek.as_secs_f64().to_string()]));
        }
        args.push("-i".into());
        args.push(input);
        args.extend(words(&[
            "-map",
            "0:a:0",
            "-vn",
            "-sn",
            "-dn",
            "-ac",
            &config.channels.to_string(),
            "-ar",
            "48000",
            "-c:a",
            "libopus",
            "-b:a",
            &config.bit_rate.to_string(),
            "-frame_duration",
            config.frame_duration.argument(),
            "-threads",
            &config.threads.to_string(),
            "-af",
            &format!("volume={}", config.volume),
            "-f",
            "ogg",
            "-page_duration",
            config.frame_duration.microseconds(),
            "-flush_packets",
            "1",
            "pipe:1",
        ]));
        let mut child = Command::new(&self.config.ffmpeg)
            .args(args)
            .stdin(if input_reader.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map(|child| self.track_child(child))?;
        let stdin = child.stdin.take();
        let stdout = child.stdout.take().ok_or(Error::Task)?;
        let stderr = child.stderr.take().ok_or(Error::Task)?;
        let mut reader = OggOpusReader::new(
            stdout,
            super::ogg_opus::Config {
                timeout: self.config.timeout,
                ..Default::default()
            },
        )?;
        let forwarding = async {
            let mut stats = Stats::default();
            while let Some(packet) = reader.next_packet(cancel).await? {
                let bytes = packet.data.len() as u64;
                let coded = u64::from(packet.samples);
                let presentation = u64::from(packet.presentation_samples());
                crate::core::bounded(cancel, self.config.timeout, async {
                    sink.send(packet)
                        .await
                        .map_err(|_| Error::Provider("Opus sink closed".into()))
                })
                .await?;
                stats.bytes = stats
                    .bytes
                    .checked_add(bytes)
                    .ok_or(Error::Exhausted("Opus byte count"))?;
                stats.packets = stats
                    .packets
                    .checked_add(1)
                    .ok_or(Error::Exhausted("Opus packet count"))?;
                stats.coded_samples = stats
                    .coded_samples
                    .checked_add(coded)
                    .ok_or(Error::Exhausted("Opus sample count"))?;
                stats.presentation_samples = stats
                    .presentation_samples
                    .checked_add(presentation)
                    .ok_or(Error::Exhausted("Opus presentation count"))?;
            }
            Ok(stats)
        };
        let feeding = async {
            let Some(reader) = input_reader else {
                return Ok(());
            };
            let mut stdin = stdin.ok_or(Error::Task)?;
            let mut buffer = vec![0u8; 8192].into_boxed_slice();
            loop {
                let count = crate::core::bounded(cancel, self.config.timeout, async {
                    reader.read(&mut buffer).await.map_err(Error::Io)
                })
                .await?;
                if count == 0 {
                    break;
                }
                crate::core::bounded(cancel, self.config.timeout, async {
                    stdin.write_all(&buffer[..count]).await.map_err(Error::Io)
                })
                .await?;
            }
            stdin.shutdown().await?;
            Ok::<_, Error>(())
        };
        let operation = async {
            let (stats, ()) = tokio::try_join!(forwarding, feeding)?;
            Ok(stats)
        };
        let result = supervise_stream(
            &mut child,
            stderr,
            operation,
            self.config.timeout,
            self.config.stderr_bytes,
            cancel,
        )
        .await;
        child.finish(&result, false);
        result
    }
}
