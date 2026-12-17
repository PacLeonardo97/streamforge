//! Supervised incremental Opus encoding with bounded packet delivery.
use super::{
    Ffmpeg, local_input,
    ogg_opus::{OggOpusReader, Packet},
    supervise_stream, words,
};
use crate::{CancellationToken, Error, Result};
use std::{ffi::OsString, path::Path, process::Stdio, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    process::Command,
    sync::{Semaphore, mpsc},
};

/// Dynamic linear audio gain callback invoked per 20 ms PCM frame (`0.0..=2.0`).
pub type GainFn = Arc<dyn Fn() -> f32 + Send + Sync>;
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
    /// Successful encoder completion stops feeding without requiring provider EOF.
    /// Provider read errors remain failures, including a provider's BrokenPipe.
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
        let encoder_finished = CancellationToken::new();
        let feeding = super::feed_stdin(
            input_reader,
            stdin,
            self.config.timeout,
            cancel,
            &encoder_finished,
        );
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
            Some(&encoder_finished),
        )
        .await;
        child.finish(&result, false);
        result
    }

    /// Encode a local file into bounded Opus packets with dynamic per-frame PCM gain.
    /// Uses a backpressured two-stage FFmpeg pipeline (decode PCM -> scale -> encode Ogg/Opus)
    /// so runtime volume changes apply within ~100-200 ms without restarting the stream.
    pub async fn opus_stream_live_gain(
        &self,
        input: &Path,
        config: Config,
        gain: GainFn,
        sink: &mpsc::Sender<Packet>,
        cancel: &CancellationToken,
    ) -> Result<Stats> {
        let input = local_input(input).await?;
        self.opus_stream_live_gain_input(
            (input.into_os_string(), "file,pipe"),
            config,
            gain,
            sink,
            cancel,
            None,
        )
        .await
    }

    /// Encode a sequential byte reader into bounded Opus packets with dynamic per-frame PCM gain.
    /// Seeking is unsupported for sequential inputs.
    pub async fn opus_stream_reader_live_gain(
        &self,
        reader: &mut (impl AsyncRead + Unpin + Send),
        config: Config,
        gain: GainFn,
        sink: &mpsc::Sender<Packet>,
        cancel: &CancellationToken,
    ) -> Result<Stats> {
        if config.seek.is_some() {
            return Err(Error::Unsupported("seeking a sequential Opus input"));
        }
        self.opus_stream_live_gain_input(
            ("pipe:0".into(), "pipe"),
            config,
            gain,
            sink,
            cancel,
            Some(reader),
        )
        .await
    }

    async fn opus_stream_live_gain_input(
        &self,
        (input, protocols): (OsString, &str),
        config: Config,
        gain: GainFn,
        sink: &mpsc::Sender<Packet>,
        cancel: &CancellationToken,
        input_reader: Option<&mut (dyn AsyncRead + Unpin + Send)>,
    ) -> Result<Stats> {
        if !(1..=2).contains(&config.channels)
            || !(6_000..=512_000).contains(&config.bit_rate)
            || !(1..=64).contains(&config.threads)
        {
            return Err(Error::Invalid("invalid Opus stream configuration".into()));
        }
        let _permits = self.process_permits(2, cancel).await?;
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }

        let mut dec_args = words(&[
            "-hide_banner",
            "-v",
            "error",
            "-nostdin",
            "-protocol_whitelist",
            protocols,
            "-threads",
            &config.threads.to_string(),
        ]);
        if let Some(seek) = config.seek {
            dec_args.extend(words(&["-ss", &seek.as_secs_f64().to_string()]));
        }
        dec_args.push("-i".into());
        dec_args.push(input);
        dec_args.extend(words(&[
            "-vn",
            "-sn",
            "-dn",
            "-ac",
            &config.channels.to_string(),
            "-ar",
            "48000",
            "-f",
            "s16le",
            "pipe:1",
        ]));

        let mut decoder = Command::new(&self.config.ffmpeg)
            .args(dec_args)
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

        let enc_args = words(&[
            "-hide_banner",
            "-v",
            "error",
            "-threads",
            &config.threads.to_string(),
            "-probesize",
            "32",
            "-analyzeduration",
            "0",
            "-f",
            "s16le",
            "-ac",
            &config.channels.to_string(),
            "-ar",
            "48000",
            "-i",
            "pipe:0",
            "-c:a",
            "libopus",
            "-b:a",
            &config.bit_rate.to_string(),
            "-vbr",
            "on",
            "-application",
            "audio",
            "-frame_duration",
            config.frame_duration.argument(),
            "-flush_packets",
            "1",
            "-page_duration",
            config.frame_duration.microseconds(),
            "-f",
            "ogg",
            "pipe:1",
        ]);

        let mut encoder = match Command::new(&self.config.ffmpeg)
            .args(enc_args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map(|child| self.track_child(child))
        {
            Ok(child) => child,
            Err(err) => {
                let _ = decoder.kill().await;
                let _ = decoder.wait().await;
                let res: Result<Stats> = Err(err.into());
                decoder.finish(&res, false);
                return res;
            }
        };

        let dec_stdin = decoder.stdin.take();
        let mut dec_stdout = decoder.stdout.take().ok_or(Error::Task)?;
        let dec_stderr = decoder.stderr.take().ok_or(Error::Task)?;
        let mut enc_stdin = encoder.stdin.take().ok_or(Error::Task)?;
        let enc_stdout = encoder.stdout.take().ok_or(Error::Task)?;
        let enc_stderr = encoder.stderr.take().ok_or(Error::Task)?;

        let dec_stderr_limit = self.config.stderr_bytes;
        let dec_stderr_task =
            tokio::spawn(async move { super::capture(dec_stderr, dec_stderr_limit).await });

        let mut reader = OggOpusReader::new(
            enc_stdout,
            super::ogg_opus::Config {
                timeout: self.config.timeout,
                ..Default::default()
            },
        )?;

        // Cap pre-scaled audio to 10 frames (~200 ms) so libopus emits headers immediately
        // while keeping live volume updates responsive.
        let credits = Arc::new(Semaphore::new(10));
        let credits_for_pcm = Arc::clone(&credits);
        let cancel_for_pcm = cancel.clone();
        let frame_bytes = 960 * usize::from(config.channels) * 2;

        let pcm_pump = tokio::spawn(async move {
            let mut frame_buf = vec![0u8; frame_bytes];
            let mut scaled = Vec::with_capacity(frame_bytes);
            let mut outcome: Result<()> = Ok(());
            loop {
                let permit = tokio::select! {
                    biased;
                    () = cancel_for_pcm.cancelled() => {
                        outcome = Err(Error::Cancelled);
                        break;
                    }
                    permit = credits_for_pcm.acquire() => match permit {
                        Ok(p) => p,
                        Err(_) => break,
                    },
                };
                permit.forget();

                let mut filled = 0usize;
                let mut eof = false;
                while filled < frame_buf.len() {
                    let read_res = tokio::select! {
                        biased;
                        () = cancel_for_pcm.cancelled() => {
                            outcome = Err(Error::Cancelled);
                            eof = true;
                            break;
                        }
                        res = dec_stdout.read(&mut frame_buf[filled..]) => res,
                    };
                    match read_res {
                        Ok(0) => {
                            eof = true;
                            break;
                        }
                        Err(err) => {
                            outcome = Err(Error::Io(err));
                            eof = true;
                            break;
                        }
                        Ok(n) => filled += n,
                    }
                }
                let even_n = filled & !1;
                if even_n > 0 && outcome.is_ok() {
                    scale_s16le_pcm(&frame_buf[..even_n], gain(), &mut scaled);
                    if let Err(err) = enc_stdin.write_all(&scaled).await {
                        outcome = if cancel_for_pcm.is_cancelled() {
                            Err(Error::Cancelled)
                        } else {
                            Err(Error::Io(err))
                        };
                        break;
                    }
                    if let Err(err) = enc_stdin.flush().await {
                        outcome = if cancel_for_pcm.is_cancelled() {
                            Err(Error::Cancelled)
                        } else {
                            Err(Error::Io(err))
                        };
                        break;
                    }
                }
                if eof {
                    break;
                }
            }
            let _ = enc_stdin.shutdown().await;
            outcome
        });

        let credits_for_fwd = Arc::clone(&credits);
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
                credits_for_fwd.add_permits(1);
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

        let encoder_finished = CancellationToken::new();
        let feeding = super::feed_stdin(
            input_reader,
            dec_stdin,
            self.config.timeout,
            cancel,
            &encoder_finished,
        );
        let operation = async {
            let (stats, ()) = tokio::try_join!(forwarding, feeding)?;
            Ok(stats)
        };
        let enc_result = supervise_stream(
            &mut encoder,
            enc_stderr,
            operation,
            self.config.timeout,
            self.config.stderr_bytes,
            cancel,
            Some(&encoder_finished),
        )
        .await;

        let mut final_result = enc_result;
        let mut decoder_unsuccessful = false;

        if final_result.is_ok() && !cancel.is_cancelled() {
            // Normal encoder EOF: wait for pcm_pump and the PCM decoder's real exit status
            // so a mid-stream decoder failure after partial playback is never masked as clean EOF.
            let pump_result = tokio::time::timeout(self.config.timeout, pcm_pump).await;
            match pump_result {
                Ok(Ok(Ok(()))) => {}
                Ok(Ok(Err(err))) => final_result = Err(err),
                Ok(Err(_)) => final_result = Err(Error::Task),
                Err(_) => final_result = Err(Error::Timeout),
            }

            let dec_status = tokio::time::timeout(self.config.timeout, decoder.wait()).await;
            match dec_status {
                Ok(Ok(status)) => {
                    if !status.success() {
                        decoder_unsuccessful = true;
                        if final_result.is_ok() {
                            final_result =
                                Err(Error::Provider(format!("PCM decoder exited with {status}")));
                        }
                    }
                }
                Ok(Err(err)) => {
                    if final_result.is_ok() {
                        final_result = Err(Error::Io(err));
                    }
                }
                Err(_) => {
                    let _ = decoder.kill().await;
                    let _ = decoder.wait().await;
                    if final_result.is_ok() {
                        final_result = Err(Error::Timeout);
                    }
                }
            }

            let stderr_res = tokio::time::timeout(self.config.timeout, dec_stderr_task).await;
            if let Ok(Ok(Err(err))) = stderr_res
                && final_result.is_ok()
            {
                final_result = Err(err);
            }
        } else {
            credits.close();
            pcm_pump.abort();
            let _ = pcm_pump.await;
            dec_stderr_task.abort();
            let _ = dec_stderr_task.await;
            let _ = decoder.kill().await;
            let _ = decoder.wait().await;
            if cancel.is_cancelled() {
                final_result = Err(Error::Cancelled);
            }
        }

        decoder.finish(&final_result, decoder_unsuccessful);
        encoder.finish(&final_result, false);
        final_result
    }
}

fn scale_s16le_pcm(input: &[u8], gain: f32, output: &mut Vec<u8>) {
    let clamped = if gain.is_finite() {
        gain.clamp(0.0, 2.0)
    } else {
        1.0
    };
    output.clear();
    output.reserve(input.len());
    for chunk in input.as_chunks::<2>().0 {
        let sample = i16::from_le_bytes(*chunk);
        let scaled = (f32::from(sample) * clamped)
            .round()
            .clamp(f32::from(i16::MIN), f32::from(i16::MAX)) as i16;
        output.extend_from_slice(&scaled.to_le_bytes());
    }
}
