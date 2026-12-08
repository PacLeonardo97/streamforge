//! Typed raw PCM input conversion, resampling, and Opus encoding.
//!
//! Callers must explicitly declare input sample format, sample rate, and channel
//! count via `RawPcmInputConfig`; no silent format autodetection is performed.

use std::ffi::OsString;

use crate::core::{CancellationToken, Error, Result};
use crate::ffmpeg::{
    Ffmpeg, PcmStreamConfig,
    ogg_opus::{Config as OggOpusConfig, OggOpusReader},
    opus_stream::{Config as OpusStreamConfig, FrameDuration},
    words,
};

/// Explicit sample encoding for raw PCM byte slices.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PcmSampleFormat {
    /// Signed 16-bit little-endian integer PCM (`s16le`).
    #[default]
    S16Le,
    /// 32-bit IEEE 754 little-endian floating-point PCM (`f32le`).
    F32Le,
}

impl PcmSampleFormat {
    const fn ffmpeg_format(self) -> &'static str {
        match self {
            Self::S16Le => "s16le",
            Self::F32Le => "f32le",
        }
    }

    const fn bytes_per_sample(self) -> usize {
        match self {
            Self::S16Le => 2,
            Self::F32Le => 4,
        }
    }
}

/// Explicit typed contract for raw PCM input bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RawPcmInputConfig {
    /// Input sample rate in Hz (`8_000..=384_000`).
    pub sample_rate: u32,
    /// Input channel count (`1..=8`).
    pub channels: u8,
    /// Input sample format.
    pub format: PcmSampleFormat,
    /// Maximum accepted input buffer size in bytes.
    pub max_input_bytes: usize,
    /// Maximum accepted output buffer size in bytes.
    pub max_output_bytes: usize,
}

impl Default for RawPcmInputConfig {
    fn default() -> Self {
        Self {
            sample_rate: 48_000,
            channels: 2,
            format: PcmSampleFormat::S16Le,
            max_input_bytes: 10 * 1024 * 1024,
            max_output_bytes: 10 * 1024 * 1024,
        }
    }
}

impl RawPcmInputConfig {
    /// Validates sample rate, channel count, and byte limits, returning bytes per interleaved frame.
    pub fn validate(self) -> Result<usize> {
        if !(8_000..=384_000).contains(&self.sample_rate)
            || self.channels == 0
            || self.channels > 8
            || self.max_input_bytes == 0
            || self.max_output_bytes == 0
        {
            return Err(Error::Invalid("invalid raw PCM input configuration".into()));
        }
        Ok(usize::from(self.channels) * self.format.bytes_per_sample())
    }
}

impl Ffmpeg {
    /// Resamples and/or downmixes explicitly typed raw PCM bytes to signed 16-bit
    /// little-endian PCM matching `target`.
    pub async fn convert_raw_pcm(
        &self,
        input: &[u8],
        from: RawPcmInputConfig,
        target: PcmStreamConfig,
        cancel: &CancellationToken,
    ) -> Result<Vec<u8>> {
        let frame_bytes = from.validate()?;
        target.validate()?;
        if input.is_empty()
            || input.len() > from.max_input_bytes
            || !input.len().is_multiple_of(frame_bytes)
        {
            return Err(Error::Invalid(
                "raw PCM input size is empty, unaligned, or exceeds budget".into(),
            ));
        }

        let args: Vec<OsString> = words(&[
            "-hide_banner",
            "-loglevel",
            "error",
            "-f",
            from.format.ffmpeg_format(),
            "-ar",
            &from.sample_rate.to_string(),
            "-ac",
            &from.channels.to_string(),
            "-i",
            "pipe:0",
            "-vn",
            "-ar",
            &target.sample_rate.to_string(),
            "-ac",
            &target.channels.to_string(),
            "-f",
            "s16le",
            "pipe:1",
        ]);

        self.run_piped_bytes(&args, input, from.max_output_bytes, cancel)
            .await
    }

    /// Encodes explicitly typed raw PCM bytes into discrete Ogg/Opus compressed packets.
    pub async fn encode_raw_pcm_to_opus(
        &self,
        input: &[u8],
        from: RawPcmInputConfig,
        config: OpusStreamConfig,
        cancel: &CancellationToken,
    ) -> Result<Vec<Vec<u8>>> {
        let frame_bytes = from.validate()?;
        if input.is_empty()
            || input.len() > from.max_input_bytes
            || !input.len().is_multiple_of(frame_bytes)
        {
            return Err(Error::Invalid(
                "raw PCM input size is empty, unaligned, or exceeds budget".into(),
            ));
        }
        if !(1..=2).contains(&config.channels) {
            return Err(Error::Invalid("invalid Opus channel count".into()));
        }

        let bitrate = config.bit_rate.clamp(6_000, 512_000).to_string();
        let frame_ms = match config.frame_duration {
            FrameDuration::Ms2_5 => "2.5",
            FrameDuration::Ms5 => "5",
            FrameDuration::Ms10 => "10",
            FrameDuration::Ms20 => "20",
            FrameDuration::Ms40 => "40",
            FrameDuration::Ms60 => "60",
        };
        let gain = format!("volume={:.3}", config.volume.clamp(0.0, 16.0));
        let args: Vec<OsString> = words(&[
            "-hide_banner",
            "-loglevel",
            "error",
            "-f",
            from.format.ffmpeg_format(),
            "-ar",
            &from.sample_rate.to_string(),
            "-ac",
            &from.channels.to_string(),
            "-i",
            "pipe:0",
            "-vn",
            "-ar",
            "48000",
            "-ac",
            &config.channels.to_string(),
            "-af",
            &gain,
            "-c:a",
            "libopus",
            "-b:a",
            &bitrate,
            "-frame_duration",
            frame_ms,
            "-application",
            "audio",
            "-vbr",
            "off",
            "-f",
            "ogg",
            "pipe:1",
        ]);

        let ogg_bytes = self
            .run_piped_bytes(&args, input, from.max_output_bytes, cancel)
            .await?;

        let mut reader = OggOpusReader::new(&ogg_bytes[..], OggOpusConfig::default())?;
        let mut packets = Vec::new();
        while let Some(packet) = reader.next_packet(cancel).await? {
            packets.push(packet.data);
        }
        Ok(packets)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ffmpeg::Config;

    #[tokio::test]
    async fn resamples_48khz_stereo_pcm_to_16khz_mono() {
        let ffmpeg = Ffmpeg::new(Config::default()).unwrap();
        let cancel = CancellationToken::new();

        // 100 ms of 48 kHz stereo s16le = 4800 frames * 4 bytes = 19_200 bytes.
        let mut stereo = Vec::with_capacity(4800 * 4);
        for i in 0..4800u32 {
            let t = f64::from(i) / 48_000.0;
            #[allow(clippy::cast_possible_truncation)]
            let s = ((2.0 * std::f64::consts::PI * 440.0 * t).sin() * 12_000.0).round() as i16;
            stereo.extend_from_slice(&s.to_le_bytes());
            stereo.extend_from_slice(&s.to_le_bytes());
        }

        let mono16 = ffmpeg
            .convert_raw_pcm(
                &stereo,
                RawPcmInputConfig {
                    sample_rate: 48_000,
                    channels: 2,
                    ..Default::default()
                },
                PcmStreamConfig {
                    channels: 1,
                    sample_rate: 16_000,
                    chunk_bytes: 640,
                },
                &cancel,
            )
            .await
            .unwrap();

        // 100 ms of 16 kHz mono s16le = 1600 samples * 2 bytes = 3200 bytes.
        assert!(
            (mono16.len() as isize - 3200).abs() <= 64,
            "expected ~3200 bytes at 16kHz mono, got {}",
            mono16.len()
        );
    }

    #[tokio::test]
    async fn rejects_unaligned_and_empty_raw_pcm_input() {
        let ffmpeg = Ffmpeg::new(Config::default()).unwrap();
        let cancel = CancellationToken::new();
        let target = PcmStreamConfig {
            channels: 1,
            sample_rate: 16_000,
            chunk_bytes: 640,
        };
        assert!(
            ffmpeg
                .convert_raw_pcm(&[], RawPcmInputConfig::default(), target, &cancel)
                .await
                .is_err()
        );
        // Stereo s16le requires multiples of 4 bytes.
        assert!(
            ffmpeg
                .convert_raw_pcm(&[0, 1, 2], RawPcmInputConfig::default(), target, &cancel)
                .await
                .is_err()
        );
    }
}
