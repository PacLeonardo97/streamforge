//! Bounded raw Opus packet decoding to 16 kHz / target-rate signed 16-bit PCM.
//!
//! Each `OpusPacketDecoder` maintains independent per-stream Ogg/Opus framing state
//! (serial number, page sequence, granule position, and bounded packet queue) so
//! multiple concurrent speakers remain isolated and stream discontinuities can be
//! reset cleanly without leaking state across streams.

use std::ffi::OsString;

use crate::core::{CancellationToken, Error, Result};
use crate::ffmpeg::{Ffmpeg, words};

/// Configuration for bounded raw Opus packet decoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpusDecodeConfig {
    /// Channel count carried by the incoming raw Opus packets (`1` mono or `2` stereo).
    pub input_channels: u8,
    /// Target output PCM sample rate in Hz (e.g. `16_000` for speech recognition/VAD).
    pub output_sample_rate: u32,
    /// Target output PCM channel count (`1` mono or `2` stereo).
    pub output_channels: u8,
    /// Nominal coded Opus frame duration in milliseconds (`10`, `20`, `40`, or `60`).
    pub frame_duration_ms: u16,
    /// Maximum accepted size of a single raw Opus packet in bytes.
    pub max_packet_bytes: usize,
    /// Maximum number of raw Opus packets buffered before flushing.
    pub max_buffered_packets: usize,
    /// Maximum number of decoded `i16` samples allowed in a single flush.
    pub max_output_samples: usize,
}

impl Default for OpusDecodeConfig {
    fn default() -> Self {
        Self {
            input_channels: 1,
            output_sample_rate: 16_000,
            output_channels: 1,
            frame_duration_ms: 20,
            max_packet_bytes: 4_096,
            max_buffered_packets: 250,
            max_output_samples: 160_000,
        }
    }
}

impl OpusDecodeConfig {
    /// Validates all codec and resource limits.
    pub fn validate(self) -> Result<()> {
        if !(1..=2).contains(&self.input_channels)
            || !(1..=2).contains(&self.output_channels)
            || !(8_000..=48_000).contains(&self.output_sample_rate)
            || !matches!(self.frame_duration_ms, 10 | 20 | 40 | 60)
            || self.max_packet_bytes == 0
            || self.max_packet_bytes > 65_535
            || self.max_buffered_packets == 0
            || self.max_buffered_packets > 2_000
            || self.max_output_samples == 0
            || self.max_output_samples > 4_800_000
        {
            return Err(Error::Invalid("invalid Opus decode configuration".into()));
        }
        Ok(())
    }

    fn frame_samples_48k(self) -> u64 {
        u64::from(self.frame_duration_ms) * 48
    }
}

/// Independent per-stream bounded raw Opus packet decoder.
///
/// Accumulates bounded raw Opus packets for one audio source and decodes them to
/// signed 16-bit little-endian PCM using a supervised [`Ffmpeg`] process.
/// Call [`Self::reset`] whenever a transport discontinuity or packet loss gap occurs.
#[derive(Debug)]
pub struct OpusPacketDecoder {
    config: OpusDecodeConfig,
    serial_no: u32,
    buffered_packets: Vec<Vec<u8>>,
}

impl OpusPacketDecoder {
    /// Creates a new isolated decoder stream with the requested configuration.
    pub fn new(config: OpusDecodeConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            config,
            serial_no: 1,
            buffered_packets: Vec::new(),
        })
    }

    /// Returns the number of currently buffered raw Opus packets.
    #[must_use]
    pub fn buffered_len(&self) -> usize {
        self.buffered_packets.len()
    }

    /// Returns the active decode configuration.
    #[must_use]
    pub const fn config(&self) -> OpusDecodeConfig {
        self.config
    }

    /// Buffers one raw Opus packet after validating non-empty bounds and capacity.
    pub fn push_packet(&mut self, packet: &[u8]) -> Result<()> {
        if packet.is_empty() || packet.len() > self.config.max_packet_bytes {
            return Err(Error::Invalid("invalid raw Opus packet size".into()));
        }
        if self.buffered_packets.len() >= self.config.max_buffered_packets {
            return Err(Error::Exhausted("Opus decode packet buffer full"));
        }
        self.buffered_packets.push(packet.to_vec());
        Ok(())
    }

    /// Clears buffered packets and rotates stream identity after a transport discontinuity.
    pub fn reset(&mut self) {
        self.buffered_packets.clear();
        self.serial_no = self.serial_no.wrapping_add(1).max(1);
    }

    /// Decodes all buffered raw Opus packets to signed 16-bit little-endian PCM samples
    /// and clears the internal packet buffer.
    ///
    /// Returns an empty vector if no packets are buffered.
    pub async fn flush_to_pcm(
        &mut self,
        ffmpeg: &Ffmpeg,
        cancel: &CancellationToken,
    ) -> Result<Vec<i16>> {
        if self.buffered_packets.is_empty() {
            return Ok(Vec::new());
        }
        let packets = std::mem::take(&mut self.buffered_packets);
        let serial = self.serial_no;
        self.serial_no = self.serial_no.wrapping_add(1).max(1);

        let ogg_bytes = wrap_opus_packets_as_ogg(
            &packets,
            self.config.input_channels,
            self.config.frame_samples_48k(),
            serial,
        )?;
        let max_stdout_bytes = self
            .config
            .max_output_samples
            .checked_mul(2)
            .ok_or_else(|| Error::Invalid("PCM output byte budget overflow".into()))?;

        let args: Vec<OsString> = words(&[
            "-hide_banner",
            "-loglevel",
            "error",
            "-f",
            "ogg",
            "-i",
            "pipe:0",
            "-vn",
            "-ar",
            &self.config.output_sample_rate.to_string(),
            "-ac",
            &self.config.output_channels.to_string(),
            "-f",
            "s16le",
            "pipe:1",
        ]);

        let pcm_bytes = ffmpeg
            .run_piped_bytes(&args, &ogg_bytes, max_stdout_bytes, cancel)
            .await?;

        let (chunks, _) = pcm_bytes.as_chunks::<2>();
        let mut samples = Vec::with_capacity(chunks.len());
        for &[lo, hi] in chunks {
            samples.push(i16::from_le_bytes([lo, hi]));
        }
        Ok(samples)
    }
}

/// Wraps raw Opus packets in a minimal RFC 7845 Ogg/Opus byte stream with valid RFC 3533 CRCs.
pub fn wrap_opus_packets_as_ogg(
    packets: &[Vec<u8>],
    channels: u8,
    frame_samples_48k: u64,
    serial_no: u32,
) -> Result<Vec<u8>> {
    if !(1..=2).contains(&channels) || frame_samples_48k == 0 {
        return Err(Error::Invalid("invalid Ogg/Opus framing parameters".into()));
    }

    let mut out = Vec::new();
    let mut seq = 0u32;

    // Page 0: OpusHead (BOS = 0x02)
    let mut opus_head = Vec::with_capacity(19);
    opus_head.extend_from_slice(b"OpusHead");
    opus_head.push(1); // version
    opus_head.push(channels);
    opus_head.extend_from_slice(&0u16.to_le_bytes()); // pre-skip
    opus_head.extend_from_slice(&48_000u32.to_le_bytes()); // input sample rate
    opus_head.extend_from_slice(&0i16.to_le_bytes()); // output gain
    opus_head.push(0); // channel mapping family 0
    write_ogg_page(&mut out, 0x02, 0, serial_no, seq, &opus_head)?;
    seq = seq.wrapping_add(1);

    // Page 1: OpusTags
    let vendor = b"streamforge";
    let mut opus_tags = Vec::with_capacity(16 + vendor.len());
    opus_tags.extend_from_slice(b"OpusTags");
    let vendor_len = u32::try_from(vendor.len()).map_err(|_| Error::Invalid("vendor".into()))?;
    opus_tags.extend_from_slice(&vendor_len.to_le_bytes());
    opus_tags.extend_from_slice(vendor);
    opus_tags.extend_from_slice(&0u32.to_le_bytes()); // 0 user comments
    write_ogg_page(&mut out, 0x00, 0, serial_no, seq, &opus_tags)?;
    seq = seq.wrapping_add(1);

    // Audio pages: 1 packet per page, marking last page with EOS (0x04).
    let mut granule = 0u64;
    for (idx, packet) in packets.iter().enumerate() {
        granule = granule.saturating_add(frame_samples_48k);
        let flags = if idx + 1 == packets.len() { 0x04 } else { 0x00 };
        write_ogg_page(&mut out, flags, granule, serial_no, seq, packet)?;
        seq = seq.wrapping_add(1);
    }

    Ok(out)
}

fn write_ogg_page(
    out: &mut Vec<u8>,
    header_type: u8,
    granule_pos: u64,
    serial_no: u32,
    page_seq: u32,
    payload: &[u8],
) -> Result<()> {
    let full_laces = payload.len() / 255;
    let remainder = payload.len() % 255;
    let seg_count = full_laces + 1;
    let seg_count_u8 = u8::try_from(seg_count)
        .map_err(|_| Error::Invalid("Ogg packet exceeds single-page segment limit".into()))?;

    let start = out.len();
    out.extend_from_slice(b"OggS");
    out.push(0); // capture version
    out.push(header_type);
    out.extend_from_slice(&granule_pos.to_le_bytes());
    out.extend_from_slice(&serial_no.to_le_bytes());
    out.extend_from_slice(&page_seq.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes()); // CRC placeholder
    out.push(seg_count_u8);
    for _ in 0..full_laces {
        out.push(255);
    }
    let rem_u8 = u8::try_from(remainder).map_err(|_| Error::Invalid("lace".into()))?;
    out.push(rem_u8);
    out.extend_from_slice(payload);

    let crc = ogg_crc32(&out[start..]);
    out[start + 22..start + 26].copy_from_slice(&crc.to_le_bytes());
    Ok(())
}

/// Standard RFC 3533 Ogg CRC-32 (polynomial `0x04C11DB7`, MSB-first, no reflection, no final XOR).
fn ogg_crc32(data: &[u8]) -> u32 {
    let mut crc = 0u32;
    for &byte in data {
        crc ^= u32::from(byte) << 24;
        for _ in 0..8 {
            if (crc & 0x8000_0000) != 0 {
                crc = (crc << 1) ^ 0x04C1_1DB7;
            } else {
                crc <<= 1;
            }
        }
    }
    crc
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ffmpeg::{Config, ogg_opus::OggOpusReader, pcm_convert::RawPcmInputConfig};

    #[test]
    fn decoder_enforces_packet_bounds_and_resets_state() {
        let mut dec = OpusPacketDecoder::new(OpusDecodeConfig {
            max_packet_bytes: 8,
            max_buffered_packets: 2,
            ..Default::default()
        })
        .unwrap();

        assert!(dec.push_packet(&[]).is_err());
        assert!(dec.push_packet(&[1; 9]).is_err());
        dec.push_packet(&[1, 2, 3]).unwrap();
        dec.push_packet(&[4, 5, 6]).unwrap();
        assert_eq!(dec.buffered_len(), 2);
        assert!(matches!(dec.push_packet(&[7]), Err(Error::Exhausted(_))));

        dec.reset();
        assert_eq!(dec.buffered_len(), 0);
        dec.push_packet(&[9]).unwrap();
        assert_eq!(dec.buffered_len(), 1);
    }

    #[tokio::test]
    async fn roundtrips_real_opus_packets_to_16khz_mono_pcm() {
        let ffmpeg = Ffmpeg::new(Config::default()).unwrap();
        let cancel = CancellationToken::new();

        // Generate 0.2s 440 Hz mono 48 kHz s16le PCM and encode to real Opus packets.
        let mut pcm48 = Vec::with_capacity(9600 * 2);
        for i in 0..9600u32 {
            let t = f64::from(i) / 48_000.0;
            #[allow(clippy::cast_possible_truncation)]
            let s = ((2.0 * std::f64::consts::PI * 440.0 * t).sin() * 16_000.0).round() as i16;
            pcm48.extend_from_slice(&s.to_le_bytes());
        }

        let packets = ffmpeg
            .encode_raw_pcm_to_opus(
                &pcm48,
                RawPcmInputConfig {
                    sample_rate: 48_000,
                    channels: 1,
                    ..Default::default()
                },
                crate::ffmpeg::opus_stream::Config {
                    channels: 1,
                    ..Default::default()
                },
                &cancel,
            )
            .await
            .unwrap();
        assert!(!packets.is_empty(), "expected encoded Opus packets");

        // Verify wrapped Ogg passes StreamForge's own OggOpusReader CRC checks.
        let wrapped = wrap_opus_packets_as_ogg(&packets, 1, 960, 42).unwrap();
        let mut reader =
            OggOpusReader::new(&wrapped[..], crate::ffmpeg::ogg_opus::Config::default()).unwrap();
        let mut parsed_count = 0usize;
        while reader.next_packet(&cancel).await.unwrap().is_some() {
            parsed_count += 1;
        }
        assert_eq!(parsed_count, packets.len());

        // Decode raw Opus packets back to 16 kHz mono PCM via OpusPacketDecoder.
        let mut dec = OpusPacketDecoder::new(OpusDecodeConfig::default()).unwrap();
        for pkt in &packets {
            dec.push_packet(pkt).unwrap();
        }
        let pcm16 = dec.flush_to_pcm(&ffmpeg, &cancel).await.unwrap();
        assert!(
            pcm16.len() >= 2_400,
            "expected ~3200 samples for 200ms at 16kHz, got {}",
            pcm16.len()
        );
        let peak = pcm16.iter().map(|s| s.unsigned_abs()).max().unwrap_or(0);
        assert!(peak > 1_000, "decoded audio must preserve sine wave energy");
    }
}
