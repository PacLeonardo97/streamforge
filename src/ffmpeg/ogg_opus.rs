//! Bounded incremental Ogg/Opus framing and timing (RFC 3533/7845/6716).
//!
//! This module extracts compressed packets; it does not encode or decode Opus.
//! Only one mapping-family-0 mono/stereo logical stream is supported. Pull reads
//! provide backpressure. Cancellation, timeout, malformed data or dropping a
//! pending read permanently terminates this reader, preventing partial-page reuse.
use crate::{CancellationToken, Error, Result};
use std::{collections::VecDeque, time::Duration};
use tokio::io::{AsyncRead, AsyncReadExt};

/// Allocation and inactivity limits for untrusted framing.
#[derive(Debug, Clone, Copy)]
pub struct Config {
    /// Maximum continued packet/header bytes (19..=16 MiB).
    pub packet_bytes: usize,
    /// Deadline for each next-packet operation, including incomplete pages.
    pub timeout: Duration,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            packet_bytes: 64 * 1024,
            timeout: Duration::from_secs(10),
        }
    }
}
/// Identification header. Output timing always uses 48 kHz, independent of input rate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Info {
    /// Mono or stereo.
    pub channels: u8,
    /// Samples discarded before presentation, at 48 kHz.
    pub pre_skip: u16,
    /// Original input sample rate; zero means unknown.
    pub input_sample_rate: u32,
    /// Signed Q7.8 dB output gain to be applied by a decoder/consumer.
    pub output_gain: i16,
}
/// Compressed packet and explicit presentation trimming.
#[derive(Debug)]
pub struct Packet {
    /// Encoded Opus bytes, bounded by Config::packet_bytes.
    pub data: Vec<u8>,
    /// Coded duration at 48 kHz, at most 5,760 samples.
    pub samples: u32,
    /// Nominal decoded granule start before pre-skip/end trimming.
    pub granule_start: u64,
    /// Samples to discard at the start (pre-skip).
    pub discard_start: u32,
    /// Samples to discard at the end (EOS trimming).
    pub discard_end: u32,
    /// Presentation position after pre-skip, measured in 48 kHz samples.
    pub position: u64,
}
impl Packet {
    /// Remaining samples after both trims, without decoding the payload.
    pub fn presentation_samples(&self) -> u32 {
        self.samples - self.discard_start - self.discard_end
    }
    /// Duration for presentation scheduling; not evidence of remote playback.
    pub fn duration(&self) -> Duration {
        Duration::from_nanos(u64::from(self.presentation_samples()) * 1_000_000_000 / 48_000)
    }
}
/// Incremental, single-owner demuxer with no background tasks or whole-file reads.
pub struct OggOpusReader<R> {
    reader: R,
    config: Config,
    busy: bool,
    eos: bool,
    serial: Option<u32>,
    sequence: u32,
    info: Option<Info>,
    tags: bool,
    partial: Vec<u8>,
    packets: VecDeque<Packet>,
    decoded: u64,
    base: Option<u64>,
    previous_granule: u64,
}
impl<R: AsyncRead + Unpin> OggOpusReader<R> {
    /// Validate budgets without reading input. Pending operations require a Tokio
    /// runtime. Header/channel features outside the supported subset are explicit errors.
    pub fn new(reader: R, config: Config) -> Result<Self> {
        if !(19..=16 * 1024 * 1024).contains(&config.packet_bytes)
            || config.timeout.is_zero()
            || tokio::time::Instant::now()
                .checked_add(config.timeout)
                .is_none()
        {
            return Err(Error::Invalid("invalid Ogg reader limits".into()));
        }
        Ok(Self {
            reader,
            config,
            busy: false,
            eos: false,
            serial: None,
            sequence: 0,
            info: None,
            tags: false,
            partial: Vec::new(),
            packets: VecDeque::new(),
            decoded: 0,
            base: None,
            previous_granule: 0,
        })
    }
    /// Validated identification information, available after the first header.
    pub fn info(&self) -> Option<Info> {
        self.info
    }
    /// Retained payload bytes, excluding allocator overhead and the caller's input.
    pub fn buffered_bytes(&self) -> usize {
        self.partial.len()
            + self
                .packets
                .iter()
                .map(|packet| packet.data.len())
                .sum::<usize>()
    }
    /// Extract the next packet. Clean EOF requires EOS and complete headers/pages.
    /// An interrupted/cancelled read cannot be resumed on this instance.
    pub async fn next_packet(&mut self, cancel: &CancellationToken) -> Result<Option<Packet>> {
        if self.busy {
            return Err(Error::Invalid("Ogg reader is terminated".into()));
        }
        self.busy = true;
        let timeout = self.config.timeout;
        let result = crate::core::bounded(cancel, timeout, self.next()).await;
        if result.is_ok() {
            self.busy = false;
        }
        result
    }
    async fn next(&mut self) -> Result<Option<Packet>> {
        loop {
            if let Some(packet) = self.packets.pop_front() {
                return Ok(Some(packet));
            }
            if !self.page().await? {
                return Ok(None);
            }
        }
    }
    async fn page(&mut self) -> Result<bool> {
        let mut header = [0u8; 27];
        if self.reader.read(&mut header[..1]).await? == 0 {
            if self.eos && self.info.is_some() && self.tags && self.partial.is_empty() {
                return Ok(false);
            }
            return Err(invalid("truncated Ogg stream without complete EOS"));
        }
        if self.eos {
            return Err(Error::Unsupported("chained or trailing Ogg data"));
        }
        self.reader.read_exact(&mut header[1..]).await?;
        if &header[..4] != b"OggS" || header[4] != 0 || header[5] & !7 != 0 {
            return Err(invalid("invalid Ogg page header"));
        }
        let flags = header[5];
        let granule = u64::from_le_bytes(header[6..14].try_into().map_err(|_| Error::Task)?);
        let serial = u32::from_le_bytes(header[14..18].try_into().map_err(|_| Error::Task)?);
        let sequence = u32::from_le_bytes(header[18..22].try_into().map_err(|_| Error::Task)?);
        let first = self.serial.is_none();
        if first {
            if flags != 2 || sequence != 0 {
                return Err(invalid("missing Ogg beginning of stream"));
            }
            self.serial = Some(serial);
        } else if self.serial != Some(serial) {
            return Err(Error::Unsupported("multiplexed Ogg streams"));
        } else if flags & 2 != 0 || sequence != self.sequence {
            return Err(invalid("discontinuous Ogg page sequence"));
        }
        self.sequence = sequence.wrapping_add(1);
        if (flags & 1 != 0) != !self.partial.is_empty() {
            return Err(invalid("invalid Ogg packet continuation"));
        }
        let mut lacing = vec![0u8; usize::from(header[26])];
        self.reader.read_exact(&mut lacing).await?;
        let size = lacing.iter().map(|value| usize::from(*value)).sum();
        let mut body = vec![0u8; size]; // Ogg's 255 laces bound this to 65,025 bytes.
        self.reader.read_exact(&mut body).await?;
        let expected = u32::from_le_bytes(header[22..26].try_into().map_err(|_| Error::Task)?);
        header[22..26].fill(0);
        if crc(header
            .iter()
            .chain(lacing.iter())
            .chain(body.iter())
            .copied())
            != expected
        {
            return Err(invalid("invalid Ogg checksum"));
        }
        let was_headers = !self.tags;
        let mut offset = 0;
        let mut completed = 0;
        for (index, lace) in lacing.iter().enumerate() {
            let length = usize::from(*lace);
            if self
                .partial
                .len()
                .checked_add(length)
                .is_none_or(|size| size > self.config.packet_bytes)
            {
                return Err(Error::Exhausted("Ogg packet bytes"));
            }
            self.partial
                .extend_from_slice(&body[offset..offset + length]);
            offset += length;
            if *lace == 255 {
                continue;
            }
            completed += 1;
            let data = std::mem::take(&mut self.partial);
            if self.info.is_none() {
                if !first || index + 1 != lacing.len() || granule != 0 {
                    return Err(invalid("invalid Opus identification page"));
                }
                self.info = Some(parse_head(&data)?);
            } else if !self.tags {
                parse_tags(&data)?;
                if index + 1 != lacing.len() || granule != 0 {
                    return Err(invalid("Opus tags must finish their page"));
                }
                self.tags = true;
            } else {
                let samples = packet_samples(&data)?;
                self.decoded = self
                    .decoded
                    .checked_add(u64::from(samples))
                    .ok_or(Error::Exhausted("Opus sample count"))?;
                self.packets.push_back(Packet {
                    data,
                    samples,
                    granule_start: 0,
                    discard_start: 0,
                    discard_end: 0,
                    position: 0,
                });
            }
        }
        if first && self.info.is_none() {
            return Err(invalid("incomplete Opus identification page"));
        }
        self.eos = flags & 4 != 0;
        if self.eos && (!self.partial.is_empty() || was_headers) {
            return Err(invalid("invalid Opus EOS page"));
        }
        if completed == 0 && granule != u64::MAX {
            return Err(invalid("unfinished Ogg page has a granule"));
        }
        if !self.packets.is_empty() {
            self.assign_timing(granule)?;
        } else if !was_headers && completed > 0 {
            return Err(invalid("empty Opus audio page"));
        }
        Ok(true)
    }
    fn assign_timing(&mut self, granule: u64) -> Result<()> {
        if granule == u64::MAX {
            return Err(invalid("missing Opus audio granule"));
        }
        let base = *self
            .base
            .get_or_insert_with(|| granule.saturating_sub(self.decoded));
        let nominal_end = base
            .checked_add(self.decoded)
            .ok_or(Error::Exhausted("Opus granule"))?;
        if granule < self.previous_granule
            || granule > nominal_end
            || (!self.eos && granule != nominal_end)
        {
            return Err(invalid("inconsistent Opus granule"));
        }
        let page_samples: u64 = self.packets.iter().map(|p| u64::from(p.samples)).sum();
        let mut at = nominal_end - page_samples;
        if granule < at {
            return Err(invalid("Opus EOS discards previous pages"));
        }
        let pre_skip = u64::from(self.info.ok_or(Error::Task)?.pre_skip);
        for packet in &mut self.packets {
            let end = at + u64::from(packet.samples);
            packet.granule_start = at;
            packet.discard_start =
                pre_skip.saturating_sub(at).min(u64::from(packet.samples)) as u32;
            packet.discard_end =
                end.saturating_sub(granule)
                    .min(u64::from(packet.samples - packet.discard_start)) as u32;
            packet.position = at.saturating_sub(pre_skip);
            at = end;
        }
        self.previous_granule = granule;
        Ok(())
    }
}
fn invalid(message: &str) -> Error {
    Error::Invalid(message.into())
}
fn parse_head(data: &[u8]) -> Result<Info> {
    if data.len() < 19 || &data[..8] != b"OpusHead" {
        return Err(invalid("invalid Opus identification header"));
    }
    if data[8] != 1 || data[18] != 0 {
        return Err(Error::Unsupported("Opus version or channel mapping"));
    }
    if data.len() != 19 || !(1..=2).contains(&data[9]) {
        return Err(invalid("invalid Opus channel header"));
    }
    Ok(Info {
        channels: data[9],
        pre_skip: u16::from_le_bytes([data[10], data[11]]),
        input_sample_rate: u32::from_le_bytes(data[12..16].try_into().map_err(|_| Error::Task)?),
        output_gain: i16::from_le_bytes([data[16], data[17]]),
    })
}
fn parse_tags(data: &[u8]) -> Result<()> {
    if data.len() < 16 || &data[..8] != b"OpusTags" {
        return Err(invalid("invalid Opus comment header"));
    }
    let mut at: usize = 8;
    fn length(data: &[u8], at: &mut usize) -> Result<usize> {
        let bytes = data
            .get(*at..*at + 4)
            .ok_or_else(|| invalid("truncated Opus comment length"))?;
        *at += 4;
        Ok(u32::from_le_bytes(bytes.try_into().map_err(|_| Error::Task)?) as usize)
    }
    let vendor = length(data, &mut at)?;
    at = at
        .checked_add(vendor)
        .filter(|end| *end <= data.len())
        .ok_or_else(|| invalid("truncated Opus vendor"))?;
    let count = length(data, &mut at)?;
    if count > (data.len() - at) / 4 {
        return Err(invalid("invalid Opus comment count"));
    }
    for _ in 0..count {
        let size = length(data, &mut at)?;
        at = at
            .checked_add(size)
            .filter(|end| *end <= data.len())
            .ok_or_else(|| invalid("truncated Opus comment"))?;
    }
    Ok(())
}
/// Validate packet framing and return coded duration at 48 kHz (RFC 6716 §3).
/// Zero-length frames are allowed; a decoder remains responsible for payload validity.
pub fn packet_samples(data: &[u8]) -> Result<u32> {
    let toc = *data.first().ok_or_else(|| invalid("empty Opus packet"))?;
    let config = toc >> 3;
    let per_frame = if config >= 16 {
        120 << (config & 3)
    } else if config >= 12 {
        480 << (config & 1)
    } else {
        [480, 960, 1920, 2880][usize::from(config & 3)]
    };
    let mut at = 1;
    let mut end = data.len();
    let (count, vbr) = match toc & 3 {
        0 => (1, false),
        1 => (2, false),
        2 => (2, true),
        _ => {
            let control = *data
                .get(at)
                .ok_or_else(|| invalid("truncated Opus frame count"))?;
            at += 1;
            if control & 0x40 != 0 {
                let mut padding = 0usize;
                loop {
                    let value = *data
                        .get(at)
                        .ok_or_else(|| invalid("truncated Opus padding"))?;
                    at += 1;
                    padding = padding
                        .checked_add(if value == 255 {
                            254
                        } else {
                            usize::from(value)
                        })
                        .ok_or(Error::Exhausted("Opus padding"))?;
                    if value != 255 {
                        break;
                    }
                }
                end = end
                    .checked_sub(padding)
                    .filter(|end| *end >= at)
                    .ok_or_else(|| invalid("invalid Opus padding"))?;
            }
            (u32::from(control & 63), control & 0x80 != 0)
        }
    };
    if count == 0 || count * per_frame > 5760 {
        return Err(invalid("Opus duration exceeds 120 ms"));
    }
    if vbr {
        let mut declared = 0usize;
        for _ in 1..count {
            let first = *data
                .get(at)
                .filter(|_| at < end)
                .ok_or_else(|| invalid("truncated Opus frame length"))?;
            at += 1;
            let size = if first < 252 {
                usize::from(first)
            } else {
                let second = *data
                    .get(at)
                    .filter(|_| at < end)
                    .ok_or_else(|| invalid("truncated Opus extended length"))?;
                at += 1;
                usize::from(first) + 4 * usize::from(second)
            };
            declared += size;
        }
        let last = end
            .checked_sub(at + declared)
            .ok_or_else(|| invalid("invalid Opus VBR lengths"))?;
        if last > 1275 {
            return Err(invalid("oversized Opus frame"));
        }
    } else if !(end - at).is_multiple_of(count as usize) || (end - at) / count as usize > 1275 {
        return Err(invalid("invalid Opus CBR lengths"));
    }
    Ok(count * per_frame)
}
fn crc(bytes: impl Iterator<Item = u8>) -> u32 {
    let mut value = 0u32;
    for byte in bytes {
        value ^= u32::from(byte) << 24;
        for _ in 0..8 {
            value = if value & 0x80000000 != 0 {
                (value << 1) ^ 0x04c11db7
            } else {
                value << 1
            };
        }
    }
    value
}
