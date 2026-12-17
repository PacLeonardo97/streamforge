//! Validated RTP packets, segment continuity and cancellation-aware pacing.
/// Optional bounded reordering for raw RTP receivers; never inserted around WebRTC.
pub mod jitter;
/// Raw RTCP Sender Report clock mapping with explicit clock domains and epochs.
pub mod sync;
/// Owned loopback RTP and RTCP socket pairs.
pub mod transport;

use crate::core::{CancellationToken, Error, Result};
use std::time::Duration;

/// Borrowed validated RTP version 2 packet.
#[derive(Debug)]
pub struct Packet<'a> {
    bytes: &'a [u8],
    payload_start: usize,
    payload_end: usize,
}
impl<'a> Packet<'a> {
    /// Parse header, CSRC list, extension and padding without allocating.
    /// Returns invalid input for malformed or truncated packets.
    pub fn parse(bytes: &'a [u8]) -> Result<Self> {
        let invalid = || Error::Invalid("malformed RTP packet".into());
        if bytes.len() < 12 || bytes[0] >> 6 != 2 {
            return Err(invalid());
        }
        let mut start = 12 + usize::from(bytes[0] & 15) * 4;
        if start > bytes.len() {
            return Err(invalid());
        }
        if bytes[0] & 16 != 0 {
            if start + 4 > bytes.len() {
                return Err(invalid());
            }
            let words = u16::from_be_bytes([bytes[start + 2], bytes[start + 3]]);
            start += 4 + usize::from(words) * 4;
            if start > bytes.len() {
                return Err(invalid());
            }
        }
        let mut end = bytes.len();
        if bytes[0] & 32 != 0 {
            let padding = usize::from(bytes[bytes.len() - 1]);
            if padding == 0 || padding > end - start {
                return Err(invalid());
            }
            end -= padding;
        }
        Ok(Self {
            bytes,
            payload_start: start,
            payload_end: end,
        })
    }
    /// Sequence number in this transport stream.
    pub fn sequence(&self) -> u16 {
        u16::from_be_bytes([self.bytes[2], self.bytes[3]])
    }
    /// RTP timestamp in negotiated clock units.
    pub fn timestamp(&self) -> u32 {
        u32::from_be_bytes([self.bytes[4], self.bytes[5], self.bytes[6], self.bytes[7]])
    }
    /// Synchronization source identifier.
    pub fn ssrc(&self) -> u32 {
        u32::from_be_bytes([self.bytes[8], self.bytes[9], self.bytes[10], self.bytes[11]])
    }
    /// Negotiated payload type.
    pub fn payload_type(&self) -> u8 {
        self.bytes[1] & 127
    }
    /// Codec payload excluding RTP padding and extensions.
    pub fn payload(&self) -> &'a [u8] {
        &self.bytes[self.payload_start..self.payload_end]
    }
}
/// Codec-aware continuity support.
#[derive(Debug, Clone, Copy)]
pub enum Codec {
    /// VP8 descriptors receive PictureID continuity.
    Vp8,
    /// Opus uses only RTP continuity.
    Opus,
    /// Other codecs receive only RTP continuity.
    Other,
}
/// Continuity state for one ordered output stream.
/// Input loss/reordering must be resolved upstream; output sequence advances per call.
pub struct Continuity {
    codec: Codec,
    step: u32,
    initial_offset: u32,
    next_sequence: Option<u16>,
    ssrc: Option<u32>,
    last_output: Option<u32>,
    input_base: Option<u32>,
    output_base: u32,
    picture: Option<u16>,
    picture_timestamp: Option<u32>,
}
impl Continuity {
    /// Create a track; `segment_step` is the negotiated frame duration in clock units.
    /// Zero is invalid. Clock and payload-type configuration belong to the transport.
    pub fn new(codec: Codec, segment_step: u32) -> Result<Self> {
        if segment_step == 0 {
            return Err(Error::Invalid("segment step must be positive".into()));
        }
        Ok(Self {
            codec,
            step: segment_step,
            initial_offset: 0,
            next_sequence: None,
            ssrc: None,
            last_output: None,
            input_base: None,
            output_base: 0,
            picture: None,
            picture_timestamp: None,
        })
    }
    /// Add a constant wraparound timestamp offset to every rewritten packet.
    /// Useful for consumers whose historical wire contract offsets the first frame.
    pub fn with_initial_timestamp_offset(mut self, offset: u32) -> Self {
        self.initial_offset = offset;
        self
    }
    /// Begin a replacement encoder segment without resetting output identity.
    pub fn segment(&mut self) {
        self.input_base = None;
        self.picture_timestamp = None;
    }
    /// Rewrite in place after full validation; malformed packets do not change state.
    /// Sequence and timestamps use modular arithmetic, including wraparound.
    pub fn rewrite(&mut self, bytes: &mut [u8]) -> Result<()> {
        let packet = Packet::parse(bytes)?;
        let timestamp = packet.timestamp();
        let sequence = packet.sequence();
        let ssrc = packet.ssrc();
        let picture_offset = if matches!(self.codec, Codec::Vp8) {
            vp8_picture(packet.payload())?
                .map(|(offset, long)| (packet.payload_start + offset, long))
        } else {
            None
        };
        if self.input_base.is_none() {
            self.input_base = Some(timestamp);
            self.output_base = self
                .last_output
                .map_or(timestamp, |last| last.wrapping_add(self.step));
        }
        let output = self
            .output_base
            .wrapping_add(timestamp.wrapping_sub(self.input_base.unwrap_or(timestamp)));
        let output_seq = self.next_sequence.unwrap_or(sequence);
        self.next_sequence = Some(output_seq.wrapping_add(1));
        let output_ssrc = *self.ssrc.get_or_insert(ssrc);
        self.last_output = Some(output);
        if let Some((offset, long)) = picture_offset {
            let mask = if long { 0x7fff } else { 0x7f };
            let incoming = if long {
                u16::from_be_bytes([bytes[offset], bytes[offset + 1]]) & mask
            } else {
                u16::from(bytes[offset])
            };
            let picture = match self.picture {
                None => incoming,
                Some(last) if self.picture_timestamp == Some(timestamp) => last & mask,
                Some(last) => last.wrapping_add(1) & mask,
            };
            if long {
                bytes[offset..offset + 2].copy_from_slice(&(0x8000 | picture).to_be_bytes());
            } else {
                bytes[offset] = picture as u8;
            }
            self.picture = Some(picture);
            self.picture_timestamp = Some(timestamp);
        }
        bytes[2..4].copy_from_slice(&output_seq.to_be_bytes());
        bytes[4..8].copy_from_slice(&output.wrapping_add(self.initial_offset).to_be_bytes());
        bytes[8..12].copy_from_slice(&output_ssrc.to_be_bytes());
        Ok(())
    }
}
fn vp8_picture(payload: &[u8]) -> Result<Option<(usize, bool)>> {
    let bad = || Error::Invalid("truncated VP8 descriptor".into());
    let first = *payload.first().ok_or_else(bad)?;
    if first & 128 == 0 {
        return Ok(None);
    }
    let ext = *payload.get(1).ok_or_else(bad)?;
    let mut offset = 2;
    let picture = if ext & 128 != 0 {
        let long = *payload.get(offset).ok_or_else(bad)? & 128 != 0;
        let found = Some((offset, long));
        offset += if long { 2 } else { 1 };
        found
    } else {
        None
    };
    if ext & 64 != 0 {
        offset += 1;
    }
    if ext & 48 != 0 {
        offset += 1;
    }
    if offset > payload.len() {
        return Err(bad());
    }
    Ok(picture)
}
/// A shared monotonic media timeline. Construct audio/video pacers with the same origin.
pub struct Pacer {
    origin: tokio::time::Instant,
    clock: u32,
    first: Option<u32>,
    elapsed: u64,
    last: u32,
}
impl Pacer {
    /// Create a pacer with an explicit clock. Zero clock is invalid.
    pub fn new(origin: tokio::time::Instant, clock: u32) -> Result<Self> {
        if clock == 0 {
            return Err(Error::Invalid("RTP clock must be positive".into()));
        }
        Ok(Self {
            origin,
            clock,
            first: None,
            elapsed: 0,
            last: 0,
        })
    }
    /// Wait for timestamp delivery, or cancellation. Reordered timestamps exceeding
    /// half a wrap are rejected; late packets are delivered immediately, never queued.
    pub async fn wait(&mut self, timestamp: u32, cancel: &CancellationToken) -> Result<()> {
        if self.first.is_none() {
            self.first = Some(timestamp);
            self.last = timestamp;
        }
        let delta = timestamp.wrapping_sub(self.last);
        if delta > i32::MAX as u32 {
            return Err(Error::Invalid("reordered RTP timestamp".into()));
        }
        self.elapsed = self
            .elapsed
            .checked_add(u64::from(delta))
            .ok_or(Error::Exhausted("media timeline"))?;
        self.last = timestamp;
        let seconds = self.elapsed / u64::from(self.clock);
        let nanos = self.elapsed % u64::from(self.clock) * 1_000_000_000 / u64::from(self.clock);
        let deadline = self
            .origin
            .checked_add(Duration::new(seconds, nanos as u32))
            .ok_or(Error::Exhausted("media timeline"))?;
        tokio::select! { biased; () = cancel.cancelled() => Err(Error::Cancelled), () = tokio::time::sleep_until(deadline) => Ok(()) }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    fn packet(seq: u16, ts: u32, pic: u16) -> Vec<u8> {
        let mut b = vec![0x80, 96, 0, 0, 0, 0, 0, 0, 0, 0, 0, 5, 0x90, 0x80];
        b[2..4].copy_from_slice(&seq.to_be_bytes());
        b[4..8].copy_from_slice(&ts.to_be_bytes());
        b.extend_from_slice(&(0x8000 | pic).to_be_bytes());
        b
    }
    #[test]
    fn continuity_wraps_and_restarts_per_frame() {
        let mut c = Continuity::new(Codec::Vp8, 3000).unwrap();
        let mut a = packet(u16::MAX, u32::MAX - 100, 32767);
        c.rewrite(&mut a).unwrap();
        let mut b = packet(0, u32::MAX - 100, 32767);
        c.rewrite(&mut b).unwrap();
        assert_eq!(Packet::parse(&b).unwrap().sequence(), 0);
        assert_eq!(Packet::parse(&b).unwrap().timestamp(), u32::MAX - 100);
        c.segment();
        let mut d = packet(1, 0, 0);
        c.rewrite(&mut d).unwrap();
        let p = Packet::parse(&d).unwrap();
        assert_eq!(p.sequence(), 1);
        assert_eq!(p.timestamp(), 2899);
        assert_eq!(&d[14..], &[128, 0]);
    }
    #[test]
    fn malformed_extensions_padding_and_vp8_are_rejected() {
        for len in 0..12 {
            assert!(Packet::parse(&vec![0; len]).is_err());
        }
        let mut b = packet(0, 0, 0);
        b[0] = 0x90;
        b[14] = 255;
        b[15] = 255;
        assert!(Packet::parse(&b).is_err());
        b[0] = 0xa0;
        b[15] = 255;
        assert!(Packet::parse(&b).is_err());
        assert!(vp8_picture(&[128, 128, 128]).is_err());
    }
    #[tokio::test]
    async fn pacing_observes_cancellation() {
        let token = CancellationToken::new();
        token.cancel();
        let mut p = Pacer::new(tokio::time::Instant::now(), 48000).unwrap();
        assert!(matches!(p.wait(0, &token).await, Err(Error::Cancelled)));
    }
    #[tokio::test(start_paused = true)]
    async fn pacing_advances_controlled_clock_and_handles_wraparound() {
        let token = CancellationToken::new();
        let start = tokio::time::Instant::now();
        let mut p = Pacer::new(start, 48_000).unwrap();
        // First packet initializes the timeline without waiting.
        p.wait(u32::MAX - 479, &token).await.unwrap();
        assert_eq!(start.elapsed(), Duration::ZERO);
        // Wrapping forward by 960 ticks at 48 kHz advances the paused clock by exactly 20 ms.
        p.wait(480, &token).await.unwrap();
        assert_eq!(start.elapsed(), Duration::from_millis(20));
        // Another 960 ticks advances to 40 ms total.
        p.wait(1440, &token).await.unwrap();
        assert_eq!(start.elapsed(), Duration::from_millis(40));
    }
}
