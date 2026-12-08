//! Optional raw RTP receive reordering for one SSRC and payload type.
//!
//! This is a packet jitter buffer, not a decoder, playout clock, or A/V synchronizer.
//! Do not add it around WebRTC's existing receive jitter handling. The caller owns
//! UDP reception and supplies a monotonic clock and cancellation on every operation.
use super::Packet;
use crate::{CancellationToken, Error, Result};
use std::time::{Duration, Instant};

/// Packet retention and gap-wait budgets.
#[derive(Clone, Debug)]
pub struct Config {
    /// Maximum queued packets, in 1..=32767 (less than a sequence half-cycle).
    pub max_packets: usize,
    /// Maximum retained codec payload bytes, excluding RTP headers/padding.
    pub max_payload_bytes: usize,
    /// Maximum complete RTP datagram bytes, including headers and padding.
    pub max_packet_bytes: usize,
    /// Maximum wait for a missing sequence once a later packet is queued.
    /// Enforced when the caller invokes `pop`, not by a background timer.
    pub max_delay: Duration,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            max_packets: 128,
            max_payload_bytes: 256 * 1024,
            max_packet_bytes: 2048,
            max_delay: Duration::from_millis(100),
        }
    }
}

/// Admission result; rejected packets do not evict admitted packets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admission {
    /// A bounded owned copy is queued.
    Queued,
    /// This sequence is already queued.
    Duplicate,
    /// Sequence precedes the expected sequence, or is exactly half a cycle away.
    Late,
    /// Packet count or payload budget exhausted. The caller explicitly drops it.
    Full,
}

/// Logical retention and cumulative scalar outcomes, not process RSS.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Snapshot {
    /// Currently queued packet count.
    pub queued_packets: usize,
    /// Currently retained codec payload bytes.
    pub payload_bytes: usize,
    /// Currently retained complete datagram bytes.
    pub datagram_bytes: usize,
    /// Successfully returned packets.
    pub delivered: u64,
    /// Duplicate queued sequences rejected.
    pub duplicates: u64,
    /// Late or ambiguous sequences rejected.
    pub late: u64,
    /// Packets rejected by the count or payload budget.
    pub full: u64,
    /// Missing sequences skipped after a gap deadline, not receiver-reported loss.
    pub skipped: u64,
}

struct Entry {
    sequence: u16,
    arrived: Instant,
    payload_bytes: usize,
    bytes: Vec<u8>,
}

/// A bounded owned queue for one raw RTP stream.
///
/// The first admitted packet anchors the expected sequence, SSRC and payload type.
/// Earlier packets are late; call `clear` before switching streams or restarting
/// with an unrelated sequence. Sequence order uses a half-cycle window; jumps of
/// 32768 or more cannot be distinguished from old packets and are rejected.
/// Retained datagrams are bounded by `max_packets * max_packet_bytes`, in addition
/// to the codec payload budget. Metadata/allocation overhead and process RSS are
/// not represented by payload-byte counters. No tasks or global state are created.
pub struct Buffer {
    config: Config,
    entries: Vec<Entry>,
    expected: Option<u16>,
    identity: Option<(u32, u8)>,
    clock: Option<Instant>,
    stats: Snapshot,
}
impl Buffer {
    /// Create an empty buffer without allocating packet payloads.
    ///
    /// # Errors
    /// Rejects zero budgets/delay, packets below the RTP header size, sequence
    /// windows above 32767 and a datagram retention bound overflowing `usize`.
    pub fn new(config: Config) -> Result<Self> {
        if !(1..=32767).contains(&config.max_packets)
            || config.max_payload_bytes == 0
            || config.max_packet_bytes < 12
            || config.max_delay.is_zero()
            || config
                .max_packets
                .checked_mul(config.max_packet_bytes)
                .is_none()
        {
            return Err(Error::Invalid(
                "invalid RTP jitter buffer configuration".into(),
            ));
        }
        Ok(Self {
            config,
            entries: Vec::new(),
            expected: None,
            identity: None,
            clock: None,
            stats: Snapshot::default(),
        })
    }

    /// Validate and copy a packet only after checking all admission budgets.
    /// Caller-owned input is never modified. Full queues reject the new packet;
    /// no silently evicted packet or retransmission is implied.
    ///
    /// # Errors
    /// Rejects oversized/malformed RTP, a different SSRC/payload type, or a clock
    /// earlier than the previous operation. Cancellation releases queued packets
    /// and returns `Error::Cancelled`. No remote playback progress is inferred.
    pub fn push(
        &mut self,
        datagram: &[u8],
        now: Instant,
        cancel: &CancellationToken,
    ) -> Result<Admission> {
        self.observe(now, cancel)?;
        if datagram.len() > self.config.max_packet_bytes {
            return Err(Error::Invalid(
                "RTP jitter datagram exceeds packet budget".into(),
            ));
        }
        let packet = Packet::parse(datagram)?;
        let identity = (packet.ssrc(), packet.payload_type());
        if self.identity.is_some_and(|current| current != identity) {
            return Err(Error::Invalid("RTP jitter stream identity changed".into()));
        }
        let sequence = packet.sequence();
        if self
            .expected
            .is_some_and(|expected| sequence.wrapping_sub(expected) >= 32768)
        {
            self.stats.late = self.stats.late.saturating_add(1);
            return Ok(Admission::Late);
        }
        if self.entries.iter().any(|entry| entry.sequence == sequence) {
            self.stats.duplicates = self.stats.duplicates.saturating_add(1);
            return Ok(Admission::Duplicate);
        }
        let payload_bytes = packet.payload().len();
        if self.entries.len() >= self.config.max_packets
            || payload_bytes
                > self
                    .config
                    .max_payload_bytes
                    .saturating_sub(self.stats.payload_bytes)
        {
            self.stats.full = self.stats.full.saturating_add(1);
            return Ok(Admission::Full);
        }
        self.entries.push(Entry {
            sequence,
            arrived: now,
            payload_bytes,
            bytes: datagram.to_vec(),
        });
        self.expected.get_or_insert(sequence);
        self.identity.get_or_insert(identity);
        self.stats.payload_bytes += payload_bytes;
        self.stats.datagram_bytes += datagram.len();
        self.stats.queued_packets = self.entries.len();
        Ok(Admission::Queued)
    }

    /// Return the next ordered complete datagram, transferring its ownership.
    /// Contiguous packets are immediately ready. At a gap, wait until the oldest
    /// queued packet has spent `max_delay` in the buffer, then skip missing
    /// sequences to the nearest queued packet. Repeated calls drain ready data.
    /// This delay bound depends on the caller polling; it is not a playout timer.
    ///
    /// # Errors
    /// Rejects decreasing time. Cancellation clears retention and returns
    /// `Error::Cancelled`. Neither condition creates a background cleanup task.
    pub fn pop(&mut self, now: Instant, cancel: &CancellationToken) -> Result<Option<Vec<u8>>> {
        self.observe(now, cancel)?;
        let Some(expected) = self.expected else {
            return Ok(None);
        };
        let Some((index, distance)) = self
            .entries
            .iter()
            .enumerate()
            .map(|(index, entry)| (index, entry.sequence.wrapping_sub(expected)))
            .min_by_key(|(_, distance)| *distance)
        else {
            return Ok(None);
        };
        if distance != 0
            && !self
                .entries
                .iter()
                .any(|entry| now.duration_since(entry.arrived) >= self.config.max_delay)
        {
            return Ok(None);
        }
        let entry = self.entries.swap_remove(index);
        self.expected = Some(entry.sequence.wrapping_add(1));
        self.stats.skipped = self.stats.skipped.saturating_add(u64::from(distance));
        self.stats.delivered = self.stats.delivered.saturating_add(1);
        self.stats.payload_bytes -= entry.payload_bytes;
        self.stats.datagram_bytes -= entry.bytes.len();
        self.stats.queued_packets = self.entries.len();
        Ok(Some(entry.bytes))
    }

    /// Release all queued packet allocations and reset stream identity/time.
    /// Cumulative outcome counters remain available; no loss is inferred for
    /// deliberately cleared packets. Vector metadata capacity is also released.
    pub fn clear(&mut self) {
        self.entries = Vec::new();
        self.expected = None;
        self.identity = None;
        self.clock = None;
        self.stats.queued_packets = 0;
        self.stats.payload_bytes = 0;
        self.stats.datagram_bytes = 0;
    }

    /// Read bounded scalar counters without retaining packet data.
    pub fn snapshot(&self) -> Snapshot {
        self.stats
    }

    fn observe(&mut self, now: Instant, cancel: &CancellationToken) -> Result<()> {
        if cancel.is_cancelled() {
            self.clear();
            return Err(Error::Cancelled);
        }
        if self.clock.is_some_and(|previous| now < previous) {
            return Err(Error::Invalid("RTP jitter clock moved backwards".into()));
        }
        self.clock = Some(now);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn packet(sequence: u16) -> Vec<u8> {
        let mut bytes = vec![0x80, 96, 0, 0, 0, 0, 0, 1, 0, 0, 0, 42, 7, 8];
        bytes[2..4].copy_from_slice(&sequence.to_be_bytes());
        bytes
    }
    #[test]
    fn reorders_wraparound_and_distinguishes_duplicate_from_late() {
        let mut buffer = Buffer::new(Config::default()).unwrap();
        let now = Instant::now();
        let cancel = CancellationToken::new();
        for sequence in [65534, 0, 65535] {
            assert_eq!(
                buffer.push(&packet(sequence), now, &cancel).unwrap(),
                Admission::Queued
            );
        }
        assert_eq!(
            buffer.push(&packet(0), now, &cancel).unwrap(),
            Admission::Duplicate
        );
        for sequence in [65534, 65535, 0] {
            assert_eq!(buffer.pop(now, &cancel).unwrap(), Some(packet(sequence)));
        }
        assert_eq!(
            buffer.push(&packet(65535), now, &cancel).unwrap(),
            Admission::Late
        );
        assert_eq!(buffer.snapshot().duplicates, 1);
        assert_eq!(buffer.snapshot().late, 1);
        assert_eq!(buffer.snapshot().skipped, 0);
        assert_eq!(buffer.snapshot().datagram_bytes, 0);
    }
    #[test]
    fn gaps_expire_at_exact_deadline_and_cancellation_releases_retention() {
        let config = Config::default();
        let delay = config.max_delay;
        let mut buffer = Buffer::new(config).unwrap();
        let now = Instant::now();
        let cancel = CancellationToken::new();
        buffer.push(&packet(1), now, &cancel).unwrap();
        buffer.pop(now, &cancel).unwrap();
        buffer.push(&packet(4), now, &cancel).unwrap();
        assert!(
            buffer
                .pop(now + delay - Duration::from_nanos(1), &cancel)
                .unwrap()
                .is_none()
        );
        assert_eq!(buffer.pop(now + delay, &cancel).unwrap(), Some(packet(4)));
        assert_eq!(buffer.snapshot().skipped, 2);
        buffer.push(&packet(5), now + delay, &cancel).unwrap();
        cancel.cancel();
        assert!(matches!(
            buffer.pop(now + delay, &cancel),
            Err(Error::Cancelled)
        ));
        assert_eq!(buffer.snapshot().queued_packets, 0);
        assert_eq!(buffer.snapshot().payload_bytes, 0);
        assert_eq!(buffer.snapshot().datagram_bytes, 0);
    }
    #[test]
    fn budgets_do_not_evict_admitted_packets_and_invalid_input_does_not_allocate() {
        let mut buffer = Buffer::new(Config {
            max_packets: 2,
            max_payload_bytes: 3,
            max_packet_bytes: 14,
            ..Config::default()
        })
        .unwrap();
        let now = Instant::now();
        let cancel = CancellationToken::new();
        assert_eq!(
            buffer.push(&packet(1), now, &cancel).unwrap(),
            Admission::Queued
        );
        assert_eq!(
            buffer.push(&packet(2), now, &cancel).unwrap(),
            Admission::Full
        );
        assert!(buffer.push(&[0; 15], now, &cancel).is_err());
        assert!(buffer.push(&[0; 12], now, &cancel).is_err());
        let mut other = packet(2);
        other[11] = 43;
        assert!(buffer.push(&other, now, &cancel).is_err());
        other = packet(2);
        other[1] = 97;
        assert!(buffer.push(&other, now, &cancel).is_err());
        assert_eq!(buffer.snapshot().queued_packets, 1);
        assert_eq!(buffer.snapshot().payload_bytes, 2);
        assert_eq!(buffer.pop(now, &cancel).unwrap(), Some(packet(1)));
    }
    #[test]
    fn validates_configs_half_cycle_clock_and_count_limit() {
        for config in [
            Config {
                max_packets: 0,
                ..Config::default()
            },
            Config {
                max_packets: 32768,
                ..Config::default()
            },
            Config {
                max_payload_bytes: 0,
                ..Config::default()
            },
            Config {
                max_packet_bytes: 11,
                ..Config::default()
            },
            Config {
                max_delay: Duration::ZERO,
                ..Config::default()
            },
            Config {
                max_packet_bytes: usize::MAX,
                ..Config::default()
            },
        ] {
            assert!(Buffer::new(config).is_err());
        }
        let mut buffer = Buffer::new(Config {
            max_packets: 1,
            ..Config::default()
        })
        .unwrap();
        let now = Instant::now();
        let cancel = CancellationToken::new();
        buffer.push(&packet(0), now, &cancel).unwrap();
        assert_eq!(
            buffer.push(&packet(32768), now, &cancel).unwrap(),
            Admission::Late
        );
        assert_eq!(
            buffer.push(&packet(1), now, &cancel).unwrap(),
            Admission::Full
        );
        assert!(buffer.pop(now - Duration::from_nanos(1), &cancel).is_err());
        buffer.clear();
        buffer.push(&packet(10), now, &cancel).unwrap();
        assert_eq!(buffer.pop(now, &cancel).unwrap(), Some(packet(10)));
    }

    #[test]
    fn missing_sequences_cross_wrap_and_cancelled_push_clears_identity() {
        let mut buffer = Buffer::new(Config::default()).unwrap();
        let now = Instant::now();
        let later = now + Duration::from_secs(1);
        let cancel = CancellationToken::new();
        buffer.push(&packet(65534), now, &cancel).unwrap();
        assert_eq!(buffer.pop(now, &cancel).unwrap(), Some(packet(65534)));
        buffer.push(&packet(1), now, &cancel).unwrap();
        assert_eq!(buffer.pop(later, &cancel).unwrap(), Some(packet(1)));
        assert_eq!(buffer.snapshot().skipped, 2);
        assert_eq!(
            buffer.push(&packet(0), later, &cancel).unwrap(),
            Admission::Late
        );
        buffer.push(&packet(2), later, &cancel).unwrap();
        cancel.cancel();
        assert!(matches!(
            buffer.push(&packet(3), later, &cancel),
            Err(Error::Cancelled)
        ));
        assert_eq!(buffer.snapshot().datagram_bytes, 0);
        let mut different = packet(100);
        different[11] = 99;
        different[1] = 111;
        let cancel = CancellationToken::new();
        // Cancellation cleared both identity and clock. Explicitly restarting at
        // a different stream and an earlier clock epoch does not mix retention.
        buffer.push(&different, now, &cancel).unwrap();
        assert_eq!(buffer.pop(now, &cancel).unwrap(), Some(different));
    }
}
