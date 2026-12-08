//! Raw RTCP sender-clock mapping, separate from WebRTC and remote rendering.
//! NTP values retain their modulo-2^64 representation; no era or wall-clock date
//! is inferred. Callers must explicitly identify shared sender clock domains.
use crate::{Error, Result};
use std::time::{Duration, Instant};

/// One RTCP Sender Report's scalar sender information.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SenderReport {
    /// Sender SSRC, before any downstream continuity rewrite.
    pub ssrc: u32,
    /// NTP seconds/fraction fixed point, with no inferred era.
    pub ntp: u64,
    /// RTP timestamp sampled with the NTP timestamp.
    pub rtp: u32,
    /// Sender's modulo-2^32 packet count.
    pub packet_count: u32,
    /// Sender's modulo-2^32 payload octet count.
    pub octet_count: u32,
}
impl SenderReport {
    /// Parse SRs from one complete raw RTCP datagram without retaining its bytes.
    /// Non-SR blocks are validated structurally and omitted, not forwarded.
    ///
    /// # Errors
    /// Rejects malformed version/length/padding, truncated SR reception blocks,
    /// datagrams above 65535 bytes or compounds above 64 blocks. Reduced-size
    /// single SR packets are accepted. This parser does not authenticate senders.
    pub fn parse_compound(bytes: &[u8]) -> Result<Vec<Self>> {
        let invalid = || Error::Invalid("malformed or excessive RTCP compound packet".into());
        if bytes.is_empty() || bytes.len() > 65535 {
            return Err(invalid());
        }
        let mut reports = Vec::new();
        let mut offset = 0;
        let mut blocks = 0;
        while offset < bytes.len() {
            blocks += 1;
            if blocks > 64 || bytes.len() - offset < 4 {
                return Err(invalid());
            }
            let header = &bytes[offset..];
            if header[0] >> 6 != 2 || !(192..=223).contains(&header[1]) {
                return Err(invalid());
            }
            let length = (usize::from(u16::from_be_bytes([header[2], header[3]])) + 1) * 4;
            let block = bytes.get(offset..offset + length).ok_or_else(invalid)?;
            let padding = if header[0] & 32 != 0 {
                let count = usize::from(block[length - 1]);
                if offset + length != bytes.len() || count == 0 || count > length - 4 {
                    return Err(invalid());
                }
                count
            } else {
                0
            };
            if header[1] == 200 {
                if length - padding < 28 + 24 * usize::from(header[0] & 31) {
                    return Err(invalid());
                }
                let word = |at| {
                    u32::from_be_bytes([block[at], block[at + 1], block[at + 2], block[at + 3]])
                };
                reports.push(Self {
                    ssrc: word(4),
                    ntp: (u64::from(word(8)) << 32) | u64::from(word(12)),
                    rtp: word(16),
                    packet_count: word(20),
                    octet_count: word(24),
                });
            }
            offset += length;
        }
        Ok(reports)
    }
}

/// Explicit identity and validation bounds for one sender epoch.
#[derive(Clone, Debug)]
pub struct Config {
    /// Raw sender SSRC; changed encoders require an explicit new epoch.
    pub ssrc: u32,
    /// Negotiated RTP timestamp ticks per second, not inferred from payload type.
    pub clock_rate: u32,
    /// Consumer-assigned common clock identity, shared only with external evidence.
    pub clock_domain: u64,
    /// Consumer-assigned source restart epoch; must change after a clock reset.
    pub epoch: u64,
    /// Maximum receiver-local report age, sender-report spacing and nominal
    /// timestamp mapping horizon.
    pub max_age: Duration,
    /// Minimum baseline duration before estimating and validating drift.
    pub min_drift_interval: Duration,
    /// Maximum absolute sender RTP/NTP drift, in parts per million.
    pub max_drift_ppm: u32,
}

/// A sender-clock instant, not a wall-clock date or rendering confirmation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RemoteTime {
    /// Explicit common clock identity.
    pub clock_domain: u64,
    /// Explicit restart epoch.
    pub epoch: u64,
    /// Modulo-2^64 NTP fixed point; no era is attached.
    pub ntp: u64,
}
impl RemoteTime {
    /// Signed `self - other` in nanoseconds for an explicitly shared clock/epoch.
    /// Wrap is resolved only within half an NTP cycle (about 68 years).
    /// This can compare audio/video sender times; it does not measure A/V playout.
    ///
    /// # Errors
    /// Rejects different domains/epochs or an exactly ambiguous half-cycle offset.
    pub fn offset(self, other: Self) -> Result<i128> {
        if self.clock_domain != other.clock_domain || self.epoch != other.epoch {
            return Err(Error::Invalid(
                "RTCP clocks do not share a domain and epoch".into(),
            ));
        }
        let difference = self.ntp.wrapping_sub(other.ntp);
        if difference == 1_u64 << 63 {
            return Err(Error::Invalid("ambiguous NTP clock offset".into()));
        }
        Ok(i128::from(difference as i64) * 1_000_000_000 / (1_i128 << 32))
    }
}

/// Scalar mapping state for one raw RTP stream, bounded independently of traffic.
/// At least two accepted SRs spanning `min_drift_interval` are needed for drift.
/// Packet delivery, decode and rendering are outside this contract.
pub struct Mapping {
    config: Config,
    last: Option<(SenderReport, Instant)>,
    elapsed_ntp: u64,
    elapsed_rtp: u64,
    drift: Option<f64>,
}
impl Mapping {
    /// Create a fresh mapping. Replacing this value explicitly resets its epoch.
    ///
    /// # Errors
    /// Rejects zero clocks/intervals, a baseline beyond report age, drift bounds
    /// above 100000 ppm, and horizons reaching the ambiguous RTP half-cycle.
    pub fn new(config: Config) -> Result<Self> {
        let ticks = config
            .max_age
            .as_nanos()
            .checked_mul(u128::from(config.clock_rate));
        if config.clock_rate == 0
            || config.max_age.is_zero()
            || config.min_drift_interval.is_zero()
            || config.min_drift_interval > config.max_age
            || config.max_drift_ppm > 100_000
            || ticks.is_none_or(|ticks| ticks / 1_000_000_000 >= 1_u128 << 31)
        {
            return Err(Error::Invalid(
                "invalid RTCP clock mapping configuration".into(),
            ));
        }
        Ok(Self {
            config,
            last: None,
            elapsed_ntp: 0,
            elapsed_rtp: 0,
            drift: None,
        })
    }
    /// Accept an authenticated/authorized SR from the configured raw sender.
    /// Caller-provided receive time must be monotonic. Invalid reports leave the
    /// previous mapping intact; a stale mapping requires explicit epoch restart.
    ///
    /// # Errors
    /// Rejects wrong SSRC, stale/decreasing receive time, duplicate/backwards or
    /// half-cycle-ambiguous timestamps, overflowing accumulated deltas and drift
    /// outside the configured bound after a sufficient baseline.
    pub fn observe(&mut self, report: SenderReport, received: Instant) -> Result<()> {
        let invalid = || Error::Invalid("inconsistent or stale RTCP sender report".into());
        if report.ssrc != self.config.ssrc {
            return Err(invalid());
        }
        let mut ntp = self.elapsed_ntp;
        let mut rtp = self.elapsed_rtp;
        let mut drift = self.drift;
        if let Some((last, at)) = self.last {
            if received < at || received.duration_since(at) > self.config.max_age {
                return Err(invalid());
            }
            let dn = report.ntp.wrapping_sub(last.ntp);
            let dr = report.rtp.wrapping_sub(last.rtp);
            if dn == 0
                || dn >= 1_u64 << 63
                || dr >= 1_u32 << 31
                || u128::from(dn) * 1_000_000_000 > self.config.max_age.as_nanos() * (1_u128 << 32)
            {
                return Err(invalid());
            }
            ntp = ntp.checked_add(dn).ok_or_else(invalid)?;
            rtp = rtp.checked_add(u64::from(dr)).ok_or_else(invalid)?;
            if u128::from(ntp) * 1_000_000_000
                >= self.config.min_drift_interval.as_nanos() * (1_u128 << 32)
            {
                let ppm =
                    ((rtp as f64 * 4294967296.0 / ntp as f64 / f64::from(self.config.clock_rate))
                        - 1.0)
                        * 1_000_000.0;
                // One RTP tick of quantization is not evidence of sender drift.
                let tolerance =
                    1_000_000.0 * 4294967296.0 / ntp as f64 / f64::from(self.config.clock_rate);
                if ppm.abs() > f64::from(self.config.max_drift_ppm) + tolerance {
                    return Err(invalid());
                }
                drift = Some(ppm);
            }
        }
        self.last = Some((report, received));
        self.elapsed_ntp = ntp;
        self.elapsed_rtp = rtp;
        self.drift = drift;
        Ok(())
    }
    /// Measured nominal RTP/NTP rate difference after a sufficient SR baseline.
    /// This is sender clock drift, not receiver jitter or network latency.
    pub fn drift_ppm(&self) -> Option<f64> {
        self.drift
    }
    /// Map a raw RTP timestamp using the most recent accepted SR and nominal rate.
    ///
    /// # Errors
    /// Rejects absent/stale reports, earlier receiver time, half-cycle ambiguity
    /// and timestamps outside the configured nominal mapping horizon.
    pub fn map(&self, timestamp: u32, now: Instant) -> Result<RemoteTime> {
        let invalid = || Error::Invalid("RTP timestamp outside RTCP mapping horizon".into());
        let (report, at) = self.last.ok_or_else(invalid)?;
        if now < at || now.duration_since(at) > self.config.max_age {
            return Err(invalid());
        }
        let delta = timestamp.wrapping_sub(report.rtp);
        if delta == 1_u32 << 31 {
            return Err(invalid());
        }
        let ticks = i128::from(delta as i32);
        if ticks.unsigned_abs() * 1_000_000_000
            > self.config.max_age.as_nanos() * u128::from(self.config.clock_rate)
        {
            return Err(invalid());
        }
        let fixed = ticks * (1_i128 << 32) / i128::from(self.config.clock_rate);
        Ok(RemoteTime {
            clock_domain: self.config.clock_domain,
            epoch: self.config.epoch,
            ntp: report.ntp.wrapping_add(fixed as u64),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn config(ssrc: u32, rate: u32) -> Config {
        Config {
            ssrc,
            clock_rate: rate,
            clock_domain: 7,
            epoch: 1,
            max_age: Duration::from_secs(10),
            min_drift_interval: Duration::from_secs(1),
            max_drift_ppm: 500,
        }
    }
    fn sr(ssrc: u32, ntp: u64, rtp: u32) -> SenderReport {
        SenderReport {
            ssrc,
            ntp,
            rtp,
            packet_count: 1,
            octet_count: 1,
        }
    }
    #[test]
    fn maps_wrapping_ntp_and_rtp_and_rejects_inconsistent_reports() {
        let now = Instant::now();
        let mut mapping = Mapping::new(config(1, 48_000)).unwrap();
        mapping
            .observe(sr(1, u64::MAX - (1_u64 << 32) + 1, u32::MAX - 47999), now)
            .unwrap();
        mapping
            .observe(sr(1, 0, 0), now + Duration::from_secs(1))
            .unwrap();
        assert!(mapping.drift_ppm().unwrap().abs() < 0.001);
        let point = mapping.map(480, now + Duration::from_secs(1)).unwrap();
        assert!((point.offset(RemoteTime { ntp: 0, ..point }).unwrap() - 10_000_000).abs() <= 1);
        assert!(
            mapping
                .observe(sr(2, 1_u64 << 32, 48000), now + Duration::from_secs(2))
                .is_err()
        );
        assert!(
            mapping
                .observe(sr(1, 1_u64 << 32, 96000), now + Duration::from_secs(2))
                .is_err()
        );
        assert!(
            mapping
                .observe(sr(1, 0, 0), now + Duration::from_secs(2))
                .is_err()
        );
        assert!(mapping.map(0, now + Duration::from_secs(12)).is_err());
        assert!(
            mapping
                .map(1_u32 << 31, now + Duration::from_secs(1))
                .is_err()
        );
    }
    #[test]
    fn drift_needs_baseline_and_audio_video_require_same_domain_epoch() {
        let now = Instant::now();
        let mut audio = Mapping::new(config(1, 48000)).unwrap();
        let mut video = Mapping::new(config(2, 90000)).unwrap();
        audio.observe(sr(1, 10_u64 << 32, 0), now).unwrap();
        video.observe(sr(2, 10_u64 << 32, 0), now).unwrap();
        assert!(audio.drift_ppm().is_none());
        audio
            .observe(sr(1, 11_u64 << 32, 48005), now + Duration::from_secs(1))
            .unwrap();
        assert!((audio.drift_ppm().unwrap() - 104.166666).abs() < 0.01);
        let a = audio.map(48005, now + Duration::from_secs(1)).unwrap();
        let v = video.map(90000, now + Duration::from_secs(1)).unwrap();
        assert_eq!(a.offset(v).unwrap(), 0);
        assert!(a.offset(RemoteTime { epoch: 2, ..v }).is_err());
        assert!(
            a.offset(RemoteTime {
                clock_domain: 9,
                ..v
            })
            .is_err()
        );
    }
    #[test]
    fn parses_compound_and_rejects_truncation_padding_and_excess() {
        let mut bytes = vec![0x80, 200, 0, 6];
        bytes.extend_from_slice(&[0; 24]);
        assert_eq!(SenderReport::parse_compound(&bytes).unwrap().len(), 1);
        let mut compound = bytes.clone();
        compound.extend_from_slice(&[0x80, 201, 0, 1, 0, 0, 0, 0]);
        assert_eq!(SenderReport::parse_compound(&compound).unwrap().len(), 1);
        for malformed in [&bytes[..27], &[0x81, 200, 0, 6][..], &[0xa0, 200, 0, 0][..]] {
            assert!(SenderReport::parse_compound(malformed).is_err());
        }
        bytes[0] = 0x81;
        assert!(SenderReport::parse_compound(&bytes).is_err());
        assert!(SenderReport::parse_compound(&[0x80, 201, 0, 0].repeat(65)).is_err());
    }

    #[test]
    fn validates_horizons_and_rejects_stale_reports_without_resetting_state() {
        let mut invalid = config(1, 0);
        assert!(Mapping::new(invalid.clone()).is_err());
        invalid.clock_rate = 48000;
        invalid.min_drift_interval = Duration::ZERO;
        assert!(Mapping::new(invalid).is_err());
        let mut invalid = config(1, 48000);
        invalid.max_age = Duration::from_secs(100000);
        assert!(Mapping::new(invalid).is_err());
        let mut mapping = Mapping::new(config(1, 48000)).unwrap();
        let now = Instant::now();
        assert!(mapping.map(0, now).is_err());
        mapping.observe(sr(1, 10_u64 << 32, 100), now).unwrap();
        assert!(mapping.observe(sr(1, 9_u64 << 32, 200), now).is_err());
        assert!(
            mapping
                .observe(sr(1, 11_u64 << 32, 48100), now - Duration::from_nanos(1))
                .is_err()
        );
        assert!(
            mapping
                .observe(sr(1, 21_u64 << 32, 528100), now + Duration::from_secs(11))
                .is_err()
        );
        assert_eq!(mapping.map(100, now).unwrap().ntp, 10_u64 << 32);
        let current = mapping.map(100, now).unwrap();
        assert!(
            current
                .offset(RemoteTime {
                    ntp: current.ntp.wrapping_add(1_u64 << 63),
                    ..current
                })
                .is_err()
        );
    }
}
