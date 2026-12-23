//! Bounded receiver-feedback decisions for a shared video encoder.
//!
//! Actions are proposals, not evidence that an encoder changed or a viewer rendered
//! media. Proposal cooldowns apply even if the caller fails to apply an action.
//! REMB is a receiver estimate; this module does not estimate available bandwidth.
use super::{
    Track,
    feedback::{FeedbackEvent, FeedbackKind},
};
use crate::{Error, Result};
use std::time::{Duration, Instant};

/// Limits and hysteresis for a shared video encoder.
#[derive(Clone, Debug)]
pub struct Config {
    /// Minimum proposed video bitrate, in bits per second.
    pub min_bitrate: u32,
    /// Maximum proposed video bitrate, in bits per second.
    pub max_bitrate: u32,
    /// Percentage removed after a high-loss report (1..=99).
    pub decrease_percent: u8,
    /// Percentage added after sustained healthy reports (1..=100).
    pub increase_percent: u8,
    /// High-loss threshold in receiver-report units of 1/256, inclusive.
    pub high_loss: u8,
    /// Healthy-loss threshold in receiver-report units of 1/256, inclusive.
    pub low_loss: u8,
    /// Healthy reports required from each active viewer before an increase.
    pub healthy_reports: u8,
    /// Minimum time between bitrate proposal attempts.
    pub min_interval: Duration,
    /// Minimum time between shared keyframe requests.
    pub keyframe_interval: Duration,
    /// Maximum age of retained reports and receiver estimates.
    pub report_ttl: Duration,
    /// Maximum number of active viewer identities and retained observations.
    pub max_viewers: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            min_bitrate: 128_000,
            max_bitrate: 4_000_000,
            decrease_percent: 20,
            increase_percent: 10,
            high_loss: 26,
            low_loss: 5,
            healthy_reports: 3,
            min_interval: Duration::from_secs(5),
            keyframe_interval: Duration::from_secs(1),
            report_ttl: Duration::from_secs(15),
            max_viewers: 32,
        }
    }
}

/// Requested consumer action, not an applied adaptation metric.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    /// Request an encoder keyframe, or replace it through a controlled pipeline.
    Keyframe,
    /// Request a video bitrate in bits per second.
    Bitrate(u32),
}

struct Viewer {
    id: u64,
    loss: Option<(u8, Instant)>,
    healthy: u8,
    estimate: Option<(u64, Instant)>,
}

/// Scalar observations bounded by configuration and the active viewer set.
pub struct Policy {
    config: Config,
    viewers: Vec<Viewer>,
    last_bitrate: Option<Instant>,
    last_keyframe: Option<Instant>,
    last_observed: Option<Instant>,
}

impl Policy {
    /// Create a policy without allocating viewer state.
    ///
    /// # Errors
    /// Rejects inconsistent bitrates, thresholds, percentages, zero durations,
    /// zero healthy-report count, or viewer bounds outside 1..=4096.
    pub fn new(config: Config) -> Result<Self> {
        if config.min_bitrate == 0
            || config.max_bitrate < config.min_bitrate
            || !(1..=99).contains(&config.decrease_percent)
            || !(1..=100).contains(&config.increase_percent)
            || config.low_loss >= config.high_loss
            || config.healthy_reports == 0
            || config.min_interval.is_zero()
            || config.keyframe_interval.is_zero()
            || config.report_ttl.is_zero()
            || !(1..=4096).contains(&config.max_viewers)
        {
            return Err(Error::Invalid(
                "invalid video adaptation configuration".into(),
            ));
        }
        Ok(Self {
            config,
            viewers: Vec::new(),
            last_bitrate: None,
            last_keyframe: None,
            last_observed: None,
        })
    }

    /// Observe authenticated feedback and optionally propose a shared video action.
    ///
    /// The caller supplies the actual current encoder bitrate and active viewer
    /// identities. Audio, inactive viewers and NACK alone do not change bitrate.
    /// All active viewers must supply recent healthy reports before an increase;
    /// the worst recent loss and lowest recent REMB cap govern the shared encoder.
    /// Expired observations and inactive identities are removed on every call.
    /// No task, media clock, packet buffer, or remote playback estimate is retained.
    ///
    /// # Errors
    /// Rejects zero current bitrate, excessive or duplicate active identities,
    /// decreasing observation time, and a zero REMB estimate from an active video
    /// viewer. A rejected active list does not allocate or modify policy state.
    pub fn observe(
        &mut self,
        event: &FeedbackEvent,
        now: Instant,
        current_bitrate: u32,
        active_viewers: &[u64],
    ) -> Result<Option<Action>> {
        if current_bitrate == 0
            || active_viewers.len() > self.config.max_viewers
            || active_viewers
                .iter()
                .enumerate()
                .any(|(i, id)| active_viewers[..i].contains(id))
            || self.last_observed.is_some_and(|last| now < last)
        {
            return Err(Error::Invalid(
                "invalid video adaptation observation".into(),
            ));
        }
        self.last_observed = Some(now);
        self.viewers.retain_mut(|viewer| {
            if !active_viewers.contains(&viewer.id) {
                return false;
            }
            if viewer
                .loss
                .is_some_and(|(_, at)| now.duration_since(at) >= self.config.report_ttl)
            {
                viewer.loss = None;
                viewer.healthy = 0;
            }
            if viewer
                .estimate
                .is_some_and(|(_, at)| now.duration_since(at) >= self.config.report_ttl)
            {
                viewer.estimate = None;
            }
            viewer.loss.is_some() || viewer.estimate.is_some()
        });
        if event.track != Track::Video || !active_viewers.contains(&event.viewer_id) {
            return Ok(None);
        }
        match event.kind {
            FeedbackKind::Pli | FeedbackKind::Fir => {
                if elapsed(self.last_keyframe, now, self.config.keyframe_interval) {
                    self.last_keyframe = Some(now);
                    return Ok(Some(Action::Keyframe));
                }
                return Ok(None);
            }
            FeedbackKind::Nack { .. } => return Ok(None),
            FeedbackKind::Remb { bits_per_second: 0 } => {
                return Err(Error::Invalid("zero receiver bitrate estimate".into()));
            }
            FeedbackKind::Remb { .. } | FeedbackKind::ReceiverReport { .. } => {}
        }
        let index = match self
            .viewers
            .iter()
            .position(|viewer| viewer.id == event.viewer_id)
        {
            Some(index) => index,
            None => {
                self.viewers.push(Viewer {
                    id: event.viewer_id,
                    loss: None,
                    healthy: 0,
                    estimate: None,
                });
                self.viewers.len() - 1
            }
        };
        let viewer = &mut self.viewers[index];
        let is_report = match event.kind {
            FeedbackKind::ReceiverReport { fraction_lost, .. } => {
                viewer.loss = Some((fraction_lost, now));
                viewer.healthy = if fraction_lost <= self.config.low_loss {
                    viewer.healthy.saturating_add(1)
                } else {
                    0
                };
                true
            }
            FeedbackKind::Remb { bits_per_second } => {
                viewer.estimate = Some((bits_per_second, now));
                false
            }
            _ => return Ok(None),
        };
        if !elapsed(self.last_bitrate, now, self.config.min_interval) {
            return Ok(None);
        }
        let cap = self
            .viewers
            .iter()
            .filter_map(|viewer| viewer.estimate.map(|(rate, _)| rate))
            .min()
            .unwrap_or(u64::from(self.config.max_bitrate));
        let worst = self
            .viewers
            .iter()
            .filter_map(|viewer| viewer.loss.map(|(loss, _)| loss))
            .max();
        let high_loss = is_report && worst.is_some_and(|loss| loss >= self.config.high_loss);
        let healthy = is_report
            && active_viewers.iter().all(|id| {
                self.viewers.iter().any(|viewer| {
                    viewer.id == *id
                        && viewer.healthy >= self.config.healthy_reports
                        && viewer
                            .loss
                            .is_some_and(|(loss, _)| loss <= self.config.low_loss)
                })
            });
        let current = u64::from(current_bitrate);
        let requested = if high_loss {
            current * u64::from(100 - self.config.decrease_percent) / 100
        } else if cap < current {
            cap
        } else if healthy {
            current + (current * u64::from(self.config.increase_percent) / 100).max(1)
        } else {
            return Ok(None);
        };
        // Record an attempt even at a configured floor or when the caller later
        // fails to apply the returned action. Do not retry on every incoming RR.
        self.last_bitrate = Some(now);
        for viewer in &mut self.viewers {
            viewer.healthy = 0;
        }
        let bitrate = requested.min(cap).clamp(
            u64::from(self.config.min_bitrate),
            u64::from(self.config.max_bitrate),
        ) as u32;
        Ok((bitrate != current_bitrate).then_some(Action::Bitrate(bitrate)))
    }

    /// Observe authenticated feedback like [`Self::observe`] and emit a real
    /// [`crate::core::Event::QualityChanged`] to `events` whenever a bitrate
    /// transition is proposed. Uses [`crate::core::Events::try_send`] so slow
    /// event consumers never stall RTCP feedback handling.
    pub fn observe_with_events(
        &mut self,
        event: &FeedbackEvent,
        now: Instant,
        current_bitrate: u32,
        active_viewers: &[u64],
        events: &crate::core::Events,
    ) -> Result<Option<Action>> {
        let action = self.observe(event, now, current_bitrate, active_viewers)?;
        if let Some(Action::Bitrate(next_bitrate)) = action {
            let reason = if next_bitrate < current_bitrate {
                "receiver feedback requested bitrate decrease"
            } else {
                "sustained healthy receiver reports allowed bitrate increase"
            };
            let _ = events.try_send(crate::core::Event::QualityChanged(
                crate::core::QualityChangeEvent {
                    previous_bitrate_bps: Some(u64::from(current_bitrate)),
                    bitrate_bps: Some(u64::from(next_bitrate)),
                    width: None,
                    height: None,
                    reason: reason.into(),
                },
            ));
        }
        Ok(action)
    }
}

fn elapsed(last: Option<Instant>, now: Instant, interval: Duration) -> bool {
    last.is_none_or(|last| now.duration_since(last) >= interval)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn report(viewer_id: u64, loss: u8) -> FeedbackEvent {
        FeedbackEvent {
            viewer_id,
            track: Track::Video,
            kind: FeedbackKind::ReceiverReport {
                media_ssrc: 1,
                fraction_lost: loss,
                cumulative_lost: 0,
                jitter_ticks: 0,
                extended_highest_sequence: 0,
                last_sender_report: 0,
                delay_since_sender_report: 0,
            },
        }
    }
    fn event(viewer_id: u64, kind: FeedbackKind) -> FeedbackEvent {
        FeedbackEvent {
            viewer_id,
            track: Track::Video,
            kind,
        }
    }
    #[test]
    fn validates_configuration_and_observation_bounds() {
        let invalid = [
            Config {
                min_bitrate: 0,
                ..Config::default()
            },
            Config {
                max_bitrate: 1,
                ..Config::default()
            },
            Config {
                decrease_percent: 100,
                ..Config::default()
            },
            Config {
                increase_percent: 0,
                ..Config::default()
            },
            Config {
                low_loss: 26,
                ..Config::default()
            },
            Config {
                healthy_reports: 0,
                ..Config::default()
            },
            Config {
                min_interval: Duration::ZERO,
                ..Config::default()
            },
            Config {
                keyframe_interval: Duration::ZERO,
                ..Config::default()
            },
            Config {
                report_ttl: Duration::ZERO,
                ..Config::default()
            },
            Config {
                max_viewers: 4097,
                ..Config::default()
            },
        ];
        for config in invalid {
            assert!(Policy::new(config).is_err());
        }
        let mut policy = Policy::new(Config {
            max_viewers: 1,
            ..Config::default()
        })
        .unwrap();
        let now = Instant::now();
        assert!(
            policy
                .observe(&report(1, 0), now, 1_000_000, &[1, 2])
                .is_err()
        );
        assert!(policy.observe(&report(1, 0), now, 0, &[1]).is_err());
        assert!(policy.viewers.is_empty());
        assert!(
            Policy::new(Config::default())
                .unwrap()
                .observe(&report(1, 0), now, 1_000_000, &[1, 1])
                .is_err()
        );
    }
    #[test]
    fn high_loss_decreases_at_threshold_and_attempts_are_limited() {
        let mut policy = Policy::new(Config::default()).unwrap();
        let now = Instant::now();
        assert_eq!(
            policy
                .observe(&report(1, 25), now, 1_000_000, &[1])
                .unwrap(),
            None
        );
        assert_eq!(
            policy
                .observe(&report(1, 26), now, 1_000_000, &[1])
                .unwrap(),
            Some(Action::Bitrate(800_000))
        );
        assert_eq!(
            policy
                .observe(
                    &report(1, 200),
                    now + Duration::from_secs(4),
                    1_000_000,
                    &[1]
                )
                .unwrap(),
            None
        );
        assert_eq!(
            policy
                .observe(&report(1, 26), now + Duration::from_secs(5), 800_000, &[1])
                .unwrap(),
            Some(Action::Bitrate(640_000))
        );
    }
    #[test]
    fn increases_require_each_viewers_healthy_reports_and_respect_maximum() {
        let mut policy = Policy::new(Config {
            healthy_reports: 2,
            max_bitrate: 1_050_000,
            ..Config::default()
        })
        .unwrap();
        let now = Instant::now();
        for _ in 0..3 {
            assert_eq!(
                policy
                    .observe(&report(1, 5), now, 1_000_000, &[1, 2])
                    .unwrap(),
                None
            );
        }
        assert_eq!(
            policy
                .observe(&report(2, 5), now, 1_000_000, &[1, 2])
                .unwrap(),
            None
        );
        assert_eq!(
            policy
                .observe(&report(2, 5), now, 1_000_000, &[1, 2])
                .unwrap(),
            Some(Action::Bitrate(1_050_000))
        );
        assert!(policy.viewers.iter().all(|viewer| viewer.healthy == 0));
    }
    #[test]
    fn worst_viewer_controls_loss_and_middle_band_resets_health() {
        let mut policy = Policy::new(Config {
            healthy_reports: 1,
            ..Config::default()
        })
        .unwrap();
        let now = Instant::now();
        assert_eq!(
            policy
                .observe(&report(1, 100), now, 1_000_000, &[1, 2])
                .unwrap(),
            Some(Action::Bitrate(800_000))
        );
        assert_eq!(
            policy
                .observe(
                    &report(2, 0),
                    now + Duration::from_secs(5),
                    800_000,
                    &[1, 2]
                )
                .unwrap(),
            Some(Action::Bitrate(640_000))
        );
        assert_eq!(
            policy
                .observe(
                    &report(1, 10),
                    now + Duration::from_secs(10),
                    640_000,
                    &[1, 2]
                )
                .unwrap(),
            None
        );
    }
    #[test]
    fn expiry_and_inactive_viewers_remove_state() {
        let mut policy = Policy::new(Config {
            healthy_reports: 1,
            ..Config::default()
        })
        .unwrap();
        let now = Instant::now();
        policy
            .observe(&report(1, 100), now, 1_000_000, &[1, 2])
            .unwrap();
        assert_eq!(
            policy
                .observe(
                    &report(2, 0),
                    now + Duration::from_secs(15),
                    800_000,
                    &[1, 2]
                )
                .unwrap(),
            None
        );
        assert_eq!(policy.viewers.len(), 1);
        assert_eq!(
            policy
                .observe(&report(2, 0), now + Duration::from_secs(16), 800_000, &[2])
                .unwrap(),
            Some(Action::Bitrate(880_000))
        );
        policy
            .observe(
                &event(2, FeedbackKind::Nack { lost_packets: 1 }),
                now + Duration::from_secs(17),
                880_000,
                &[],
            )
            .unwrap();
        assert!(policy.viewers.is_empty());
    }
    #[test]
    fn audio_inactive_and_nack_do_not_adapt_and_keyframes_share_cooldown() {
        let mut policy = Policy::new(Config::default()).unwrap();
        let now = Instant::now();
        let mut audio = report(1, 255);
        audio.track = Track::Audio;
        assert_eq!(policy.observe(&audio, now, 1_000_000, &[1]).unwrap(), None);
        assert_eq!(
            policy
                .observe(&report(2, 255), now, 1_000_000, &[1])
                .unwrap(),
            None
        );
        assert_eq!(
            policy
                .observe(
                    &event(1, FeedbackKind::Nack { lost_packets: 100 }),
                    now,
                    1_000_000,
                    &[1]
                )
                .unwrap(),
            None
        );
        assert!(policy.viewers.is_empty());
        assert_eq!(
            policy
                .observe(&event(1, FeedbackKind::Pli), now, 1_000_000, &[1, 2])
                .unwrap(),
            Some(Action::Keyframe)
        );
        assert_eq!(
            policy
                .observe(&event(2, FeedbackKind::Fir), now, 1_000_000, &[1, 2])
                .unwrap(),
            None
        );
        assert_eq!(
            policy
                .observe(
                    &event(2, FeedbackKind::Fir),
                    now + Duration::from_secs(1),
                    1_000_000,
                    &[1, 2]
                )
                .unwrap(),
            Some(Action::Keyframe)
        );
    }
    #[test]
    fn receiver_estimates_cap_bitrate_with_floor_cooldown_and_expiry() {
        let mut policy = Policy::new(Config {
            healthy_reports: 1,
            ..Config::default()
        })
        .unwrap();
        let now = Instant::now();
        assert_eq!(
            policy
                .observe(
                    &event(
                        1,
                        FeedbackKind::Remb {
                            bits_per_second: 500_000
                        }
                    ),
                    now,
                    1_000_000,
                    &[1, 2]
                )
                .unwrap(),
            Some(Action::Bitrate(500_000))
        );
        assert_eq!(
            policy
                .observe(
                    &event(2, FeedbackKind::Remb { bits_per_second: 1 }),
                    now,
                    500_000,
                    &[1, 2]
                )
                .unwrap(),
            None
        );
        assert_eq!(
            policy
                .observe(
                    &report(1, 0),
                    now + Duration::from_secs(5),
                    500_000,
                    &[1, 2]
                )
                .unwrap(),
            Some(Action::Bitrate(128_000))
        );
        assert_eq!(
            policy
                .observe(
                    &report(1, 0),
                    now + Duration::from_secs(10),
                    128_000,
                    &[1, 2]
                )
                .unwrap(),
            None
        );
        assert!(policy.last_bitrate.is_some());
        assert_eq!(
            policy
                .observe(&report(1, 0), now + Duration::from_secs(20), 128_000, &[1])
                .unwrap(),
            Some(Action::Bitrate(140_800))
        );
        assert!(
            policy
                .observe(
                    &event(1, FeedbackKind::Remb { bits_per_second: 0 }),
                    now + Duration::from_secs(21),
                    128_000,
                    &[1]
                )
                .is_err()
        );
    }

    #[test]
    fn observe_with_events_emits_quality_change_and_sheds_when_saturated() {
        let mut policy = Policy::new(Config {
            min_interval: Duration::from_secs(1),
            ..Config::default()
        })
        .unwrap();
        let (events, mut rx) = crate::core::Events::channel(1).unwrap();
        let now = Instant::now();

        let action = policy
            .observe_with_events(&report(1, 50), now, 1_000_000, &[1], &events)
            .unwrap();
        assert_eq!(action, Some(Action::Bitrate(800_000)));
        assert_eq!(
            rx.try_recv().unwrap(),
            crate::core::Event::QualityChanged(crate::core::QualityChangeEvent {
                previous_bitrate_bps: Some(1_000_000),
                bitrate_bps: Some(800_000),
                width: None,
                height: None,
                reason: "receiver feedback requested bitrate decrease".into(),
            })
        );

        // Saturate the single-slot queue and verify non-terminal quality event is shed, not stalled.
        assert!(events.try_send(crate::core::Event::Started).unwrap());
        let action2 = policy
            .observe_with_events(
                &report(1, 50),
                now + Duration::from_secs(2),
                800_000,
                &[1],
                &events,
            )
            .unwrap();
        assert_eq!(action2, Some(Action::Bitrate(640_000)));
        assert_eq!(events.dropped_non_terminal(), 1);
    }
}
