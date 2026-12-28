//! Supervised media encoding and RTP forwarding to WebRTC viewers.

use super::{Publisher, Track};
use crate::{
    CancellationToken, Error, Result,
    ffmpeg::{
        Ffmpeg,
        rtp_output::{Config as OutputConfig, RtpOutput},
    },
    rtp::{Codec, Continuity, Packet},
};
use std::{future::Future, path::Path, time::Duration};
use tokio::net::UdpSocket;

/// Media input accepted by the supervised pipeline.
#[derive(Clone, Copy)]
pub enum Input<'a> {
    /// Consumer-owned local media file.
    Local(&'a Path),
    /// Consumer-owned seekable loopback Range bridge.
    #[cfg(feature = "torrent")]
    Bridge(&'a crate::torrent::http::Bridge),
}

/// Encoding and RTP forwarding configuration.
#[derive(Debug, Clone)]
pub struct Config {
    /// FFmpeg encoding and enabled media tracks.
    pub output: OutputConfig,
    /// Video timestamp step used when initializing RTP continuity.
    pub video_timestamp_step: u32,
    /// Audio timestamp step used when initializing RTP continuity.
    pub audio_timestamp_step: u32,
    /// Bounded grace period for receiving final UDP packets.
    pub drain_timeout: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            output: OutputConfig::default(),
            video_timestamp_step: 3000,
            audio_timestamp_step: 960,
            drain_timeout: Duration::from_millis(100),
        }
    }
}

/// Successfully forwarded RTP packet counts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    /// Video packets accepted by the publisher.
    pub video_packets: u64,
    /// Audio packets accepted by the publisher.
    pub audio_packets: u64,
}

impl Config {
    fn validate(&self) -> Result<()> {
        if !self.output.video && !self.output.audio {
            return Err(Error::Invalid(
                "pipeline requires at least one track".into(),
            ));
        }

        if (self.output.video && self.video_timestamp_step == 0)
            || (self.output.audio && self.audio_timestamp_step == 0)
        {
            return Err(Error::Invalid(
                "RTP timestamp steps must be positive".into(),
            ));
        }

        if self.drain_timeout > Duration::from_secs(5) {
            return Err(Error::Invalid(
                "RTP drain timeout exceeds five seconds".into(),
            ));
        }

        Ok(())
    }
}

/// Bounded latest-value observation of a pipeline session.
#[derive(Clone)]
pub struct Progress {
    receiver: tokio::sync::watch::Receiver<ProgressSnapshot>,
}
impl Progress {
    /// Read the latest observation without waiting or retaining event history.
    pub fn snapshot(&self) -> ProgressSnapshot {
        *self.receiver.borrow()
    }
}

/// Local delivery observations, never confirmation of remote rendering.
///
/// Positions map elapsed original RTP timestamps to the requested segment seek.
/// FFmpeg preroll and timestamp offsets can prevent sample-exact positioning.
/// Video advances only after an accepted marker packet; this does not prove that
/// preceding packets reached a viewer. Resume may replay the checkpoint frame.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProgressSnapshot {
    /// Changes when a new encoder segment starts, including seek/recovery.
    pub generation: u64,
    /// Absolute source position requested for this segment.
    pub requested: Duration,
    /// Last video access-unit timestamp accepted by the local publisher.
    pub video_accepted: Option<Duration>,
    /// Last audio packet timestamp accepted by the local publisher.
    pub audio_accepted: Option<Duration>,
    /// Encoder processing is not observed by this pipeline.
    pub encoder_processed: Option<Duration>,
    /// Remote rendering is not observed by this pipeline.
    pub remote_rendered: Option<Duration>,
    /// Whether video is required for a conservative checkpoint.
    pub video_enabled: bool,
    /// Whether audio is required for a conservative checkpoint.
    pub audio_enabled: bool,
}
impl ProgressSnapshot {
    /// Earliest accepted enabled-track timestamp; unknown until all enabled
    /// tracks have observations. This is a local handoff checkpoint, not an
    /// exact seek point or a replay-free recovery guarantee.
    pub fn checkpoint(&self) -> Option<Duration> {
        match (self.video_enabled, self.audio_enabled) {
            (true, true) => Some(self.video_accepted?.min(self.audio_accepted?)),
            (true, false) => self.video_accepted,
            (false, true) => self.audio_accepted,
            (false, false) => None,
        }
    }
}

#[derive(Default)]
struct TimestampProgress {
    last: Option<u32>,
    ticks: u64,
}
impl TimestampProgress {
    fn accepted(&mut self, timestamp: u32, clock: u32) -> Option<Duration> {
        if let Some(last) = self.last {
            let delta = timestamp.wrapping_sub(last);
            // RTP ordering is unambiguous only within half the timestamp space.
            if delta >= (1_u32 << 31) {
                return None;
            }
            self.ticks = self.ticks.checked_add(u64::from(delta))?;
        }
        self.last = Some(timestamp);
        Some(
            Duration::from_secs(self.ticks / u64::from(clock))
                + Duration::from_nanos(
                    (self.ticks % u64::from(clock)) * 1_000_000_000 / u64::from(clock),
                ),
        )
    }
}

/// Persistent RTP continuity for sequential encoding segments.
///
/// Retain one session per publisher and logical media stream.
/// A mutable borrow prevents concurrent encoding segments from
/// modifying the same continuity state.
///
/// Recovery preserves RTP numbering, not an exact media position.
/// Consumers must supply the desired source position when resuming.
pub struct Session {
    transport: crate::rtp::transport::ResourceObserver,
    video: Option<Continuity>,
    audio: Option<Continuity>,
    video_timestamp_step: u32,
    audio_timestamp_step: u32,
    progress: tokio::sync::watch::Sender<ProgressSnapshot>,
}

impl Session {
    /// Initialize continuity for the configured media tracks.
    pub fn new(config: &Config) -> Result<Self> {
        config.validate()?;

        let video = if config.output.video {
            Some(Continuity::new(Codec::Vp8, config.video_timestamp_step)?)
        } else {
            None
        };

        let audio = if config.output.audio {
            Some(Continuity::new(Codec::Opus, config.audio_timestamp_step)?)
        } else {
            None
        };

        let (progress, _) = tokio::sync::watch::channel(ProgressSnapshot::default());
        Ok(Self {
            transport: crate::rtp::transport::ResourceObserver::new(),
            progress,
            video,
            audio,
            video_timestamp_step: config.video_timestamp_step,
            audio_timestamp_step: config.audio_timestamp_step,
        })
    }

    /// Observe progress while run/resume holds the mutable session borrow.
    pub fn progress(&self) -> Progress {
        Progress {
            receiver: self.progress.subscribe(),
        }
    }

    /// Observe owned RTP/RTCP socket handles across encoder replacements.
    /// This scope excludes the native WebRTC transport and caller-transferred handles.
    pub fn transport_resources(&self) -> crate::rtp::transport::ResourceObserver {
        self.transport.clone()
    }

    fn validate(&self, config: &Config) -> Result<()> {
        config.validate()?;

        if self.video.is_some() != config.output.video
            || self.audio.is_some() != config.output.audio
            || (config.output.video && self.video_timestamp_step != config.video_timestamp_step)
            || (config.output.audio && self.audio_timestamp_step != config.audio_timestamp_step)
        {
            return Err(Error::Invalid(
                "pipeline session configuration changed".into(),
            ));
        }

        Ok(())
    }

    /// Encode another segment using the existing RTP state.
    ///
    /// The consumer can change seek, duration, gain and encoder
    /// parameters between segments, but not enabled tracks or
    /// continuity timestamp steps.
    pub async fn run(
        &mut self,
        ffmpeg: &Ffmpeg,
        publisher: &Publisher,
        input: Input<'_>,
        config: &Config,
        cancel: &CancellationToken,
    ) -> Result<Stats> {
        run_segment(self, ffmpeg, publisher, input, config, cancel).await
    }

    /// Resume at a consumer-supplied absolute media position.
    ///
    /// Existing publisher connections and RTP state are retained.
    /// A fresh cancellation token can be supplied after a previous
    /// operation was cancelled.
    ///
    /// If a duration is configured, it applies to the new segment.
    /// This method does not estimate a playback checkpoint.
    pub async fn resume(
        &mut self,
        ffmpeg: &Ffmpeg,
        publisher: &Publisher,
        input: Input<'_>,
        config: &Config,
        position: Duration,
        cancel: &CancellationToken,
    ) -> Result<Stats> {
        let mut resumed = config.clone();

        resumed.output.seek = Some(position);

        self.run(ffmpeg, publisher, input, &resumed, cancel).await
    }
}

/// Bounded recovery policy for explicitly retryable operations.
#[derive(Debug, Clone, Copy)]
pub struct RecoveryPolicy {
    /// Maximum total attempts, including the first attempt.
    pub max_attempts: u8,
    /// Initial delay before retrying.
    pub initial_delay: Duration,
    /// Maximum delay between attempts.
    pub max_delay: Duration,
}

impl Default for RecoveryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            initial_delay: Duration::from_millis(250),
            max_delay: Duration::from_secs(2),
        }
    }
}

impl RecoveryPolicy {
    fn validate(self) -> Result<()> {
        if self.max_attempts == 0
            || self.max_attempts > 10
            || self.initial_delay.is_zero()
            || self.initial_delay > self.max_delay
            || self.max_delay > Duration::from_secs(60)
        {
            return Err(Error::Invalid("invalid recovery policy".into()));
        }

        Ok(())
    }
}

/// Retry an explicitly replay-safe operation after a timeout.
///
/// Invalid configuration, resource exhaustion, cancellation and
/// provider failures are not retried automatically.
///
/// The operation must observe the supplied cancellation token
/// and finish its own cleanup before returning. Do not use this
/// helper to replay a partially delivered media segment unless
/// the consumer supplies a safe resume checkpoint.
pub async fn recover<T, F, Fut>(
    policy: RecoveryPolicy,
    cancel: &CancellationToken,
    operation: F,
) -> Result<T>
where
    F: FnMut(u8, CancellationToken) -> Fut,
    Fut: Future<Output = Result<T>>,
{
    recover_inner(policy, None, cancel, operation).await
}

/// Retry an explicitly replay-safe operation after a timeout while emitting
/// real [`crate::core::Event::Recovery`] and [`crate::core::Event::Failed`]
/// observations to `events`.
///
/// Non-terminal recovery scheduling uses [`crate::core::Events::try_send`] so
/// slow consumers cannot stall recovery; terminal failures use
/// [`crate::core::Events::send_terminal`] bounded by `cancel` and
/// [`crate::core::Events::DEFAULT_TERMINAL_TIMEOUT`], recording any delivery
/// failure in [`crate::core::Events::failed_terminal`] without masking the
/// underlying error.
pub async fn recover_with_events<T, F, Fut>(
    policy: RecoveryPolicy,
    events: &crate::core::Events,
    cancel: &CancellationToken,
    operation: F,
) -> Result<T>
where
    F: FnMut(u8, CancellationToken) -> Fut,
    Fut: Future<Output = Result<T>>,
{
    recover_inner(policy, Some(events), cancel, operation).await
}

async fn recover_inner<T, F, Fut>(
    policy: RecoveryPolicy,
    events: Option<&crate::core::Events>,
    cancel: &CancellationToken,
    mut operation: F,
) -> Result<T>
where
    F: FnMut(u8, CancellationToken) -> Fut,
    Fut: Future<Output = Result<T>>,
{
    policy.validate()?;

    let mut delay = policy.initial_delay;

    for attempt in 1..=policy.max_attempts {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }

        let attempt_cancel = cancel.child_token();

        let future = operation(attempt, attempt_cancel.clone());

        tokio::pin!(future);

        let result = tokio::select! {
            biased;
            () = cancel.cancelled() => {
                attempt_cancel.cancel();

                // Await cooperative cleanup rather than dropping
                // a running subprocess or provider operation.
                let _ = future.await;

                return Err(Error::Cancelled);
            }
            result = &mut future => result,
        };

        match result {
            Ok(value) => {
                if attempt > 1
                    && let Some(events) = events
                {
                    let _ =
                        events.try_send(crate::core::Event::Recovery(crate::core::RecoveryEvent {
                            attempt: u32::from(attempt),
                            max_attempts: Some(u32::from(policy.max_attempts)),
                            reason: "retry succeeded after timeout".into(),
                            recovered: true,
                        }));
                }
                return Ok(value);
            }
            Err(Error::Timeout) if attempt < policy.max_attempts => {
                if let Some(events) = events {
                    let _ =
                        events.try_send(crate::core::Event::Recovery(crate::core::RecoveryEvent {
                            attempt: u32::from(attempt),
                            max_attempts: Some(u32::from(policy.max_attempts)),
                            reason: "operation timed out; scheduling retry".into(),
                            recovered: false,
                        }));
                }
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => {
                        return Err(Error::Cancelled);
                    }
                    () = tokio::time::sleep(delay) => {}
                }

                delay = delay.saturating_mul(2).min(policy.max_delay);
            }
            Err(err) => {
                if let Some(events) = events {
                    let event = crate::core::Event::Failed(crate::core::FailureEvent {
                        category: crate::core::FailureCategory::from_error(&err),
                        message: err.to_string(),
                        terminal: true,
                    });
                    let _ = events
                        .send_terminal(event, crate::core::Events::DEFAULT_TERMINAL_TIMEOUT, cancel)
                        .await;
                }
                return Err(err);
            }
        }
    }

    unreachable!("validated recovery attempts")
}

/// Run one encoding segment and forward its RTP packets.
///
/// The publisher and source remain owned by the consumer.
/// Cancellation is propagated to the encoder before returning.
/// Each invocation reserves independent transport sockets.
/// This operation does not negotiate or close WebRTC viewers.
pub async fn run(
    ffmpeg: &Ffmpeg,
    publisher: &Publisher,
    input: Input<'_>,
    config: &Config,
    cancel: &CancellationToken,
) -> Result<Stats> {
    let mut session = Session::new(config)?;

    session.run(ffmpeg, publisher, input, config, cancel).await
}

async fn run_segment(
    session: &mut Session,
    ffmpeg: &Ffmpeg,
    publisher: &Publisher,
    input: Input<'_>,
    config: &Config,
    cancel: &CancellationToken,
) -> Result<Stats> {
    session.validate(config)?;

    if cancel.is_cancelled() {
        return Err(Error::Cancelled);
    }

    let output = RtpOutput::bind_observed(config.output.clone(), session.transport.clone()).await?;
    let generation = session
        .progress
        .borrow()
        .generation
        .checked_add(1)
        .ok_or(Error::Exhausted("pipeline generation"))?;
    session.progress.send_replace(ProgressSnapshot {
        generation,
        requested: config.output.seek.unwrap_or_default(),
        video_enabled: config.output.video,
        audio_enabled: config.output.audio,
        ..ProgressSnapshot::default()
    });

    // Each replacement encoder has its own RTP timestamp origin.
    // Preserve output identity while rebasing the incoming segment.
    if let Some(video) = session.video.as_mut() {
        video.segment();
    }

    if let Some(audio) = session.audio.as_mut() {
        audio.segment();
    }

    let encode_cancel = cancel.child_token();
    let forward_cancel = CancellationToken::new();

    let video = forward(
        output.video().map(|pair| pair.rtp()),
        publisher,
        Track::Video,
        session.video.as_mut(),
        96,
        &forward_cancel,
        &session.progress,
    );

    let audio = forward(
        output.audio().map(|pair| pair.rtp()),
        publisher,
        Track::Audio,
        session.audio.as_mut(),
        111,
        &forward_cancel,
        &session.progress,
    );

    let forwarding = async {
        let (video_packets, audio_packets) = tokio::try_join!(video, audio)?;

        Ok(Stats {
            video_packets,
            audio_packets,
        })
    };

    let encoding = async {
        match input {
            Input::Local(path) => output.encode(ffmpeg, path, &encode_cancel).await,
            #[cfg(feature = "torrent")]
            Input::Bridge(bridge) => output.encode_bridge(ffmpeg, bridge, &encode_cancel).await,
        }
    };

    supervise(
        encoding,
        forwarding,
        &encode_cancel,
        &forward_cancel,
        cancel,
        config.drain_timeout,
    )
    .await
}

async fn supervise(
    encoding: impl Future<Output = Result<()>>,
    forwarding: impl Future<Output = Result<Stats>>,
    encode_cancel: &CancellationToken,
    forward_cancel: &CancellationToken,
    cancel: &CancellationToken,
    drain_timeout: Duration,
) -> Result<Stats> {
    tokio::pin!(encoding);
    tokio::pin!(forwarding);

    tokio::select! {
        biased;

        () = cancel.cancelled() => {
            encode_cancel.cancel();
            forward_cancel.cancel();

            let _ = tokio::join!(
                &mut encoding,
                &mut forwarding
            );

            Err(Error::Cancelled)
        }

        result = &mut forwarding => {
            encode_cancel.cancel();
            let _ = encoding.await;

            match result {
                Err(error) => Err(error),
                Ok(_) => Err(Error::Provider(
                    "RTP forwarding ended before encoding".into(),
                )),
            }
        }

        result = &mut encoding => {
            if let Err(error) = result {
                forward_cancel.cancel();
                let _ = forwarding.await;
                return Err(error);
            }

            tokio::select! {
                biased;

                () = cancel.cancelled() => {
                    forward_cancel.cancel();
                    let _ = forwarding.await;
                    Err(Error::Cancelled)
                }

                result = &mut forwarding => result,

                () = tokio::time::sleep(drain_timeout) => {
                    forward_cancel.cancel();
                    forwarding.await
                }
            }
        }
    }
}

async fn forward(
    socket: Option<&UdpSocket>,
    publisher: &Publisher,
    track: Track,
    continuity: Option<&mut Continuity>,
    payload_type: u8,
    cancel: &CancellationToken,
    progress: &tokio::sync::watch::Sender<ProgressSnapshot>,
) -> Result<u64> {
    let Some(socket) = socket else {
        cancel.cancelled().await;
        return Ok(0);
    };

    let continuity = continuity.ok_or(Error::Task)?;
    let mut bytes = [0_u8; 1501];
    let mut packets = 0_u64;
    let mut timestamps = TimestampProgress::default();

    loop {
        let count = tokio::select! {
            biased;
            () = cancel.cancelled() => return Ok(packets),
            result = socket.recv(&mut bytes) => result?,
        };

        if count > 1500 {
            return Err(Error::Invalid("RTP datagram exceeds pipeline limit".into()));
        }

        Packet::parse(&bytes[..count])?;

        if bytes[1] & 0x7f != payload_type {
            return Err(Error::Invalid("unexpected RTP payload type".into()));
        }

        let timestamp = Packet::parse(&bytes[..count])?.timestamp();
        let complete = matches!(track, Track::Audio) || bytes[1] & 0x80 != 0;
        continuity.rewrite(&mut bytes[..count])?;

        tokio::select! {
            biased;
            () = cancel.cancelled() => return Ok(packets),
            result = publisher.send(track, &bytes[..count]) => {
                result?;
            }
        }

        let clock = if matches!(track, Track::Video) {
            90_000
        } else {
            48_000
        };
        if let Some(elapsed) = timestamps.accepted(timestamp, clock)
            && complete
        {
            progress.send_modify(|snapshot| {
                let position = snapshot.requested.checked_add(elapsed);
                match track {
                    Track::Video => snapshot.video_accepted = position,
                    Track::Audio => snapshot.audio_accepted = position,
                }
            });
        }

        packets = packets
            .checked_add(1)
            .ok_or(Error::Exhausted("RTP packet counter"))?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_empty_pipeline() {
        let config = Config {
            output: OutputConfig {
                video: false,
                audio: false,
                ..OutputConfig::default()
            },
            ..Config::default()
        };

        assert!(matches!(config.validate(), Err(Error::Invalid(_))));
    }

    #[test]
    fn rejects_zero_timestamp_step() {
        let config = Config {
            video_timestamp_step: 0,
            ..Config::default()
        };

        assert!(matches!(config.validate(), Err(Error::Invalid(_))));
    }

    #[test]
    fn rejects_excessive_drain_timeout() {
        let config = Config {
            drain_timeout: Duration::from_secs(6),
            ..Config::default()
        };

        assert!(matches!(config.validate(), Err(Error::Invalid(_))));
    }

    #[tokio::test]
    async fn successful_encoding_drains_forwarder() {
        let cancel = CancellationToken::new();
        let encoder = cancel.child_token();
        let forwarder = CancellationToken::new();

        let stats = supervise(
            async { Ok(()) },
            async {
                forwarder.cancelled().await;
                Ok(Stats {
                    video_packets: 10,
                    audio_packets: 20,
                })
            },
            &encoder,
            &forwarder,
            &cancel,
            Duration::from_millis(1),
        )
        .await
        .unwrap();

        assert_eq!(stats.video_packets, 10);
        assert_eq!(stats.audio_packets, 20);
        assert!(forwarder.is_cancelled());
    }

    #[tokio::test]
    async fn forwarding_failure_cancels_encoder() {
        let cancel = CancellationToken::new();
        let encoder = cancel.child_token();
        let forwarder = CancellationToken::new();

        let result = supervise(
            async {
                encoder.cancelled().await;
                Err(Error::Cancelled)
            },
            async { Err(Error::Invalid("invalid RTP".into())) },
            &encoder,
            &forwarder,
            &cancel,
            Duration::ZERO,
        )
        .await;

        assert!(matches!(result, Err(Error::Invalid(_))));
        assert!(encoder.is_cancelled());
    }

    #[tokio::test]
    async fn encoder_failure_stops_forwarding() {
        let cancel = CancellationToken::new();
        let encoder = cancel.child_token();
        let forwarder = CancellationToken::new();

        let result = supervise(
            async { Err(Error::Provider("encoder failed".into())) },
            async {
                forwarder.cancelled().await;
                Ok(Stats::default())
            },
            &encoder,
            &forwarder,
            &cancel,
            Duration::ZERO,
        )
        .await;

        assert!(matches!(result, Err(Error::Provider(_))));
        assert!(forwarder.is_cancelled());
    }

    #[tokio::test]
    async fn cancellation_joins_both_operations() {
        let cancel = CancellationToken::new();
        let encoder = cancel.child_token();
        let forwarder = CancellationToken::new();

        cancel.cancel();

        let result = supervise(
            async {
                encoder.cancelled().await;
                Err(Error::Cancelled)
            },
            async {
                forwarder.cancelled().await;
                Ok(Stats::default())
            },
            &encoder,
            &forwarder,
            &cancel,
            Duration::ZERO,
        )
        .await;

        assert!(matches!(result, Err(Error::Cancelled)));
        assert!(encoder.is_cancelled());
        assert!(forwarder.is_cancelled());
    }
}

#[cfg(test)]
mod recovery_tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    fn policy() -> RecoveryPolicy {
        RecoveryPolicy {
            max_attempts: 3,
            initial_delay: Duration::from_millis(1),
            max_delay: Duration::from_millis(4),
        }
    }

    #[tokio::test]
    async fn retries_timeout_and_recovers() {
        let cancel = CancellationToken::new();

        let result = recover(policy(), &cancel, |attempt, _| async move {
            if attempt < 3 {
                Err(Error::Timeout)
            } else {
                Ok(attempt)
            }
        })
        .await
        .unwrap();

        assert_eq!(result, 3);
    }

    #[tokio::test]
    async fn stops_after_maximum_attempts() {
        let cancel = CancellationToken::new();
        let attempts = Arc::new(AtomicUsize::new(0));

        let result = recover(policy(), &cancel, |_, _| {
            let attempts = attempts.clone();

            async move {
                attempts.fetch_add(1, Ordering::SeqCst);

                Err::<(), _>(Error::Timeout)
            }
        })
        .await;

        assert!(matches!(result, Err(Error::Timeout)));

        assert_eq!(attempts.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn invalid_operations_are_not_retried() {
        let cancel = CancellationToken::new();
        let attempts = Arc::new(AtomicUsize::new(0));

        let result = recover(policy(), &cancel, |_, _| {
            let attempts = attempts.clone();

            async move {
                attempts.fetch_add(1, Ordering::SeqCst);

                Err::<(), _>(Error::Invalid("invalid input".into()))
            }
        })
        .await;

        assert!(matches!(result, Err(Error::Invalid(_))));

        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn cancellation_during_backoff_prevents_retry() {
        let cancel = CancellationToken::new();

        let policy = RecoveryPolicy {
            initial_delay: Duration::from_secs(5),
            max_delay: Duration::from_secs(5),
            ..policy()
        };

        let result = tokio::time::timeout(Duration::from_secs(1), async {
            let (result, ()) = tokio::join!(
                recover(policy, &cancel, |attempt, _| async move {
                    assert_eq!(attempt, 1);

                    Err::<(), _>(Error::Timeout)
                },),
                async {
                    tokio::time::sleep(Duration::from_millis(20)).await;

                    cancel.cancel();
                }
            );

            result
        })
        .await
        .unwrap();

        assert!(matches!(result, Err(Error::Cancelled)));
    }

    #[tokio::test]
    async fn cancellation_waits_for_attempt_cleanup() {
        let cancel = CancellationToken::new();
        let cleaned = Arc::new(AtomicUsize::new(0));

        let (result, ()) = tokio::join!(
            recover(policy(), &cancel, |_, attempt_cancel| {
                let cleaned = cleaned.clone();

                async move {
                    attempt_cancel.cancelled().await;

                    cleaned.store(1, Ordering::SeqCst);

                    Err::<(), _>(Error::Cancelled)
                }
            },),
            async {
                tokio::time::sleep(Duration::from_millis(10)).await;

                cancel.cancel();
            }
        );

        assert!(matches!(result, Err(Error::Cancelled)));

        assert_eq!(cleaned.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn rejects_unbounded_recovery_configuration() {
        let policy = RecoveryPolicy {
            max_attempts: 255,
            ..policy()
        };

        assert!(matches!(policy.validate(), Err(Error::Invalid(_))));
    }

    #[test]
    fn session_rejects_track_configuration_changes() {
        let config = Config::default();

        let session = Session::new(&config).unwrap();

        let mut changed = config.clone();

        changed.output.video = false;

        assert!(matches!(session.validate(&changed), Err(Error::Invalid(_))));
    }

    #[test]
    fn session_rejects_timestamp_step_changes() {
        let config = Config::default();

        let session = Session::new(&config).unwrap();

        let mut changed = config.clone();

        changed.audio_timestamp_step = 480;

        assert!(matches!(session.validate(&changed), Err(Error::Invalid(_))));
    }

    #[test]
    fn session_accepts_seek_and_encoding_changes() {
        let config = Config::default();

        let session = Session::new(&config).unwrap();

        let mut changed = config.clone();

        changed.output.seek = Some(Duration::from_secs(30));
        changed.output.duration = Some(Duration::from_secs(10));
        changed.output.volume = Some(0.5);
        changed.output.video_bitrate = 800_000;

        session.validate(&changed).unwrap();
    }

    fn opus_packet(sequence: u16, timestamp: u32) -> [u8; 15] {
        let mut packet = [0x80, 111, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0xf8, 0xff, 0xfe];

        packet[2..4].copy_from_slice(&sequence.to_be_bytes());

        packet[4..8].copy_from_slice(&timestamp.to_be_bytes());

        packet
    }

    fn sequence(packet: &[u8]) -> u16 {
        u16::from_be_bytes(packet[2..4].try_into().unwrap())
    }

    #[test]
    fn session_retains_sequence_state_across_segments() {
        let config = Config::default();

        let mut session = Session::new(&config).unwrap();

        let mut first = opus_packet(100, 48_000);
        let mut second = opus_packet(101, 48_960);

        {
            let continuity = session.audio.as_mut().unwrap();

            continuity.rewrite(&mut first).unwrap();
            continuity.rewrite(&mut second).unwrap();
        }

        // A new encoder can begin with an unrelated sequence
        // number and timestamp.
        let mut resumed = opus_packet(5, 1_000);

        {
            let continuity = session.audio.as_mut().unwrap();

            continuity.segment();
            continuity.rewrite(&mut resumed).unwrap();
        }

        assert_eq!(sequence(&second), sequence(&first).wrapping_add(1));

        assert_eq!(sequence(&resumed), sequence(&second).wrapping_add(1));

        let second_timestamp = u32::from_be_bytes(second[4..8].try_into().unwrap());

        let resumed_timestamp = u32::from_be_bytes(resumed[4..8].try_into().unwrap());

        assert_eq!(
            resumed_timestamp,
            second_timestamp.wrapping_add(config.audio_timestamp_step)
        );

        assert_eq!(&resumed[8..12], &second[8..12]);
    }
}

#[cfg(test)]
mod progress_tests {
    use super::*;

    #[test]
    fn timestamp_progress_handles_wrap_and_reordering() {
        let mut progress = TimestampProgress::default();
        assert_eq!(
            progress.accepted(u32::MAX - 47_999, 48_000),
            Some(Duration::ZERO)
        );
        assert_eq!(progress.accepted(0, 48_000), Some(Duration::from_secs(1)));
        assert_eq!(progress.accepted(u32::MAX, 48_000), None);
        assert_eq!(
            progress.accepted(48_000, 48_000),
            Some(Duration::from_secs(2))
        );
        assert_eq!(
            progress.accepted(48_000, 48_000),
            Some(Duration::from_secs(2))
        );
    }

    #[test]
    fn checkpoint_requires_each_enabled_track_and_uses_slowest() {
        let mut snapshot = ProgressSnapshot {
            video_enabled: true,
            audio_enabled: true,
            video_accepted: Some(Duration::from_secs(4)),
            ..Default::default()
        };
        assert_eq!(snapshot.checkpoint(), None);
        snapshot.audio_accepted = Some(Duration::from_secs(3));
        assert_eq!(snapshot.checkpoint(), Some(Duration::from_secs(3)));
        snapshot.audio_enabled = false;
        assert_eq!(snapshot.checkpoint(), Some(Duration::from_secs(4)));
        snapshot.video_enabled = false;
        assert_eq!(snapshot.checkpoint(), None);
        assert_eq!(snapshot.encoder_processed, None);
        assert_eq!(snapshot.remote_rendered, None);
    }

    #[tokio::test]
    async fn progress_handle_retains_checkpoint_after_joined_cancellation() {
        let session = Session::new(&Config::default()).unwrap();
        let handle = session.progress();
        session.progress.send_replace(ProgressSnapshot {
            generation: 1,
            requested: Duration::from_secs(10),
            video_enabled: true,
            audio_enabled: false,
            video_accepted: Some(Duration::from_secs(11)),
            ..Default::default()
        });
        let cancel = CancellationToken::new();
        let encoder = cancel.child_token();
        let forwarder = CancellationToken::new();
        cancel.cancel();
        let result = supervise(
            async {
                encoder.cancelled().await;
                Err(Error::Cancelled)
            },
            async {
                forwarder.cancelled().await;
                Ok(Stats::default())
            },
            &encoder,
            &forwarder,
            &cancel,
            Duration::ZERO,
        )
        .await;
        assert!(matches!(result, Err(Error::Cancelled)));
        assert_eq!(
            handle.snapshot().checkpoint(),
            Some(Duration::from_secs(11))
        );
        session.progress.send_replace(ProgressSnapshot {
            generation: 2,
            requested: Duration::from_secs(2),
            video_enabled: true,
            ..Default::default()
        });
        assert_eq!(handle.snapshot().generation, 2);
        assert_eq!(handle.snapshot().requested, Duration::from_secs(2));
        assert_eq!(handle.snapshot().checkpoint(), None);
    }

    #[tokio::test]
    async fn recover_with_events_emits_recovery_and_terminal_failure_events() {
        let policy = RecoveryPolicy {
            max_attempts: 2,
            initial_delay: Duration::from_millis(1),
            max_delay: Duration::from_millis(5),
        };
        let cancel = CancellationToken::new();

        // 1. Timeout followed by success emits Recovery(false) then Recovery(true).
        let (events, mut rx) = crate::core::Events::channel(8).unwrap();
        let val = recover_with_events(policy, &events, &cancel, |attempt, _| async move {
            if attempt == 1 {
                Err(Error::Timeout)
            } else {
                Ok(7u32)
            }
        })
        .await
        .unwrap();
        assert_eq!(val, 7);
        let first = rx.try_recv().unwrap();
        let second = rx.try_recv().unwrap();
        assert!(matches!(
            first,
            crate::core::Event::Recovery(crate::core::RecoveryEvent {
                attempt: 1,
                max_attempts: Some(2),
                recovered: false,
                ..
            })
        ));
        assert!(matches!(
            second,
            crate::core::Event::Recovery(crate::core::RecoveryEvent {
                attempt: 2,
                max_attempts: Some(2),
                recovered: true,
                ..
            })
        ));

        // 2. Exhausted retries emit terminal Failed(Timeout).
        let (events2, mut rx2) = crate::core::Events::channel(8).unwrap();
        let err = recover_with_events(policy, &events2, &cancel, |_, _| async {
            Err::<(), Error>(Error::Timeout)
        })
        .await
        .unwrap_err();
        assert!(matches!(err, Error::Timeout));
        let mut received = Vec::new();
        while let Ok(ev) = rx2.try_recv() {
            received.push(ev);
        }
        assert!(received.iter().any(|e| matches!(
            e,
            crate::core::Event::Recovery(crate::core::RecoveryEvent {
                recovered: false,
                ..
            })
        )));
        assert!(received.iter().any(|e| matches!(
            e,
            crate::core::Event::Failed(crate::core::FailureEvent {
                category: crate::core::FailureCategory::Timeout,
                terminal: true,
                ..
            })
        )));
    }
}
