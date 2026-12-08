//! Serialized playback over the existing persistent FFmpeg/RTP session.
//!
//! A pause, seek, volume change or stop cancels and joins the current encoder
//! before another can start. Publisher connections and RTP continuity persist.
//! Position is publisher acceptance, not receiver playback. Resuming from the
//! last accepted timestamp explicitly permits replay of that access unit.
use super::{Publisher, pipeline};
use crate::{CancellationToken, Error, Result, ffmpeg::Ffmpeg};
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
};

/// Consumer-owned seekable input; the controller retains it until shutdown.
#[derive(Clone)]
pub enum Source {
    /// Local media file, never removed by playback.
    Local(PathBuf),
    /// Existing progressive Range bridge; its creator owns bridge shutdown.
    #[cfg(feature = "torrent")]
    Bridge(Arc<crate::torrent::http::Bridge>),
}
impl Source {
    fn input(&self) -> pipeline::Input<'_> {
        match self {
            Self::Local(path) => pipeline::Input::Local(path),
            #[cfg(feature = "torrent")]
            Self::Bridge(bridge) => pipeline::Input::Bridge(bridge),
        }
    }
}
/// Observable lifecycle. Buffering means no complete A/V checkpoint yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    /// Probed input waiting for play.
    Idle,
    /// Encoding started; complete enabled-track delivery is not observed yet.
    Buffering,
    /// At least one complete checkpoint has been accepted by the publisher.
    Playing,
    /// Encoder and forwarding have been joined.
    Paused,
    /// Previous encoder is being joined for a seek.
    Seeking,
    /// Current resources are being joined.
    Stopping,
    /// Input ended normally.
    Ended,
    /// Encoding or forwarding failed; explicit recovery is required.
    Failed,
    /// Controller shut down and its worker joined.
    Closed,
}
/// Safe, finite failure categories; subprocess diagnostics are not retained.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failure {
    /// Deadline or inactivity deadline expired.
    Timeout,
    /// Input, security, filesystem, resource or provider failure.
    Operation,
}
/// Choice required for resume/recovery and running volume replacement.
#[derive(Debug, Clone, Copy)]
pub enum ResumePoint {
    /// Consumer-selected absolute source position.
    Absolute(Duration),
    /// Replay from the conservative last complete publisher-accepted timestamp.
    /// This may replay an access unit and is never remote playback confirmation.
    LastAccepted,
}
/// Finite controller configuration. Uses the existing shared process budget.
#[derive(Debug, Clone)]
pub struct Config {
    /// Existing encoding, pacing and RTP session configuration.
    pub pipeline: pipeline::Config,
    /// Maximum queued control requests (1..=1024).
    pub commands: usize,
    /// Maximum lifetime encoder replacements, including explicit recovery.
    pub replacements: u16,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            pipeline: pipeline::Config::default(),
            commands: 16,
            replacements: 1024,
        }
    }
}
/// Latest coalesced state event, separate from the live delivery progress handle.
#[derive(Debug, Clone, Copy)]
pub struct Snapshot {
    /// Current state.
    pub state: State,
    /// Requested source position for this segment.
    pub requested: Duration,
    /// Known container duration, or unknown.
    pub duration: Option<Duration>,
    /// Requested gain (1.0 is unchanged).
    pub volume: f32,
    /// Encoder segment replacements admitted so far (not OS process count).
    pub replacements: u16,
    /// Last asynchronous segment failure.
    pub failure: Option<Failure>,
}
#[derive(Clone, Copy)]
enum Command {
    Play,
    Pause,
    Resume(ResumePoint),
    Seek(Duration),
    Volume(f32, ResumePoint),
    Stop,
    Keyframe(ResumePoint),
    Bitrate(u32, ResumePoint),
}
struct Envelope {
    command: Command,
    reply: oneshot::Sender<Result<()>>,
}
/// Single owned worker and bounded command queue. Dropping requests cancellation;
/// call shutdown to join subprocess cleanup. The shared publisher stays owned by
/// its creator and can be explicitly shut down after all controllers stop.
pub struct Controller {
    transport: crate::rtp::transport::ResourceObserver,
    publisher: Arc<Publisher>,
    bitrate: Arc<AtomicU32>,
    video_enabled: bool,
    commands: mpsc::Sender<Envelope>,
    state: watch::Receiver<Snapshot>,
    progress: pipeline::Progress,
    cancel: CancellationToken,
    worker: Option<JoinHandle<Result<()>>>,
}
impl Controller {
    /// Observe this controller's owned RTP/RTCP handles through joined shutdown.
    /// Native WebRTC sockets are outside this observation scope.
    pub fn transport_resources(&self) -> crate::rtp::transport::ResourceObserver {
        self.transport.clone()
    }

    /// Probe a seekable input and initialize one persistent RTP session. No encoder
    /// starts until play. Errors/cancellation propagate from real FFprobe.
    pub async fn open(
        ffmpeg: Ffmpeg,
        publisher: Arc<Publisher>,
        source: Source,
        config: Config,
        cancel: &CancellationToken,
    ) -> Result<Self> {
        if config.commands == 0 || config.commands > 1024 || config.replacements == 0 {
            return Err(Error::Invalid("invalid playback control limits".into()));
        }
        let session = pipeline::Session::new(&config.pipeline)?;
        let progress = session.progress();
        let transport = session.transport_resources();
        let metadata = match &source {
            Source::Local(path) => ffmpeg.probe(path, cancel).await?,
            #[cfg(feature = "torrent")]
            Source::Bridge(bridge) => ffmpeg.probe_bridge(bridge, cancel).await?,
        };
        let requested = config.pipeline.output.seek.unwrap_or_default();
        let snapshot = Snapshot {
            state: State::Idle,
            requested,
            duration: metadata.duration,
            volume: config.pipeline.output.volume.unwrap_or(1.0),
            replacements: 0,
            failure: None,
        };
        let (tx, rx) = mpsc::channel(config.commands);
        let (state_tx, state_rx) = watch::channel(snapshot);
        let cancel = cancel.child_token();
        let bitrate = Arc::new(AtomicU32::new(config.pipeline.output.video_bitrate));
        let video_enabled = config.pipeline.output.video;
        let worker = tokio::spawn(
            Worker {
                ffmpeg,
                publisher: publisher.clone(),
                bitrate: bitrate.clone(),
                source,
                config,
                session,
                commands: rx,
                events: state_tx,
                cancel: cancel.clone(),
            }
            .run(),
        );
        Ok(Self {
            transport,
            publisher,
            bitrate,
            video_enabled,
            commands: tx,
            state: state_rx,
            progress,
            cancel,
            worker: Some(worker),
        })
    }
    /// Synchronous last state. State events coalesce instead of retaining history.
    pub fn snapshot(&self) -> Snapshot {
        *self.state.borrow()
    }
    /// Subscribe to coalesced lifecycle changes with bounded storage.
    pub fn subscribe(&self) -> watch::Receiver<Snapshot> {
        self.state.clone()
    }
    /// Live complete-unit delivery observations, retained across cancellation.
    pub fn progress(&self) -> pipeline::Progress {
        self.progress.clone()
    }
    async fn command(&self, command: Command) -> Result<()> {
        let (reply, result) = oneshot::channel();
        tokio::select! { biased;
            () = self.cancel.cancelled() => return Err(Error::Cancelled),
            sent = self.commands.send(Envelope { command, reply }) => sent.map_err(|_| Error::Task)?,
        }
        // Once admitted the command remains owned by the worker even if this
        // calling future is dropped. Cancellation of the controller joins work.
        tokio::select! { biased;
            () = self.cancel.cancelled() => Err(Error::Cancelled),
            reply = result => reply.map_err(|_| Error::Task)?,
        }
    }
    /// Start an idle source. Ended/failed sources require explicit resume position.
    pub async fn play(&self) -> Result<()> {
        self.command(Command::Play).await
    }
    /// Stop encoding without disconnecting viewers; acknowledges after joining.
    pub async fn pause(&self) -> Result<()> {
        self.command(Command::Pause).await
    }
    /// Resume paused, ended or failed playback at an explicit checkpoint choice.
    pub async fn resume(&self, point: ResumePoint) -> Result<()> {
        self.command(Command::Resume(point)).await
    }
    /// Seek absolute media time. A paused/idle source remains paused/idle.
    pub async fn seek(&self, position: Duration) -> Result<()> {
        self.command(Command::Seek(position)).await
    }
    /// Change gain (0..=16). Running playback uses one joined encoder replacement.
    pub async fn volume(&self, volume: f32, point: ResumePoint) -> Result<()> {
        self.command(Command::Volume(volume, point)).await
    }
    /// Requested encoder target; this is not measured transport throughput.
    pub fn requested_bitrate(&self) -> u32 {
        self.bitrate.load(Ordering::Acquire)
    }
    /// Replace a running video encoder so its next stream starts with a keyframe.
    /// The explicit resume choice retains its documented replay/position limits.
    /// Acknowledgment means joined replacement admission, not remote rendering.
    pub async fn request_keyframe(&self, point: ResumePoint) -> Result<()> {
        if !self.video_enabled {
            return Err(Error::Unsupported("keyframe request requires video"));
        }
        self.command(Command::Keyframe(point)).await
    }
    /// Set a positive video bitrate target. Running playback uses a joined encoder
    /// replacement; paused/idle playback only changes the next segment's target.
    pub async fn video_bitrate(&self, bits_per_second: u32, point: ResumePoint) -> Result<()> {
        if !self.video_enabled {
            return Err(Error::Unsupported("bitrate control requires video"));
        }
        self.command(Command::Bitrate(bits_per_second, point)).await
    }
    /// Apply an explicitly enabled bounded feedback policy to this publisher's
    /// active viewers. The caller serializes Policy ownership and chooses the
    /// replay semantics. Returned actions are admitted targets/restarts, not proof
    /// that a keyframe was received or the target throughput was attained.
    pub async fn apply_feedback(
        &self,
        policy: &mut super::adaptation::Policy,
        event: &super::feedback::FeedbackEvent,
        point: ResumePoint,
    ) -> Result<Option<super::adaptation::Action>> {
        if !self.video_enabled
            || !matches!(self.snapshot().state, State::Buffering | State::Playing)
            || self.progress.snapshot().checkpoint().is_none()
        {
            return Ok(None);
        }
        let active = crate::core::bounded(&self.cancel, self.publisher.config.timeout, async {
            Ok(self
                .publisher
                .peers
                .lock()
                .await
                .iter()
                .filter(|(_, peer)| !peer.cancel.is_cancelled())
                .map(|(id, _)| *id)
                .collect::<Vec<_>>())
        })
        .await?;
        let action = policy.observe(
            event,
            std::time::Instant::now(),
            self.requested_bitrate(),
            &active,
        )?;
        match action {
            Some(super::adaptation::Action::Keyframe) => self.request_keyframe(point).await?,
            Some(super::adaptation::Action::Bitrate(target)) => {
                self.video_bitrate(target, point).await?
            }
            None => {}
        }
        Ok(action)
    }
    /// Join encoder/forwarding and return to idle at zero.
    pub async fn stop(&self) -> Result<()> {
        self.command(Command::Stop).await
    }
    /// Cancel and join the worker, including subprocess reaping. Shared publishers
    /// and consumer-owned Range bridges retain independent ownership.
    pub async fn shutdown(mut self) -> Result<()> {
        self.cancel.cancel();
        match self.worker.take() {
            Some(worker) => worker.await.map_err(|_| Error::Task)?,
            None => Ok(()),
        }
    }
}
impl Drop for Controller {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}
struct Worker {
    bitrate: Arc<AtomicU32>,
    ffmpeg: Ffmpeg,
    publisher: Arc<Publisher>,
    source: Source,
    config: Config,
    session: pipeline::Session,
    commands: mpsc::Receiver<Envelope>,
    events: watch::Sender<Snapshot>,
    cancel: CancellationToken,
}
impl Worker {
    fn update(&self, state: State) {
        self.events.send_modify(|snapshot| snapshot.state = state);
    }
    fn position(&self, point: ResumePoint) -> Result<Duration> {
        position(
            point,
            *self.events.borrow(),
            self.session.progress().snapshot(),
        )
    }
    fn apply(&mut self, command: Command, running: bool) -> Result<bool> {
        validate_command(
            command,
            running,
            *self.events.borrow(),
            self.session.progress().snapshot(),
            self.config.replacements,
        )?;
        let state = self.events.borrow().state;
        let mut start = running;
        match command {
            Command::Play if state == State::Idle => start = true,
            Command::Pause if running => {
                start = false;
                self.update(State::Paused);
            }
            Command::Resume(point)
                if matches!(state, State::Paused | State::Ended | State::Failed) =>
            {
                let position = self.position(point)?;
                self.events.send_modify(|snapshot| {
                    snapshot.requested = position;
                    snapshot.failure = None;
                });
                start = true;
            }
            Command::Seek(position) => {
                self.position(ResumePoint::Absolute(position))?;
                self.events
                    .send_modify(|snapshot| snapshot.requested = position);
            }
            Command::Volume(volume, point) => {
                if !volume.is_finite() || !(0.0..=16.0).contains(&volume) {
                    return Err(Error::Invalid("invalid playback volume".into()));
                }
                let position = if running {
                    self.position(point)?
                } else {
                    self.events.borrow().requested
                };
                self.events.send_modify(|snapshot| {
                    snapshot.volume = volume;
                    snapshot.requested = position;
                });
            }
            Command::Keyframe(point) => {
                let position = self.position(point)?;
                self.events
                    .send_modify(|snapshot| snapshot.requested = position);
            }
            Command::Bitrate(target, point) => {
                let position = if running {
                    self.position(point)?
                } else {
                    self.events.borrow().requested
                };
                self.config.pipeline.output.video_bitrate = target;
                self.bitrate.store(target, Ordering::Release);
                self.events
                    .send_modify(|snapshot| snapshot.requested = position);
            }
            Command::Stop => {
                start = false;
                self.events.send_modify(|snapshot| {
                    snapshot.requested = Duration::ZERO;
                    snapshot.failure = None;
                    snapshot.state = State::Idle;
                });
            }
            _ => return Err(Error::Invalid("invalid playback state transition".into())),
        }
        Ok(start)
    }
    async fn run(mut self) -> Result<()> {
        let mut running = false;
        let mut started = false;
        let mut shutdown_result = Ok(());
        loop {
            if self.cancel.is_cancelled() {
                break;
            }
            if !running {
                let envelope = tokio::select! { biased; () = self.cancel.cancelled() => break, envelope = self.commands.recv() => match envelope { Some(envelope) => envelope, None => break } };
                let result = self.apply(envelope.command, false);
                if let Ok(start) = result.as_ref() {
                    running = *start;
                }
                let _ = envelope.reply.send(result.map(|_| ()));
                continue;
            }
            if started {
                let replacements = self.events.borrow().replacements;
                if replacements >= self.config.replacements {
                    self.events.send_modify(|snapshot| {
                        snapshot.state = State::Failed;
                        snapshot.failure = Some(Failure::Operation);
                    });
                    running = false;
                    continue;
                }
                self.events
                    .send_modify(|snapshot| snapshot.replacements += 1);
            }
            started = true;
            let snapshot = *self.events.borrow();
            self.config.pipeline.output.seek = Some(snapshot.requested);
            self.config.pipeline.output.volume = Some(snapshot.volume);
            self.update(State::Buffering);
            let segment_cancel = self.cancel.child_token();
            let progress = self.session.progress();
            let envelope = {
                let encoding = self.session.run(
                    &self.ffmpeg,
                    &self.publisher,
                    self.source.input(),
                    &self.config.pipeline,
                    &segment_cancel,
                );
                tokio::pin!(encoding);
                let mut tick = tokio::time::interval(Duration::from_millis(20));
                let envelope = loop {
                    tokio::select! { biased;
                        () = self.cancel.cancelled() => {
                            self.events.send_modify(|s| s.state = State::Stopping);
                            segment_cancel.cancel();
                            if let Err(error) = encoding.await
                                && !matches!(error, Error::Cancelled) { shutdown_result = Err(error); }
                            break None;
                        }
                        envelope = self.commands.recv() => {
                            let envelope = match envelope {
                                Some(envelope) => {
                                    if let Err(error) = validate_command(envelope.command, true, *self.events.borrow(), progress.snapshot(), self.config.replacements) {
                                        let _ = envelope.reply.send(Err(error));
                                        continue;
                                    }
                                    Some(envelope)
                                }
                                None => None,
                            };
                            self.events.send_modify(|s| s.state = match envelope.as_ref().map(|e| &e.command) { Some(Command::Seek(_)) => State::Seeking, _ => State::Stopping });
                            segment_cancel.cancel();
                            if let Err(error) = encoding.await
                                && !matches!(error, Error::Cancelled) {
                                    self.events.send_modify(|s| { s.state = State::Failed; s.failure = Some(Failure::Operation); });
                                    if let Some(envelope) = envelope { let _ = envelope.reply.send(Err(error)); }
                                    break None;
                                }
                            break envelope;
                        }
                        result = &mut encoding => {
                            self.events.send_modify(|s| match result {
                                Ok(_) => s.state = State::Ended,
                                Err(error) => { s.state = State::Failed; s.failure = Some(if matches!(error, Error::Timeout) { Failure::Timeout } else { Failure::Operation }); }
                            });
                            break None;
                        }
                        _ = tick.tick() => {
                            if progress.snapshot().checkpoint().is_some() { self.events.send_if_modified(|s| { if s.state == State::Buffering { s.state = State::Playing; true } else { false } }); }
                        }
                    }
                };
                // The pinned future's mutable session borrow ends before applying
                // commands or starting the next segment.
                envelope
            };
            running = false;
            if let Some(envelope) = envelope {
                let result = self.apply(envelope.command, true);
                if let Ok(start) = result.as_ref() {
                    running = *start;
                }
                let _ = envelope.reply.send(result.map(|_| ()));
            }
        }
        self.update(State::Closed);
        shutdown_result
    }
}

fn position(
    point: ResumePoint,
    snapshot: Snapshot,
    progress: pipeline::ProgressSnapshot,
) -> Result<Duration> {
    let position = match point {
        ResumePoint::Absolute(position) => position,
        ResumePoint::LastAccepted => progress
            .checkpoint()
            .ok_or(Error::Unsupported("no complete delivery checkpoint"))?,
    };
    if snapshot
        .duration
        .is_some_and(|duration| position > duration)
    {
        return Err(Error::Invalid("playback position exceeds duration".into()));
    }
    Ok(position)
}
fn validate_command(
    command: Command,
    running: bool,
    snapshot: Snapshot,
    progress: pipeline::ProgressSnapshot,
    limit: u16,
) -> Result<()> {
    let starts = match command {
        Command::Play if !running && snapshot.state == State::Idle => true,
        Command::Pause if running => false,
        Command::Resume(point)
            if !running
                && matches!(snapshot.state, State::Paused | State::Ended | State::Failed) =>
        {
            position(point, snapshot, progress)?;
            true
        }
        Command::Seek(requested) => {
            position(ResumePoint::Absolute(requested), snapshot, progress)?;
            running
        }
        Command::Volume(volume, point) => {
            if !volume.is_finite() || !(0.0..=16.0).contains(&volume) {
                return Err(Error::Invalid("invalid playback volume".into()));
            }
            if running {
                position(point, snapshot, progress)?;
            }
            running
        }
        Command::Keyframe(point) if running => {
            position(point, snapshot, progress)?;
            true
        }
        Command::Bitrate(target, point) => {
            if target == 0 {
                return Err(Error::Invalid("video bitrate must be positive".into()));
            }
            if running {
                position(point, snapshot, progress)?;
            }
            running
        }
        Command::Stop => false,
        _ => return Err(Error::Invalid("invalid playback state transition".into())),
    };
    if starts && snapshot.replacements >= limit {
        return Err(Error::Exhausted("playback replacements"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn snapshot(state: State) -> Snapshot {
        Snapshot {
            state,
            requested: Duration::ZERO,
            duration: Some(Duration::from_secs(10)),
            volume: 1.0,
            replacements: 0,
            failure: None,
        }
    }
    #[test]
    fn validates_transitions_before_encoder_cancellation() {
        let progress = pipeline::ProgressSnapshot::default();
        assert!(
            validate_command(Command::Play, true, snapshot(State::Playing), progress, 2).is_err()
        );
        assert!(
            validate_command(Command::Pause, false, snapshot(State::Idle), progress, 2).is_err()
        );
        assert!(
            validate_command(Command::Pause, true, snapshot(State::Playing), progress, 2).is_ok()
        );
        assert!(
            validate_command(
                Command::Resume(ResumePoint::LastAccepted),
                false,
                snapshot(State::Paused),
                progress,
                2
            )
            .is_err()
        );
        assert!(
            validate_command(
                Command::Resume(ResumePoint::Absolute(Duration::from_secs(2))),
                false,
                snapshot(State::Paused),
                progress,
                2
            )
            .is_ok()
        );
        assert!(
            validate_command(
                Command::Seek(Duration::from_secs(11)),
                true,
                snapshot(State::Playing),
                progress,
                2
            )
            .is_err()
        );
        assert!(
            validate_command(
                Command::Volume(f32::NAN, ResumePoint::Absolute(Duration::ZERO)),
                true,
                snapshot(State::Playing),
                progress,
                2
            )
            .is_err()
        );
    }
    #[test]
    fn replay_and_replacement_admission_are_explicit() {
        let progress = pipeline::ProgressSnapshot {
            audio_enabled: true,
            audio_accepted: Some(Duration::from_secs(3)),
            ..Default::default()
        };
        assert_eq!(
            position(ResumePoint::LastAccepted, snapshot(State::Paused), progress).unwrap(),
            Duration::from_secs(3)
        );
        let exhausted = Snapshot {
            replacements: 2,
            ..snapshot(State::Paused)
        };
        assert!(matches!(
            validate_command(
                Command::Resume(ResumePoint::LastAccepted),
                false,
                exhausted,
                progress,
                2
            ),
            Err(Error::Exhausted(_))
        ));
        assert!(validate_command(Command::Stop, true, exhausted, progress, 2).is_ok());
    }
}
