//! Generic VP8/Opus publisher. Consumers transport SDP and ICE themselves.
//! No global TLS provider is installed. Peers, queues and feedback are bounded.
/// Bounded receiver-feedback decisions for explicitly enabled encoder adaptation.
pub mod adaptation;
/// Bounded authenticated receiver-feedback observations.
pub mod feedback;
use crate::core::{CancellationToken, Error, Result};
use bytes::Bytes;
use rtc::{
    media_stream::MediaStreamTrack,
    rtp::packet::Packet,
    rtp_transceiver::{
        RTCRtpTransceiverDirection, RTCRtpTransceiverInit,
        rtp_sender::{
            RTCPFeedback, RTCRtpCodec, RTCRtpCodecParameters, RTCRtpCodingParameters,
            RTCRtpEncodingParameters, RtpCodecKind,
        },
    },
    shared::marshal::Unmarshal,
};
use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{Mutex, OwnedSemaphorePermit, Semaphore, broadcast, mpsc},
    task::JoinHandle,
};
use webrtc_backend::{
    media_stream::track_local::{TrackLocal, TrackLocalEvent, static_rtp::TrackLocalStaticRTP},
    peer_connection::{
        MediaEngine, PeerConnection, PeerConnectionBuilder, PeerConnectionEventHandler,
        RTCConfigurationBuilder, RTCIceCandidateInit, RTCIceGatheringState, RTCIceServer,
        RTCPeerConnectionState, RTCSessionDescription,
    },
};
struct Events {
    gathered: tokio::sync::watch::Sender<bool>,
    connected: tokio::sync::watch::Sender<bool>,
    cancel: CancellationToken,
}
#[async_trait::async_trait]
impl PeerConnectionEventHandler for Events {
    async fn on_ice_gathering_state_change(&self, state: RTCIceGatheringState) {
        if state == RTCIceGatheringState::Complete {
            self.gathered.send_replace(true);
        }
    }
    async fn on_connection_state_change(&self, state: RTCPeerConnectionState) {
        self.connected
            .send_replace(state == RTCPeerConnectionState::Connected);
        if matches!(
            state,
            RTCPeerConnectionState::Failed | RTCPeerConnectionState::Closed
        ) {
            self.cancel.cancel();
        }
    }
}
/// STUN/TURN settings. Deliberately not Debug to protect credentials.
#[derive(Clone, Default)]
pub struct IceServer {
    /// Server URLs, with stun/stuns/turn/turns schemes.
    pub urls: Vec<String>,
    /// TURN username.
    pub username: String,
    /// TURN credential.
    pub credential: String,
}
/// Publisher limits and transport policy.
#[derive(Clone)]
pub struct Config {
    /// SDP media stream identifier (1..=128 ASCII alphanumeric, hyphen or underscore).
    pub stream_id: String,
    /// Negotiate audio before video for consumers requiring stable media ordering.
    pub audio_first: bool,
    /// Maximum live/pending viewers.
    pub viewers: usize,
    /// Per-viewer outbound RTP packet slots.
    pub queue_packets: usize,
    /// Maximum RTP packet bytes.
    pub packet_bytes: usize,
    /// SDP, ICE gathering and per-write deadline.
    pub timeout: Duration,
    /// Signaling text byte limit.
    pub signaling_bytes: usize,
    /// Configured STUN/TURN servers; empty enables local peers only.
    pub ice_servers: Vec<IceServer>,
    /// Negotiated VP8 payload type.
    pub video_payload_type: u8,
    /// Negotiated Opus payload type.
    pub audio_payload_type: u8,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            stream_id: "streamforge".into(),
            audio_first: false,
            viewers: 8,
            queue_packets: 64,
            packet_bytes: 1500,
            timeout: Duration::from_secs(10),
            signaling_bytes: 64 * 1024,
            ice_servers: Vec::new(),
            video_payload_type: 96,
            audio_payload_type: 111,
        }
    }
}
/// Media track carried by an RTP packet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Track {
    /// VP8 at 90 kHz.
    Video,
    /// Opus at 48 kHz, stereo.
    Audio,
}
struct Peer {
    pc: Arc<dyn PeerConnection>,
    connected: tokio::sync::watch::Receiver<bool>,
    tx: mpsc::Sender<(Track, Bytes)>,
    cancel: CancellationToken,
    tasks: Mutex<Vec<JoinHandle<()>>>,
    _permit: OwnedSemaphorePermit,
}
impl Drop for Peer {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}
/// Owner-local observations, not an OS socket census or receiver-rendering proof.
/// Fields are observational while workers concurrently advance their counters.
#[derive(Debug, Clone, Copy)]
pub struct ResourceSnapshot {
    /// Configured viewer admission ceiling.
    pub configured_viewer_limit: usize,
    /// Listed peers, including pending offers and cancelled entries not yet removed.
    pub admitted_viewers: usize,
    /// Listed peers whose latest backend state event reported Connected.
    pub observed_connected_viewers: usize,
    /// Listed peer tokens already cancelled.
    pub cancelled_viewers: usize,
    /// Permits held during setup, listed lifetime and removal cleanup.
    pub admitted_viewer_permits: usize,
    /// Occupied slots across listed peers' outbound queues, not network delivery.
    pub occupied_outbound_slots: usize,
    /// Configured outbound slots for each viewer.
    pub outbound_slots_per_viewer: usize,
    /// Retained worker handles associated with listed peers; excludes removal in progress.
    pub listed_worker_handles: usize,
    /// Listed worker handles not yet finished, not backend threads/tasks.
    pub unfinished_listed_workers: usize,
    /// Successful per-viewer RTP queue admissions, including repeats.
    pub queued_rtp_deliveries: u64,
    /// Raw RTP bytes admitted across viewer queues, not emitted network bytes.
    pub queued_rtp_bytes: u64,
    /// Viewers disconnected after an observed full outbound queue.
    pub queue_full_disconnects: u64,
    /// Queue items consumed while the latest connection state was not Connected.
    pub unconnected_queue_drops: u64,
    /// Queued RTP items rejected by the backend packet parser.
    pub malformed_queue_drops: u64,
    /// Backend write errors/deadlines; not measured network packet loss.
    pub native_write_failures: u64,
    /// Backend write deadlines that expired.
    pub native_write_timeouts: u64,
    /// Authenticated RTCP observations classified for an exact viewer track.
    pub classified_feedback_events: u64,
    /// Bounded feedback items currently retained for subscribers.
    pub retained_feedback_events: usize,
    /// Current feedback subscriptions; slow observers receive explicit Lagged errors.
    pub feedback_subscribers: usize,
}
#[derive(Default)]
struct Counters {
    queued: AtomicU64,
    bytes: AtomicU64,
    full: AtomicU64,
    unconnected: AtomicU64,
    malformed: AtomicU64,
    write_failures: AtomicU64,
    write_timeouts: AtomicU64,
    feedback: AtomicU64,
}
fn add_counter(counter: &AtomicU64, amount: u64) {
    let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
        Some(value.saturating_add(amount))
    });
}
/// Publisher owns all admitted peer connections. Call shutdown to close sockets
/// and join feedback/writer tasks. Full queues disconnect slow viewers.
pub struct Publisher {
    config: Config,
    permits: Arc<Semaphore>,
    peers: Mutex<HashMap<u64, Arc<Peer>>>,
    feedback: broadcast::Sender<feedback::FeedbackEvent>,
    counters: Arc<Counters>,
    cancel: CancellationToken,
}
fn video_feedback(video: bool) -> Vec<RTCPFeedback> {
    if video {
        [
            ("nack", ""),
            ("nack", "pli"),
            ("ccm", "fir"),
            ("goog-remb", ""),
        ]
        .into_iter()
        .map(|(typ, parameter)| RTCPFeedback {
            typ: typ.into(),
            parameter: parameter.into(),
        })
        .collect()
    } else {
        Vec::new()
    }
}
fn upstream<T>(result: webrtc_backend::error::Result<T>) -> Result<T> {
    result.map_err(|_| Error::Provider("WebRTC operation failed".into()))
}
impl Publisher {
    /// Validate bounded configuration. Construction performs no network I/O.
    pub fn new(config: Config) -> Result<Self> {
        if rustls::crypto::CryptoProvider::get_default().is_none() {
            return Err(Error::Invalid(
                "WebRTC requires an application-selected process TLS crypto provider".into(),
            ));
        }

        if config.stream_id.is_empty()
            || config.stream_id.len() > 128
            || !config
                .stream_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
            || config.viewers == 0
            || config.viewers > Semaphore::MAX_PERMITS
            || config.queue_packets == 0
            || config.queue_packets > Semaphore::MAX_PERMITS
            || config.packet_bytes < 12
            || config.signaling_bytes == 0
            || config.timeout.is_zero()
            || tokio::time::Instant::now()
                .checked_add(config.timeout)
                .is_none()
            || config.video_payload_type > 127
            || config.audio_payload_type > 127
            || config.video_payload_type == config.audio_payload_type
        {
            return Err(Error::Invalid("invalid WebRTC configuration".into()));
        }
        for server in &config.ice_servers {
            for url in &server.urls {
                if !["stun:", "stuns:", "turn:", "turns:"]
                    .iter()
                    .any(|scheme| url.starts_with(scheme))
                {
                    return Err(Error::Invalid("invalid ICE server scheme".into()));
                }
            }
        }
        let feedback_capacity = config.queue_packets.min(4096).next_power_of_two();
        let (feedback, _) = broadcast::channel(feedback_capacity);
        Ok(Self {
            counters: Arc::new(Counters::default()),
            feedback,
            permits: Arc::new(Semaphore::new(config.viewers)),
            config,
            peers: Mutex::new(HashMap::new()),
            cancel: CancellationToken::new(),
        })
    }
    /// Inspect bounded owned resources, including after shutdown. Snapshot
    /// acquisition has the configured operation deadline; no task history or labels
    /// are allocated. RSS, OS sockets, actual transport bytes and remote rendering
    /// require separate observations and are not inferred from these counters.
    pub async fn resources(&self) -> Result<ResourceSnapshot> {
        tokio::time::timeout(self.config.timeout, async {
            let peers = self.peers.lock().await;
            let mut connected = 0;
            let mut cancelled = 0;
            let mut occupied = 0usize;
            let mut workers = 0usize;
            let mut unfinished = 0usize;
            for peer in peers.values() {
                connected += usize::from(*peer.connected.borrow());
                cancelled += usize::from(peer.cancel.is_cancelled());
                occupied = occupied
                    .saturating_add(peer.tx.max_capacity().saturating_sub(peer.tx.capacity()));
                let tasks = peer.tasks.lock().await;
                workers = workers.saturating_add(tasks.len());
                unfinished = unfinished
                    .saturating_add(tasks.iter().filter(|task| !task.is_finished()).count());
            }
            let c = &self.counters;
            ResourceSnapshot {
                configured_viewer_limit: self.config.viewers,
                admitted_viewers: peers.len(),
                observed_connected_viewers: connected,
                cancelled_viewers: cancelled,
                admitted_viewer_permits: self
                    .config
                    .viewers
                    .saturating_sub(self.permits.available_permits()),
                occupied_outbound_slots: occupied,
                outbound_slots_per_viewer: self.config.queue_packets,
                listed_worker_handles: workers,
                unfinished_listed_workers: unfinished,
                queued_rtp_deliveries: c.queued.load(Ordering::Relaxed),
                queued_rtp_bytes: c.bytes.load(Ordering::Relaxed),
                queue_full_disconnects: c.full.load(Ordering::Relaxed),
                unconnected_queue_drops: c.unconnected.load(Ordering::Relaxed),
                malformed_queue_drops: c.malformed.load(Ordering::Relaxed),
                native_write_failures: c.write_failures.load(Ordering::Relaxed),
                native_write_timeouts: c.write_timeouts.load(Ordering::Relaxed),
                classified_feedback_events: c.feedback.load(Ordering::Relaxed),
                retained_feedback_events: self.feedback.len(),
                feedback_subscribers: self.feedback.receiver_count(),
            }
        })
        .await
        .map_err(|_| Error::Timeout)
    }
    /// Subscribe to bounded, authenticated receiver RTCP observations. The queue
    /// holds up to 4096 events (queue_packets rounded up to a power of two, capped
    /// at 4096). Lag is explicit via RecvError::Lagged. Events retain only bounded
    /// scalar data, with no additional viewer map. Feedback
    /// is a receiver request/report, not encoder action or confirmed rendering.
    pub fn subscribe_feedback(&self) -> broadcast::Receiver<feedback::FeedbackEvent> {
        self.feedback.subscribe()
    }
    /// Create an SDP offer with fully gathered ICE candidates. Errors close the
    /// partial peer; duplicate viewer IDs are rejected. Pending offers consume slots.
    pub async fn offer(&self, id: u64) -> Result<String> {
        if self.cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let permit = self
            .permits
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Exhausted("WebRTC viewers"))?;
        let mut peers = self.peers.lock().await;
        if peers.contains_key(&id) {
            return Err(Error::Invalid("duplicate viewer ID".into()));
        }
        let mut media = MediaEngine::default();
        for (kind, mime, clock, channels, pt) in [
            (
                RtpCodecKind::Video,
                "video/VP8",
                90000,
                0,
                self.config.video_payload_type,
            ),
            (
                RtpCodecKind::Audio,
                "audio/opus",
                48000,
                2,
                self.config.audio_payload_type,
            ),
        ] {
            upstream(media.register_codec(
                RTCRtpCodecParameters {
                    rtp_codec: RTCRtpCodec {
                        mime_type: mime.into(),
                        clock_rate: clock,
                        channels,
                        sdp_fmtp_line: if channels == 2 {
                            "minptime=10;useinbandfec=1".into()
                        } else {
                            String::new()
                        },
                        rtcp_feedback: video_feedback(channels == 0),
                    },
                    payload_type: pt,
                },
                kind,
            ))?;
        }
        let cancel = self.cancel.child_token();
        let registry = feedback::registry(
            &mut media,
            self.config.queue_packets.min(4096),
            cancel.clone(),
        )?;
        let (gathered_tx, mut gathered) = tokio::sync::watch::channel(false);
        let (connected_tx, connected) = tokio::sync::watch::channel(false);
        let config = RTCConfigurationBuilder::new()
            .with_ice_servers(
                self.config
                    .ice_servers
                    .iter()
                    .map(|s| RTCIceServer {
                        urls: s.urls.clone(),
                        username: s.username.clone(),
                        credential: s.credential.clone(),
                    })
                    .collect(),
            )
            .build();
        let pc: Arc<dyn PeerConnection> = Arc::new(upstream(
            PeerConnectionBuilder::new()
                .with_configuration(config)
                .with_media_engine(media)
                .with_interceptor_registry(registry)
                .with_handler(Arc::new(Events {
                    gathered: gathered_tx,
                    connected: connected_tx,
                    cancel: cancel.clone(),
                }))
                .with_udp_addrs(vec!["0.0.0.0:0", "[::]:0"])
                .build()
                .await,
        )?);
        let setup = async {
            let mut tracks = Vec::new();

            let mut layouts = [
                ("video/VP8", 90000, 0, "video"),
                ("audio/opus", 48000, 2, "audio"),
            ];
            if self.config.audio_first {
                layouts.swap(0, 1);
            }
            for (mime, clock, channels, name) in layouts {
                let kind = if channels == 2 {
                    RtpCodecKind::Audio
                } else {
                    RtpCodecKind::Video
                };
                let ssrc = rand::random::<u32>().max(1);
                let track = Arc::new(TrackLocalStaticRTP::new(MediaStreamTrack::new(
                    self.config.stream_id.clone(),
                    name.to_owned(),
                    name.to_owned(),
                    kind,
                    vec![RTCRtpEncodingParameters {
                        rtp_coding_parameters: RTCRtpCodingParameters {
                            ssrc: Some(ssrc),
                            ..Default::default()
                        },
                        codec: RTCRtpCodec {
                            mime_type: mime.into(),
                            clock_rate: clock,
                            channels,
                            sdp_fmtp_line: if channels == 2 {
                                "minptime=10;useinbandfec=1".into()
                            } else {
                                String::new()
                            },
                            rtcp_feedback: video_feedback(channels == 0),
                        },
                        ..Default::default()
                    }],
                )));
                upstream(
                    pc.add_transceiver_from_track(
                        track.clone(),
                        Some(RTCRtpTransceiverInit {
                            direction: RTCRtpTransceiverDirection::Sendonly,
                            ..Default::default()
                        }),
                    )
                    .await,
                )?;
                tracks.push((track, ssrc));
            }
            let offer = upstream(pc.create_offer(None).await)?;
            upstream(pc.set_local_description(offer).await)?;
            gathered
                .wait_for(|ready| *ready)
                .await
                .map_err(|_| Error::Task)?;
            let sdp = pc.local_description().await.ok_or(Error::Task)?.sdp;
            if sdp.len() > self.config.signaling_bytes {
                return Err(Error::Exhausted("SDP bytes"));
            }
            Ok((sdp, tracks))
        };
        let result = tokio::select! {biased;()=cancel.cancelled()=>Err(Error::Cancelled),r=tokio::time::timeout(self.config.timeout,setup)=>r.map_err(|_|Error::Timeout).and_then(|r|r)};
        let (sdp, tracks) = match result {
            Ok(v) => v,
            Err(e) => {
                let _ = pc.close().await;
                return Err(e);
            }
        };
        let (tx, mut rx) = mpsc::channel::<(Track, Bytes)>(self.config.queue_packets);
        let worker_cancel = cancel.clone();
        let timeout = self.config.timeout;
        let worker_pc = pc.clone();
        let audio_first = self.config.audio_first;
        let peer_connected = connected.clone();
        let counters = self.counters.clone();
        let feedback_tracks = tracks.clone();
        let mut tasks = vec![tokio::spawn(async move {
            loop {
                let item =
                    tokio::select! {biased;()=worker_cancel.cancelled()=>break,p=rx.recv()=>p};
                let Some((kind, bytes)) = item else {
                    break;
                };
                let index = match kind {
                    Track::Video => usize::from(audio_first),
                    Track::Audio => usize::from(!audio_first),
                };
                if !*connected.borrow() {
                    add_counter(&counters.unconnected, 1);
                    continue;
                }
                let mut data = bytes;
                let Ok(mut packet) = Packet::unmarshal(&mut data) else {
                    add_counter(&counters.malformed, 1);
                    continue;
                };
                packet.header.ssrc = tracks[index].1;
                let result = tokio::select! {biased;()=worker_cancel.cancelled()=>break,r=tokio::time::timeout(timeout,tracks[index].0.write_rtp(packet))=>r};
                if !matches!(result, Ok(Ok(_))) {
                    add_counter(&counters.write_failures, 1);
                    if result.is_err() {
                        add_counter(&counters.write_timeouts, 1);
                    }
                    worker_cancel.cancel();
                    break;
                }
            }
            let _ = worker_pc.close().await;
        })];
        for (index, (track, ssrc)) in feedback_tracks.into_iter().enumerate() {
            let token = cancel.clone();
            let events = self.feedback.clone();
            let counters = self.counters.clone();
            let kind = if (index == 0) == audio_first {
                Track::Audio
            } else {
                Track::Video
            };
            tasks.push(tokio::spawn(async move {
                loop {
                    let event = tokio::select! { biased; () = token.cancelled() => break, event = track.poll() => event };
                    match event {
                        Some(TrackLocalEvent::OnRtcpPacket(packets)) => {
                            for packet in packets {
                                if let Some(feedback) = feedback::classify_for(packet.as_ref(), ssrc) {
                                    add_counter(&counters.feedback,1);
                                    // No listeners is normal; lagging listeners observe
                                    // an explicit bounded-channel loss indication.
                                    let _ = events.send(feedback::FeedbackEvent {viewer_id:id, track:kind, kind:feedback});
                                }
                            }
                        }
                        Some(_) => {}
                        None => break,
                    }
                }
            }));
        }
        peers.insert(
            id,
            Arc::new(Peer {
                connected: peer_connected,
                pc,
                tx,
                cancel,
                tasks: Mutex::new(tasks),
                _permit: permit,
            }),
        );
        Ok(sdp)
    }
    /// Apply a consumer-transported SDP answer. Text is bounded; errors are explicit.
    pub async fn answer(&self, id: u64, sdp: String) -> Result<()> {
        if sdp.len() > self.config.signaling_bytes {
            return Err(Error::Exhausted("SDP bytes"));
        }
        let peer = self.peer(id).await?;
        let answer = upstream(RTCSessionDescription::answer(sdp))?;
        crate::core::bounded(&peer.cancel, self.config.timeout, async {
            upstream(peer.pc.set_remote_description(answer).await)
        })
        .await
    }
    /// Add a trickle ICE candidate. Fully gathered offers also work without trickle.
    pub async fn candidate(
        &self,
        id: u64,
        candidate: String,
        mid: Option<String>,
        line: Option<u16>,
    ) -> Result<()> {
        if candidate.len() + mid.as_ref().map_or(0, String::len) > self.config.signaling_bytes {
            return Err(Error::Exhausted("ICE bytes"));
        }
        let peer = self.peer(id).await?;
        crate::core::bounded(&peer.cancel, self.config.timeout, async {
            upstream(
                peer.pc
                    .add_ice_candidate(RTCIceCandidateInit {
                        candidate,
                        sdp_mid: mid,
                        sdp_mline_index: line,
                        username_fragment: None,
                        url: None,
                    })
                    .await,
            )
        })
        .await
    }
    async fn peer(&self, id: u64) -> Result<Arc<Peer>> {
        self.peers
            .lock()
            .await
            .get(&id)
            .cloned()
            .ok_or_else(|| Error::Invalid("unknown viewer".into()))
    }
    /// Fan out an RTP packet without waiting for network writes. Overfull or dead
    /// viewers are disconnected and removed; return the number of admitted deliveries.
    pub async fn send(&self, track: Track, packet: &[u8]) -> Result<usize> {
        if self.cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if packet.len() > self.config.packet_bytes {
            return Err(Error::Exhausted("RTP packet bytes"));
        }
        if packet.len() < 12 || packet[0] >> 6 != 2 {
            return Err(Error::Invalid("invalid RTP header".into()));
        }
        let data = Bytes::copy_from_slice(packet);
        let mut dead = Vec::new();
        let mut count = 0;
        {
            let peers = self.peers.lock().await;
            for (id, peer) in peers.iter() {
                if peer.cancel.is_cancelled() {
                    dead.push(*id);
                    continue;
                }
                match peer.tx.try_send((track, data.clone())) {
                    Ok(()) => {
                        count += 1;
                        add_counter(&self.counters.queued, 1);
                        add_counter(&self.counters.bytes, packet.len() as u64);
                    }
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        add_counter(&self.counters.full, 1);
                        dead.push(*id);
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => dead.push(*id),
                }
            }
        }
        for id in dead {
            self.remove(id).await?;
        }
        Ok(count)
    }
    /// Number of admitted viewers, including peers awaiting an answer.
    pub async fn viewers(&self) -> usize {
        self.peers.lock().await.len()
    }
    /// Disconnect one viewer and join its tasks. Unknown IDs are idempotent.
    pub async fn remove(&self, id: u64) -> Result<()> {
        let peer = self.peers.lock().await.remove(&id);
        if let Some(peer) = peer {
            peer.cancel.cancel();
            let result = upstream(peer.pc.close().await);
            for task in peer.tasks.lock().await.drain(..) {
                task.await.map_err(|_| Error::Task)?;
            }
            result?;
        }
        Ok(())
    }
    /// Cancel admission, close every peer, and await all tasks.
    pub async fn shutdown(&self) -> Result<()> {
        self.cancel.cancel();
        self.disconnect_all().await
    }
    /// Close current viewers and join their tasks without permanently stopping
    /// admission. Callers must serialize this against new offers when they need
    /// a stable empty viewer set. Shutdown also cancels future admission.
    pub async fn disconnect_all(&self) -> Result<()> {
        let ids: Vec<_> = self.peers.lock().await.keys().copied().collect();
        let mut error = None;
        for id in ids {
            if let Err(e) = self.remove(id).await
                && error.is_none()
            {
                error = Some(e);
            }
        }
        error.map_or(Ok(()), Err)
    }
}
impl Drop for Publisher {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

/// Explicitly select ring as the process-wide Rustls provider. Call this from
/// application startup, before any TLS users. This is a global mutation requested
/// by the caller; publisher construction never calls it. Returns an error if any
/// provider was previously selected, including by another library.
pub fn install_ring_crypto_provider() -> Result<()> {
    rustls::crypto::ring::default_provider()
        .install_default()
        .map_err(|_| Error::Invalid("a process TLS crypto provider was already selected".into()))
}

/// Supervised FFmpeg-to-WebRTC media delivery.
#[cfg(all(feature = "ffmpeg", feature = "rtp"))]
pub mod pipeline;

/// Serialized playback controls over persistent RTP/WebRTC sessions.
#[cfg(all(feature = "ffmpeg", feature = "rtp"))]
pub mod playback;
