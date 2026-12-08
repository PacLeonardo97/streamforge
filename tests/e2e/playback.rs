//! Real FFmpeg -> controlled persistent RTP -> local WebRTC receiver.
#[path = "../fixtures/media.rs"]
mod media;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use streamforge_rs::{
    CancellationToken,
    ffmpeg::{Config as MediaConfig, Ffmpeg},
    webrtc::{
        Config as PeerConfig, Publisher,
        playback::{Config, Controller, ResumePoint, Source, State},
    },
};
use webrtc_backend::{
    media_stream::track_remote::{TrackRemote, TrackRemoteEvent},
    peer_connection::{
        MediaEngine, PeerConnection, PeerConnectionBuilder, PeerConnectionEventHandler,
        RTCIceGatheringState, RTCPeerConnectionState, RTCSessionDescription,
    },
};
struct Events {
    keyframes: Option<tokio::sync::mpsc::Sender<(u32, u32, bool)>>,
    request_feedback: bool,
    connected: tokio::sync::mpsc::Sender<()>,
    gathered: tokio::sync::mpsc::Sender<()>,
    packets: tokio::sync::mpsc::Sender<(String, u16, u32, u32)>,
    readers: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
}
#[async_trait::async_trait]
impl PeerConnectionEventHandler for Events {
    async fn on_ice_gathering_state_change(&self, state: RTCIceGatheringState) {
        if state == RTCIceGatheringState::Complete {
            let _ = self.gathered.try_send(());
        }
    }
    async fn on_connection_state_change(&self, state: RTCPeerConnectionState) {
        if state == RTCPeerConnectionState::Connected {
            let _ = self.connected.try_send(());
        }
    }
    async fn on_track(&self, track: Arc<dyn TrackRemote>) {
        let packets = self.packets.clone();
        let request_feedback = self.request_feedback;
        let keyframes = self.keyframes.clone();
        let reader = tokio::spawn(async move {
            let mut requested = false;
            while let Some(event) = track.poll().await {
                if let TrackRemoteEvent::OnRtpPacket(packet) = event {
                    let codec = track.codec(packet.header.ssrc).await.unwrap().mime_type;
                    if let Some(keyframes) = &keyframes
                        && codec.to_ascii_lowercase().contains("vp8")
                        && let Some(keyframe) = vp8_keyframe(&packet.payload)
                    {
                        let _ = keyframes.try_send((
                            packet.header.ssrc,
                            packet.header.timestamp,
                            keyframe,
                        ));
                    }
                    if request_feedback && !requested && codec.to_ascii_lowercase().contains("vp8")
                    {
                        request_rtcp_feedback(
                            &track,
                            packet.header.ssrc,
                            packet.header.sequence_number,
                        )
                        .await;
                        requested = true;
                    }
                    let _ = packets.try_send((
                        codec,
                        packet.header.sequence_number,
                        packet.header.timestamp,
                        packet.header.ssrc,
                    ));
                }
            }
        });
        self.readers.lock().unwrap().push(reader);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn playback_controls_join_replace_and_preserve_receiver_identity() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let _ = streamforge_rs::webrtc::install_ring_crypto_provider();
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("playback.webm");
        media::generate_webm_fixture(&input, true, "8").await;
        let original = tokio::fs::read(&input).await.unwrap();
        let publisher = Arc::new(Publisher::new(PeerConfig::default()).unwrap());
        let offer = publisher.offer(1).await.unwrap();
        let mut engine = MediaEngine::default();
        engine.register_default_codecs().unwrap();
        let (connected, mut connection) = tokio::sync::mpsc::channel(1);
        let (gathered, mut gather) = tokio::sync::mpsc::channel(1);
        let (packets, mut received) = tokio::sync::mpsc::channel(128);
        let readers = Arc::new(Mutex::new(Vec::new()));
        let receiver = PeerConnectionBuilder::new()
            .with_media_engine(engine)
            .with_handler(Arc::new(Events {
                request_feedback: false,
                keyframes: None,
                connected,
                gathered,
                packets,
                readers: readers.clone(),
            }))
            .with_udp_addrs(vec!["0.0.0.0:0"])
            .build()
            .await
            .unwrap();
        receiver
            .set_remote_description(RTCSessionDescription::offer(offer).unwrap())
            .await
            .unwrap();
        let answer = receiver.create_answer(None).await.unwrap();
        receiver.set_local_description(answer).await.unwrap();
        gather.recv().await.unwrap();
        publisher
            .answer(1, receiver.local_description().await.unwrap().sdp)
            .await
            .unwrap();
        connection.recv().await.unwrap();
        let token = CancellationToken::new();
        let api = Ffmpeg::new(MediaConfig {
            processes: 1,
            ..Default::default()
        })
        .unwrap();
        let player = Controller::open(
            api.clone(),
            publisher.clone(),
            Source::Local(input.clone()),
            Config::default(),
            &token,
        )
        .await
        .unwrap();
        assert_eq!(player.snapshot().state, State::Idle);
        assert!(player.pause().await.is_err());
        player.play().await.unwrap();
        let mut audio = None;
        let mut video = None;
        while audio.is_none() || video.is_none() {
            let packet = received.recv().await.unwrap();
            if packet.0.contains("opus") {
                audio = Some(packet);
            } else if packet.0.contains("VP8") || packet.0.contains("vp8") {
                video = Some(packet);
            }
        }
        while player.progress().snapshot().checkpoint().is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let initial_generation = player.progress().snapshot().generation;
        // Invalid commands must leave the working segment running.
        assert!(
            player
                .volume(f32::NAN, ResumePoint::LastAccepted)
                .await
                .is_err()
        );
        assert!(player.seek(Duration::from_secs(100)).await.is_err());
        assert_eq!(player.progress().snapshot().generation, initial_generation);
        player.pause().await.unwrap();
        assert_eq!(player.snapshot().state, State::Paused);
        let paused = player.progress().snapshot();
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(player.progress().snapshot(), paused);
        // A single process permit is reusable after acknowledged pause.
        assert!(api.probe(&input, &token).await.is_ok());
        while received.try_recv().is_ok() {}
        player.seek(Duration::from_secs(1)).await.unwrap();
        assert_eq!(player.snapshot().state, State::Paused);
        player
            .volume(0.25, ResumePoint::Absolute(Duration::from_secs(1)))
            .await
            .unwrap();
        player
            .resume(ResumePoint::Absolute(Duration::from_secs(1)))
            .await
            .unwrap();
        let previous_audio = audio.unwrap();
        let previous_video = video.unwrap();
        let mut got_audio = false;
        let mut got_video = false;
        while !got_audio || !got_video {
            let packet = received.recv().await.unwrap();
            let previous = if packet.0.contains("opus") {
                got_audio = true;
                &previous_audio
            } else {
                got_video = true;
                &previous_video
            };
            assert_eq!(packet.3, previous.3);
            assert!(packet.1.wrapping_sub(previous.1) < 32768);
            assert!(packet.2.wrapping_sub(previous.2) < (1 << 31));
        }
        while player.progress().snapshot().generation <= initial_generation
            || player.progress().snapshot().checkpoint().is_none()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            player.progress().snapshot().requested,
            Duration::from_secs(1)
        );
        assert_eq!(player.snapshot().volume, 0.25);
        assert_eq!(player.progress().snapshot().remote_rendered, None);
        player.volume(0.5, ResumePoint::LastAccepted).await.unwrap();
        let (pause, stop) = tokio::join!(player.pause(), player.stop());
        stop.unwrap();
        if let Err(error) = pause {
            assert!(matches!(error, streamforge_rs::Error::Invalid(_)));
        }
        assert_eq!(player.snapshot().state, State::Idle);
        player.shutdown().await.unwrap();
        assert!(api.probe(&input, &token).await.is_ok());
        assert_eq!(tokio::fs::read(&input).await.unwrap(), original);
        publisher.shutdown().await.unwrap();
        receiver.close().await.unwrap();
        let readers = std::mem::take(&mut *readers.lock().unwrap());
        for reader in readers {
            reader.abort();
            let _ = reader.await;
        }
    })
    .await
    .expect("playback E2E deadline");
}

#[tokio::test]
async fn failed_encoder_requires_explicit_bounded_recovery_and_external_cancel_joins() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let _ = streamforge_rs::webrtc::install_ring_crypto_provider();
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("failure.webm");
        media::generate_webm_fixture(&input, true, "1").await;
        let original = tokio::fs::read(&input).await.unwrap();
        let api = Ffmpeg::new(MediaConfig {
            ffmpeg: dir.path().join("missing-encoder"),
            processes: 1,
            ..Default::default()
        })
        .unwrap();
        let publisher = Arc::new(Publisher::new(PeerConfig::default()).unwrap());
        let cancel = CancellationToken::new();
        let player = Controller::open(
            api,
            publisher.clone(),
            Source::Local(input.clone()),
            Config {
                replacements: 1,
                ..Default::default()
            },
            &cancel,
        )
        .await
        .unwrap();
        let mut states = player.subscribe();
        player.play().await.unwrap();
        while player.snapshot().state != State::Failed {
            states.changed().await.unwrap();
        }
        assert!(player.snapshot().failure.is_some());
        player
            .resume(ResumePoint::Absolute(Duration::ZERO))
            .await
            .unwrap();
        while player.snapshot().replacements == 0 || player.snapshot().state != State::Failed {
            states.changed().await.unwrap();
        }
        assert!(matches!(
            player.resume(ResumePoint::Absolute(Duration::ZERO)).await,
            Err(streamforge_rs::Error::Exhausted(_))
        ));
        cancel.cancel();
        while player.snapshot().state != State::Closed {
            states.changed().await.unwrap();
        }
        assert!(matches!(
            player.play().await,
            Err(streamforge_rs::Error::Cancelled)
        ));
        player.shutdown().await.unwrap();
        publisher.shutdown().await.unwrap();
        assert_eq!(tokio::fs::read(input).await.unwrap(), original);
    })
    .await
    .expect("failure lifecycle deadline");
}

// Extract only the first partition's VP8 frame type from real encoder packets.
fn vp8_keyframe(payload: &[u8]) -> Option<bool> {
    let header = *payload.first()?;
    if header & 0x1f != 0x10 {
        return None;
    }
    let mut at = 1;
    if header & 0x80 != 0 {
        let extension = *payload.get(at)?;
        at += 1;
        if extension & 0x80 != 0 {
            let picture = *payload.get(at)?;
            at += 1;
            if picture & 0x80 != 0 {
                at += 1;
            }
        }
        if extension & 0x40 != 0 {
            at += 1;
        }
        if extension & 0x30 != 0 {
            at += 1;
        }
    }
    Some(*payload.get(at)? & 1 == 0)
}

async fn request_rtcp_feedback(track: &Arc<dyn TrackRemote>, media_ssrc: u32, sequence: u16) {
    use rtc::rtcp::{
        payload_feedbacks::{
            full_intra_request::{FirEntry, FullIntraRequest},
            picture_loss_indication::PictureLossIndication,
            receiver_estimated_maximum_bitrate::ReceiverEstimatedMaximumBitrate,
        },
        receiver_report::ReceiverReport,
        reception_report::ReceptionReport,
        transport_feedbacks::transport_layer_nack::{NackPair, TransportLayerNack},
    };
    let feedback: Vec<Box<dyn rtc::rtcp::Packet>> = vec![
        Box::new(PictureLossIndication {
            sender_ssrc: 1,
            media_ssrc,
        }),
        Box::new(FullIntraRequest {
            sender_ssrc: 1,
            media_ssrc: 0,
            fir: vec![FirEntry {
                ssrc: media_ssrc,
                sequence_number: 1,
            }],
        }),
        Box::new(TransportLayerNack {
            sender_ssrc: 1,
            media_ssrc,
            nacks: vec![NackPair {
                packet_id: sequence,
                lost_packets: 0,
            }],
        }),
        Box::new(ReceiverReport {
            ssrc: 1,
            reports: vec![ReceptionReport {
                ssrc: media_ssrc,
                fraction_lost: 32,
                total_lost: 1,
                last_sequence_number: u32::from(sequence),
                jitter: 9000,
                ..Default::default()
            }],
            ..Default::default()
        }),
        Box::new(ReceiverEstimatedMaximumBitrate {
            sender_ssrc: 1,
            bitrate: 250_000.0,
            ssrcs: vec![media_ssrc],
        }),
    ];
    track.write_rtcp(feedback).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn actual_receiver_feedback_reaches_bounded_publisher_events() {
    use rtc::rtp_transceiver::rtp_sender::{RTCPFeedback, RtpCodecKind};
    use streamforge_rs::webrtc::{Track, feedback::FeedbackKind};
    tokio::time::timeout(Duration::from_secs(15), async {
        let _ = streamforge_rs::webrtc::install_ring_crypto_provider();
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("feedback.webm");
        media::generate_webm_fixture(&input, true, "3").await;
        let publisher = Arc::new(Publisher::new(PeerConfig::default()).unwrap());
        let mut feedback = publisher.subscribe_feedback();
        let offer = publisher.offer(42).await.unwrap();
        for text in ["nack pli", "ccm fir", "goog-remb"] {
            assert!(offer.contains(text), "feedback must be negotiated: {text}");
        }
        let mut engine = MediaEngine::default();
        engine.register_default_codecs().unwrap();
        for (typ, parameter) in [
            ("nack", ""),
            ("nack", "pli"),
            ("ccm", "fir"),
            ("goog-remb", ""),
        ] {
            engine.register_feedback(
                RTCPFeedback {
                    typ: typ.into(),
                    parameter: parameter.into(),
                },
                RtpCodecKind::Video,
            );
        }
        let (connected, mut connection) = tokio::sync::mpsc::channel(1);
        let (gathered, mut gather) = tokio::sync::mpsc::channel(1);
        let (packets, _received) = tokio::sync::mpsc::channel(16);
        let (keyframe_tx, mut keyframes) = tokio::sync::mpsc::channel(64);
        let readers = Arc::new(Mutex::new(Vec::new()));
        let receiver = PeerConnectionBuilder::new()
            .with_media_engine(engine)
            .with_handler(Arc::new(Events {
                request_feedback: true,
                keyframes: Some(keyframe_tx),
                connected,
                gathered,
                packets,
                readers: readers.clone(),
            }))
            .with_udp_addrs(vec!["0.0.0.0:0"])
            .build()
            .await
            .unwrap();
        receiver
            .set_remote_description(RTCSessionDescription::offer(offer).unwrap())
            .await
            .unwrap();
        let answer = receiver.create_answer(None).await.unwrap();
        for text in ["nack pli", "ccm fir", "goog-remb"] {
            assert!(
                answer.sdp.contains(text),
                "receiver must accept feedback: {text}"
            );
        }
        receiver.set_local_description(answer).await.unwrap();
        gather.recv().await.unwrap();
        publisher
            .answer(42, receiver.local_description().await.unwrap().sdp)
            .await
            .unwrap();
        connection.recv().await.unwrap();
        let token = CancellationToken::new();
        let api = Ffmpeg::new(MediaConfig {
            processes: 1,
            ..Default::default()
        })
        .unwrap();
        let player = Controller::open(
            api.clone(),
            publisher.clone(),
            Source::Local(input),
            Config::default(),
            &token,
        )
        .await
        .unwrap();
        while publisher
            .resources()
            .await
            .unwrap()
            .observed_connected_viewers
            != 1
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let resources = publisher.resources().await.unwrap();
        assert_eq!(resources.admitted_viewers, 1);
        assert_eq!(resources.admitted_viewer_permits, 1);
        assert_eq!(resources.listed_worker_handles, 3);
        assert_eq!(resources.feedback_subscribers, 1);
        let transport = player.transport_resources();
        player.play().await.unwrap();
        let mut seen = [false; 5];
        let mut pli = None;
        let mut loss = None;
        while seen.iter().any(|value| !value) {
            let event = feedback.recv().await.unwrap();
            assert_eq!(event.viewer_id, 42);
            if event.track != Track::Video {
                continue;
            }
            match event.kind {
                FeedbackKind::Pli => {
                    seen[0] = true;
                    pli = Some(event.clone());
                }
                FeedbackKind::Fir => seen[1] = true,
                FeedbackKind::Nack { lost_packets: 1 } => seen[2] = true,
                FeedbackKind::ReceiverReport {
                    fraction_lost: 32,
                    jitter_ticks: 9000,
                    cumulative_lost: 1,
                    ..
                } => {
                    seen[3] = true;
                    loss = Some(event.clone());
                }
                FeedbackKind::Remb {
                    bits_per_second: 250_000,
                } => seen[4] = true,
                _ => {}
            }
        }
        assert_eq!(
            player.snapshot().replacements,
            0,
            "observations alone must not claim or trigger encoder adaptation"
        );
        while player.progress().snapshot().checkpoint().is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let generation = player.progress().snapshot().generation;
        let mut last_timestamp = None;
        while let Ok(frame) = keyframes.try_recv() {
            last_timestamp = Some(frame.1);
        }
        let last_timestamp = last_timestamp.expect("initial VP8 frame observation");
        let mut policy = streamforge_rs::webrtc::adaptation::Policy::new(
            streamforge_rs::webrtc::adaptation::Config {
                min_bitrate: 64_000,
                min_interval: Duration::from_millis(100),
                ..Default::default()
            },
        )
        .unwrap();
        let action = player
            .apply_feedback(&mut policy, &pli.unwrap(), ResumePoint::LastAccepted)
            .await
            .unwrap();
        assert_eq!(
            action,
            Some(streamforge_rs::webrtc::adaptation::Action::Keyframe)
        );
        let first = loop {
            let frame = keyframes.recv().await.unwrap();
            let distance = frame.1.wrapping_sub(last_timestamp);
            if frame.2 && distance > 0 && distance < (1 << 31) {
                break frame;
            }
        };
        while player.progress().snapshot().generation <= generation
            || player.progress().snapshot().checkpoint().is_none()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(publisher.viewers().await, 1);
        let before = player.requested_bitrate();
        while keyframes.try_recv().is_ok() {}
        let action = player
            .apply_feedback(&mut policy, &loss.unwrap(), ResumePoint::LastAccepted)
            .await
            .unwrap();
        let Some(streamforge_rs::webrtc::adaptation::Action::Bitrate(target)) = action else {
            panic!("loss must admit a lower bitrate target")
        };
        assert!(target < before && target >= 64_000);
        assert_eq!(player.requested_bitrate(), target);
        let second = loop {
            let frame = keyframes.recv().await.unwrap();
            let distance = frame.1.wrapping_sub(first.1);
            if frame.2 && distance > 0 && distance < (1 << 31) {
                break frame;
            }
        };
        assert_eq!(
            first.0, second.0,
            "viewer SSRC must survive both encoder replacements"
        );
        assert!(second.1.wrapping_sub(first.1) < (1 << 31));
        while player.progress().snapshot().generation < generation + 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(player.snapshot().replacements, 2);
        let resources = publisher.resources().await.unwrap();
        assert!(resources.classified_feedback_events >= 5);
        assert!(resources.queued_rtp_deliveries > 0);
        assert!(resources.queued_rtp_bytes >= 12 * resources.queued_rtp_deliveries);
        assert_eq!(transport.snapshot().owned_socket_handles, 4);
        player.stop().await.unwrap();
        assert_eq!(transport.snapshot().owned_socket_handles, 0);
        player.shutdown().await.unwrap();
        let resources = api.resources();
        assert_eq!(resources.owned_child_handles, 0);
        assert_eq!(resources.admitted_operation_permits, 0);
        assert!(
            resources.started >= 4,
            "probe and three actual encoding children must have started"
        );
        assert_eq!(resources.reaped, resources.started);
        assert_eq!(resources.reaping_unconfirmed, 0);
        publisher.shutdown().await.unwrap();
        let resources = publisher.resources().await.unwrap();
        assert_eq!(resources.admitted_viewers, 0);
        assert_eq!(resources.observed_connected_viewers, 0);
        assert_eq!(resources.admitted_viewer_permits, 0);
        assert_eq!(resources.occupied_outbound_slots, 0);
        assert_eq!(resources.listed_worker_handles, 0);
        receiver.close().await.unwrap();
        let readers = std::mem::take(&mut *readers.lock().unwrap());
        for reader in readers {
            reader.abort();
            let _ = reader.await;
        }
    })
    .await
    .expect("real receiver RTCP feedback deadline");
}
