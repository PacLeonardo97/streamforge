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
        let reader = tokio::spawn(async move {
            while let Some(event) = track.poll().await {
                if let TrackRemoteEvent::OnRtpPacket(packet) = event {
                    let codec = track.codec(packet.header.ssrc).await.unwrap().mime_type;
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
