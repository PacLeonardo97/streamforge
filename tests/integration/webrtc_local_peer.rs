//! Real local peer negotiation and RTP reception without public STUN/TURN.
use std::{
    sync::{Arc, Once},
    time::Duration,
};
use streamforge_rs::webrtc::{Config, Publisher, Track};
use webrtc_backend::{
    api::{APIBuilder, media_engine::MediaEngine},
    peer_connection::{
        configuration::RTCConfiguration, peer_connection_state::RTCPeerConnectionState,
        sdp::session_description::RTCSessionDescription,
    },
};

fn ensure_crypto_provider() {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        let _ = streamforge_rs::webrtc::install_ring_crypto_provider();
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_receiver_gets_opus_and_viewer_limits_cleanup() {
    ensure_crypto_provider();
    tokio::time::timeout(Duration::from_secs(30), async {
        let publisher = Publisher::new(Config {
            viewers: 1,
            ..Config::default()
        })
        .unwrap();
        let offer = publisher.offer(7).await.unwrap();
        assert!(offer.contains("VP8/90000"));
        assert!(offer.contains("opus/48000"));
        assert_eq!(publisher.viewers().await, 1);
        assert!(publisher.offer(8).await.is_err());

        let mut media = MediaEngine::default();
        media.register_default_codecs().unwrap();
        let receiver = Arc::new(
            APIBuilder::new()
                .with_media_engine(media)
                .build()
                .new_peer_connection(RTCConfiguration::default())
                .await
                .unwrap(),
        );
        let (connected_tx, mut connected_rx) = tokio::sync::mpsc::channel(1);
        receiver.on_peer_connection_state_change(Box::new(move |state| {
            let connected_tx = connected_tx.clone();
            Box::pin(async move {
                if state == RTCPeerConnectionState::Connected {
                    let _ = connected_tx.try_send(());
                }
            })
        }));
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        receiver.on_track(Box::new(move |track, _, _| {
            let tx = tx.clone();
            Box::pin(async move {
                if let Ok((packet, _)) = track.read_rtp().await {
                    let _ = tx.send(packet.payload.to_vec()).await;
                }
            })
        }));

        receiver
            .set_remote_description(RTCSessionDescription::offer(offer).unwrap())
            .await
            .unwrap();
        let mut gathered = receiver.gathering_complete_promise().await;
        let answer = receiver.create_answer(None).await.unwrap();
        receiver.set_local_description(answer).await.unwrap();
        let _ = gathered.recv().await;
        publisher
            .answer(7, receiver.local_description().await.unwrap().sdp)
            .await
            .unwrap();

        // Wait for ICE/DTLS readiness before streaming RTP so the bounded outbound
        // packet queue cannot overflow during handshake on slow CI runners.
        connected_rx
            .recv()
            .await
            .expect("local WebRTC peer must reach Connected state");

        let mut sequence = 0u16;
        let mut timestamp = 0u32;
        let payload = loop {
            let mut packet = vec![0x80, 111, 0, 0, 0, 0, 0, 0, 0, 0, 0, 17, 0xf8, 0xff, 0xfe];
            packet[2..4].copy_from_slice(&sequence.to_be_bytes());
            packet[4..8].copy_from_slice(&timestamp.to_be_bytes());
            let delivered = publisher.send(Track::Audio, &packet).await.unwrap();
            assert_eq!(delivered, 1, "connected viewer must remain admitted");
            sequence = sequence.wrapping_add(1);
            timestamp = timestamp.wrapping_add(960);
            tokio::select! {
                p = rx.recv() => break p.unwrap(),
                () = tokio::time::sleep(Duration::from_millis(20)) => {}
            }
        };
        assert_eq!(payload, [0xf8, 0xff, 0xfe]);
        publisher.shutdown().await.unwrap();
        assert_eq!(publisher.viewers().await, 0);
        receiver.close().await.unwrap();
    })
    .await
    .expect("local WebRTC operation deadline");
}
