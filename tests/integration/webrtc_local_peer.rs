//! Real local peer negotiation and RTP reception without public STUN/TURN.
use std::{
    sync::{Arc, Once},
    time::Duration,
};
use streamforge_rs::webrtc::{Config, Publisher, Track};
use webrtc_backend::{
    media_stream::track_remote::{TrackRemote, TrackRemoteEvent},
    peer_connection::{
        MediaEngine, PeerConnection, PeerConnectionBuilder, PeerConnectionEventHandler,
        RTCIceGatheringState, RTCPeerConnectionState, RTCSessionDescription,
    },
};
struct ReceiverEvents {
    connected: tokio::sync::mpsc::Sender<()>,
    gathered: tokio::sync::mpsc::Sender<()>,
    packets: tokio::sync::mpsc::Sender<Vec<u8>>,
}
#[async_trait::async_trait]
impl PeerConnectionEventHandler for ReceiverEvents {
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
        let tx = self.packets.clone();
        tokio::spawn(async move {
            while let Some(event) = track.poll().await {
                if let TrackRemoteEvent::OnRtpPacket(packet) = event {
                    let _ = tx.send(packet.payload.to_vec()).await;
                    break;
                }
            }
        });
    }
}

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
        let (connected, mut connected_rx) = tokio::sync::mpsc::channel(1);
        let (gathered_tx, mut gathered) = tokio::sync::mpsc::channel(1);
        let (packets, mut rx) = tokio::sync::mpsc::channel(4);
        let receiver = PeerConnectionBuilder::new()
            .with_media_engine(media)
            .with_handler(Arc::new(ReceiverEvents {
                connected,
                gathered: gathered_tx,
                packets,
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
