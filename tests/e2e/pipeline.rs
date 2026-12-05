//! Generated legal media -> local seed -> RAM reader -> HTTP -> FFprobe/FFmpeg -> RTP -> local WebRTC.
//! Covers both explicit local materialization and direct progressive decoding.
use librqbit::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, ListenerOptions, Session, SessionOptions,
    create_torrent, spawn_utils::BlockingSpawner,
};
use std::{
    net::SocketAddr,
    sync::{Arc, Once},
    time::Duration,
};
use streamforge_rs::{
    CancellationToken, Reader, Source, SourceProvider,
    ffmpeg::{Config as MediaConfig, Ffmpeg, rtp_output::Config as OutputConfig},
    http::{Config as SourceConfig, HttpProvider},
    torrent::{
        Config as TorrentConfig, Engine, ProgressiveConfig,
        http::{Bridge, Config as BridgeConfig, TorrentFile},
    },
    webrtc::{Config as PeerConfig, Publisher, pipeline},
};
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
    packets: tokio::sync::mpsc::Sender<(String, usize)>,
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
                    let _ = tx
                        .send((
                            track.codec(packet.header.ssrc).await.unwrap().mime_type,
                            packet.payload.len(),
                        ))
                        .await;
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn generated_media_reaches_local_receiver_and_shuts_down() {
    ensure_crypto_provider();
    tokio::time::timeout(Duration::from_secs(60), async {
        let seed_dir = tempfile::tempdir().unwrap();
        let decoded_dir = tempfile::tempdir().unwrap();
        let original = seed_dir.path().join("generated.webm");
        let ffmpeg_args = [
            "-v",
            "error",
            "-nostdin",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=64x48:rate=10",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:sample_rate=48000",
            "-threads",
            "1",
            "-t",
            "1.0",
            "-c:v",
            "libvpx",
            "-c:a",
            "libopus",
            "-f",
            "webm",
        ];
        let output = tokio::process::Command::new("ffmpeg")
            .args(ffmpeg_args)
            .arg(&original)
            .output()
            .await
            .expect("real FFmpeg required");
        assert!(
            output.status.success(),
            "FFmpeg E2E fixture generation failed\nargs: {:?}\nexit: {}\nstderr: {}",
            ffmpeg_args,
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );

        let metadata = create_torrent(
            &original,
            CreateTorrentOptions {
                piece_length: Some(16384),
                ..Default::default()
            },
            &BlockingSpawner::new(1),
        )
        .await
        .unwrap()
        .as_bytes()
        .unwrap();
        let seed = Session::new_with_opts(
            seed_dir.path().to_owned(),
            SessionOptions {
                dht: None,
                disable_trackers: true,
                disable_local_service_discovery: true,
                disable_upload: false,
                listen: Some(ListenerOptions {
                    listen_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
                    ipv4_only: true,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let seed_address = seed
            .listen_addr()
            .expect("E2E seed listener must bind an ephemeral loopback port");
        let seeded = seed
            .add_torrent(
                AddTorrent::from_bytes(metadata.clone()),
                Some(AddTorrentOptions {
                    overwrite: true,
                    ..Default::default()
                }),
            )
            .await
            .unwrap()
            .into_handle()
            .unwrap();
        seeded.wait_until_initialized().await.unwrap();

        let cancel = CancellationToken::new();
        let engine = Engine::new(TorrentConfig::default()).unwrap();
        let torrent = Arc::new(
            engine
                .open_bytes(metadata.to_vec(), vec![seed_address], &cancel)
                .await
                .unwrap(),
        );
        let bridge = Bridge::start(
            Arc::new(TorrentFile::new(torrent.clone(), 0).unwrap()),
            BridgeConfig::default(),
        )
        .await
        .unwrap();
        let url: url::Url = bridge.url().parse().unwrap();
        let address = SocketAddr::new(
            url.host_str().unwrap().parse().unwrap(),
            url.port().unwrap(),
        );
        let http = HttpProvider::new(SourceConfig {
            allowed: vec![address],
            connections: 1,
            response_bytes: 1024 * 1024,
            timeout: Duration::from_secs(15),
            dns_addresses: 4,
        })
        .unwrap();
        let opened = http.open(&Source::Http(url), &cancel).await.unwrap();
        let Reader::Sequential(mut reader) = opened.reader else {
            panic!("HTTP source is sequential")
        };
        let local = decoded_dir.path().join("received.webm");
        let mut file = tokio::fs::File::create(&local).await.unwrap();
        tokio::io::copy(&mut reader, &mut file).await.unwrap();
        drop(file);
        drop(reader);
        assert_eq!(
            tokio::fs::read(&local).await.unwrap(),
            tokio::fs::read(&original).await.unwrap()
        );
        bridge.shutdown().await.unwrap();
        Arc::try_unwrap(torrent).ok().unwrap().shutdown().await;
        seed.stop().await;
        assert_eq!(engine.reserved_bytes(), 0);

        let media = Ffmpeg::new(MediaConfig::default()).unwrap();
        let probed = media.probe(&local, &cancel).await.unwrap();
        assert_eq!(probed.tracks.len(), 2);

        verify_webrtc_delivery(&media, MediaInput::Local(&local), &cancel, false).await;
    })
    .await
    .expect("pipeline E2E deadline");
}

enum MediaInput<'a> {
    Local(&'a std::path::Path),
    Bridge(&'a Bridge),
}

async fn verify_webrtc_delivery(
    media: &Ffmpeg,
    input: MediaInput<'_>,
    cancel: &CancellationToken,
    complete: bool,
) {
    let cancel = cancel.child_token();
    let publisher = Arc::new(Publisher::new(PeerConfig::default()).unwrap());
    let offer = publisher.offer(1).await.unwrap();
    let mut media_engine = MediaEngine::default();
    media_engine.register_default_codecs().unwrap();
    let (connected, mut connection) = tokio::sync::mpsc::channel(1);
    let (gathered_tx, mut gathered) = tokio::sync::mpsc::channel(1);
    let (packets, mut received) = tokio::sync::mpsc::channel(4);
    let receiver = PeerConnectionBuilder::new()
        .with_media_engine(media_engine)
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
        .answer(1, receiver.local_description().await.unwrap().sdp)
        .await
        .unwrap();
    connection
        .recv()
        .await
        .expect("E2E WebRTC peer must reach Connected state");

    let config = pipeline::Config {
        output: OutputConfig {
            video_bitrate: 100000,
            realtime: true,
            ..OutputConfig::default()
        },
        video_timestamp_step: 9000,
        ..pipeline::Config::default()
    };

    let encode_cancel = cancel.child_token();

    let pipeline_input = match input {
        MediaInput::Local(path) => pipeline::Input::Local(path),
        MediaInput::Bridge(bridge) => pipeline::Input::Bridge(bridge),
    };

    let mut encode = std::pin::pin!(pipeline::run(
        media,
        &publisher,
        pipeline_input,
        &config,
        &encode_cancel,
    ));
    let mut tracks = Vec::with_capacity(2);
    let mut encode_done = false;
    while tracks.len() < 2 {
        tokio::select! {
            res = &mut encode, if !encode_done => {
                let stats = res.expect(
                    "public pipeline failed before both WebRTC tracks arrived"
                );
                assert!(stats.video_packets > 0);
                assert!(stats.audio_packets > 0);
                println!("Pipeline stats: {stats:?}");
                encode_done = true;
                // Allow in-flight UDP/SRTP packets to be delivered, then fail fast
                // rather than hanging for the full outer test deadline.
                let remaining = tokio::time::timeout(Duration::from_secs(5), async {
                    while tracks.len() < 2 {
                        if let Some(track) = received.recv().await {
                            tracks.push(track);
                        } else {
                            break;
                        }
                    }
                }).await;
                assert!(
                    remaining.is_ok() && tracks.len() == 2,
                    "FFmpeg RTP finished before both WebRTC tracks arrived; received={tracks:?}"
                );
            }
            track = received.recv() => {
                tracks.push(track.expect("WebRTC track channel closed prematurely"));
            }
        }
    }
    if !encode_done {
        if complete {
            let stats = encode.await.unwrap();
            assert!(stats.video_packets > 0);
            assert!(stats.audio_packets > 0);
            println!("Pipeline stats: {stats:?}");
        } else {
            encode_cancel.cancel();
            let _ = encode.await;
        }
    }
    assert!(tracks.iter().all(|(_, length)| *length > 0));
    assert!(tracks.iter().any(|(mime, _)| mime == "video/VP8"));
    assert!(tracks.iter().any(|(mime, _)| mime == "audio/opus"));
    println!("WebRTC received tracks: {tracks:?}");

    cancel.cancel();
    publisher.shutdown().await.unwrap();
    receiver.close().await.unwrap();
    assert_eq!(publisher.viewers().await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn progressive_torrent_reaches_local_webrtc_receiver() {
    ensure_crypto_provider();
    tokio::time::timeout(Duration::from_secs(60), async {
        let seed_dir = tempfile::tempdir().unwrap();
        let original = seed_dir.path().join("generated.webm");
        let ffmpeg_args = [
            "-v",
            "error",
            "-nostdin",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=640x360:rate=10",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:sample_rate=48000",
            "-threads",
            "1",
            "-t",
            "3.0",
            "-c:v",
            "libvpx",
            "-deadline",
            "realtime",
            "-b:v",
            "1500000",
            "-c:a",
            "libopus",
            "-f",
            "webm",
        ];
        let output = tokio::process::Command::new("ffmpeg")
            .args(ffmpeg_args)
            .arg(&original)
            .output()
            .await
            .expect("real FFmpeg required");
        assert!(
            output.status.success(),
            "FFmpeg E2E fixture generation failed\nargs: {:?}\nexit: {}\nstderr: {}",
            ffmpeg_args,
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );

        const CACHE: u64 = 65536;
        const PIECE: u32 = 16384;

        let original_size = tokio::fs::metadata(&original).await.unwrap().len();

        assert!(
            original_size > CACHE,
            "fixture must exceed the progressive cache"
        );

        let metadata = create_torrent(
            &original,
            CreateTorrentOptions {
                piece_length: Some(PIECE),
                ..Default::default()
            },
            &BlockingSpawner::new(1),
        )
        .await
        .unwrap()
        .as_bytes()
        .unwrap();
        let seed = Session::new_with_opts(
            seed_dir.path().to_owned(),
            SessionOptions {
                dht: None,
                disable_trackers: true,
                disable_local_service_discovery: true,
                disable_upload: false,
                listen: Some(ListenerOptions {
                    listen_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
                    ipv4_only: true,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let seed_address = seed
            .listen_addr()
            .expect("E2E seed listener must bind an ephemeral loopback port");
        let seeded = seed
            .add_torrent(
                AddTorrent::from_bytes(metadata.clone()),
                Some(AddTorrentOptions {
                    overwrite: true,
                    ..Default::default()
                }),
            )
            .await
            .unwrap()
            .into_handle()
            .unwrap();
        seeded.wait_until_initialized().await.unwrap();

        let cancel = CancellationToken::new();
        let engine = Engine::new_progressive(
            TorrentConfig {
                memory_bytes: CACHE,
                piece_bytes: PIECE,
                sessions: 1,
                ..TorrentConfig::default()
            },
            ProgressiveConfig {
                read_ahead_bytes: u64::from(PIECE),
                ..ProgressiveConfig::default()
            },
        )
        .unwrap();
        let torrent = Arc::new(
            engine
                .open_bytes(metadata.to_vec(), vec![seed_address], &cancel)
                .await
                .unwrap(),
        );
        let bridge = Bridge::start(
            Arc::new(TorrentFile::new(torrent.clone(), 0).unwrap()),
            BridgeConfig {
                connections: 4,
                chunk_bytes: 4096,
                timeout: Duration::from_secs(30),
                ..BridgeConfig::default()
            },
        )
        .await
        .unwrap();
        let media = Ffmpeg::new(MediaConfig::default()).unwrap();

        let probed = media.probe_bridge(&bridge, &cancel).await.unwrap();

        assert_eq!(probed.tracks.len(), 2);
        assert!(engine.reserved_bytes() <= CACHE);

        let started = std::time::Instant::now();

        verify_webrtc_delivery(&media, MediaInput::Bridge(&bridge), &cancel, true).await;

        assert!(torrent.downloaded_bytes() > 0);
        assert!(torrent.retained_bytes() <= CACHE);
        assert!(engine.reserved_bytes() <= CACHE);

        println!("Original media bytes: {original_size}");
        println!("Cache limit: {CACHE}");
        println!("Reserved bytes: {}", engine.reserved_bytes());
        println!("Retained bytes: {}", torrent.retained_bytes());
        println!("Cumulative bytes: {}", torrent.downloaded_bytes());
        println!("WebRTC delivery elapsed: {:?}", started.elapsed());

        bridge.shutdown().await.unwrap();

        Arc::try_unwrap(torrent).ok().unwrap().shutdown().await;

        assert_eq!(engine.reserved_bytes(), 0);

        seed.stop().await;

        assert_eq!(
            tokio::fs::metadata(&original).await.unwrap().len(),
            original_size
        );

        println!("Progressive WebRTC cleanup: verified");
    })
    .await
    .expect("progressive WebRTC E2E deadline");
}
