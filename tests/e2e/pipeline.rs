//! Generated legal media -> local seed -> RAM reader -> HTTP -> FFprobe/FFmpeg -> RTP -> local WebRTC.
//! HTTP materializes to an owned local file before FFmpeg; progressive HTTP decoding
//! is deliberately not claimed by this implementation.
use librqbit::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, ListenerOptions, Session, SessionOptions,
    create_torrent, spawn_utils::BlockingSpawner,
};
use std::{sync::Arc, time::Duration};
use streamforge_rs::{
    CancellationToken, Reader, Source, SourceProvider,
    ffmpeg::{Config as MediaConfig, Ffmpeg, RtpEncode, RtpTarget},
    http::{Config as SourceConfig, HttpProvider},
    rtp::{Codec, Continuity, Packet},
    torrent::{
        Config as TorrentConfig, Engine,
        http::{Bridge, Config as BridgeConfig, TorrentFile},
    },
    webrtc::{Config as PeerConfig, Publisher, Track},
};
use webrtc_backend::{
    api::{APIBuilder, media_engine::MediaEngine},
    peer_connection::{
        configuration::RTCConfiguration, peer_connection_state::RTCPeerConnectionState,
        sdp::session_description::RTCSessionDescription,
    },
};
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn generated_media_reaches_local_receiver_and_shuts_down() {
    streamforge_rs::webrtc::install_ring_crypto_provider().unwrap();
    tokio::time::timeout(Duration::from_secs(40),async{
        let seed_dir=tempfile::tempdir().unwrap();let decoded_dir=tempfile::tempdir().unwrap();let original=seed_dir.path().join("generated.webm");
        let output=tokio::process::Command::new("ffmpeg").args(["-v","error","-nostdin","-f","lavfi","-i","testsrc2=size=64x48:rate=10","-f","lavfi","-i","sine=frequency=440:sample_rate=48000","-t","0.5","-c:v","libvpx","-c:a","libopus","-f","webm"]).arg(&original).output().await.expect("real FFmpeg required");assert!(output.status.success(),"{}",String::from_utf8_lossy(&output.stderr));
        let metadata=create_torrent(&original,CreateTorrentOptions{piece_length:Some(16384),..Default::default()},&BlockingSpawner::new(1)).await.unwrap().as_bytes().unwrap();
        let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();let seed_address=listener.local_addr().unwrap();drop(listener);
        let seed=Session::new_with_opts(seed_dir.path().to_owned(),SessionOptions{dht:None,disable_trackers:true,disable_local_service_discovery:true,disable_upload:false,listen:Some(ListenerOptions{listen_addr:seed_address,ipv4_only:true,..Default::default()}),..Default::default()}).await.unwrap();
        let seeded=seed.add_torrent(AddTorrent::from_bytes(metadata.clone()),Some(AddTorrentOptions{overwrite:true,..Default::default()})).await.unwrap().into_handle().unwrap();seeded.wait_until_initialized().await.unwrap();
        let cancel=CancellationToken::new();let engine=Engine::new(TorrentConfig::default()).unwrap();let torrent=Arc::new(engine.open_bytes(metadata.to_vec(),vec![seed_address],&cancel).await.unwrap());
        let bridge=Bridge::start(Arc::new(TorrentFile::new(torrent.clone(),0).unwrap()),BridgeConfig::default()).await.unwrap();let url: url::Url=bridge.url().parse().unwrap();let address=std::net::SocketAddr::new(url.host_str().unwrap().parse().unwrap(),url.port().unwrap());
        let http=HttpProvider::new(SourceConfig{allowed:vec![address],connections:1,response_bytes:1024*1024,timeout:Duration::from_secs(10),dns_addresses:4}).unwrap();let opened=http.open(&Source::Http(url),&cancel).await.unwrap();let Reader::Sequential(mut reader)=opened.reader else{panic!("HTTP source is sequential")};let local=decoded_dir.path().join("received.webm");let mut file=tokio::fs::File::create(&local).await.unwrap();tokio::io::copy(&mut reader,&mut file).await.unwrap();drop(file);drop(reader);assert_eq!(tokio::fs::read(&local).await.unwrap(),tokio::fs::read(&original).await.unwrap());
        bridge.shutdown().await.unwrap();Arc::try_unwrap(torrent).ok().unwrap().shutdown().await;seed.stop().await;assert_eq!(engine.reserved_bytes(),0);
        let media=Ffmpeg::new(MediaConfig::default()).unwrap();let probed=media.probe(&local,&cancel).await.unwrap();assert_eq!(probed.tracks.len(),2);
        let publisher=Arc::new(Publisher::new(PeerConfig::default()).unwrap());let offer=publisher.offer(1).await.unwrap();let mut engine=MediaEngine::default();engine.register_default_codecs().unwrap();let receiver=APIBuilder::new().with_media_engine(engine).build().new_peer_connection(RTCConfiguration::default()).await.unwrap();
        let (connected,mut connection)=tokio::sync::mpsc::channel(1);receiver.on_peer_connection_state_change(Box::new(move|state|{let connected=connected.clone();Box::pin(async move{if state==RTCPeerConnectionState::Connected{let _=connected.try_send(());}})}));
        let (packets,mut received)=tokio::sync::mpsc::channel(2);receiver.on_track(Box::new(move|track,_,_|{let packets=packets.clone();Box::pin(async move{if let Ok((packet,_))=track.read_rtp().await{let _=packets.send((track.codec().capability.mime_type,packet.payload.len())).await;}})}));
        receiver.set_remote_description(RTCSessionDescription::offer(offer).unwrap()).await.unwrap();let mut gathered=receiver.gathering_complete_promise().await;let answer=receiver.create_answer(None).await.unwrap();receiver.set_local_description(answer).await.unwrap();let _=gathered.recv().await;publisher.answer(1,receiver.local_description().await.unwrap().sdp).await.unwrap();connection.recv().await.unwrap();
        let video=tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();let audio=tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();let policy=RtpEncode{video:Some(RtpTarget{address:video.local_addr().unwrap(),payload_type:96}),audio:Some(RtpTarget{address:audio.local_addr().unwrap(),payload_type:111}),seek:None,duration:None,volume:None,threads:1,video_bitrate:100000,realtime:true};
        let mut tasks=Vec::new();for (socket,kind,codec,step) in [(video,Track::Video,Codec::Vp8,9000),(audio,Track::Audio,Codec::Opus,960)]{let publisher=publisher.clone();let token=cancel.clone();tasks.push(tokio::spawn(async move{let mut continuity=Continuity::new(codec,step).unwrap();let mut bytes=[0;1500];loop{let n=tokio::select!{biased;()=token.cancelled()=>break,r=socket.recv(&mut bytes)=>r.unwrap()};assert!(Packet::parse(&bytes[..n]).is_ok());continuity.rewrite(&mut bytes[..n]).unwrap();publisher.send(kind,&bytes[..n]).await.unwrap();}}));}
        let (encoded,tracks)=tokio::join!(media.rtp(&local,&policy,&cancel),async{let a=received.recv().await.unwrap();let b=received.recv().await.unwrap();vec![a,b]});encoded.unwrap();assert!(tracks.iter().all(|(_,length)|*length>0));assert!(tracks.iter().any(|(mime,_)|mime=="video/VP8"));assert!(tracks.iter().any(|(mime,_)|mime=="audio/opus"));
        cancel.cancel();for task in tasks{task.await.unwrap();}publisher.shutdown().await.unwrap();receiver.close().await.unwrap();assert_eq!(publisher.viewers().await,0);
    }).await.expect("pipeline E2E deadline");
}
