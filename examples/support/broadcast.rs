#[path = "rtp_ports.rs"]
mod rtp_ports;

use std::{path::Path, sync::Arc};
use streamforge_rs::{
    CancellationToken,
    ffmpeg::{Config, Ffmpeg, RtpEncode, RtpTarget},
    rtp::{Codec, Continuity},
    webrtc::{Config as PeerConfig, Publisher, Track},
};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
pub async fn broadcast(input: &Path, viewers: u64) -> Result<(), Box<dyn std::error::Error>> {
    streamforge_rs::webrtc::install_ring_crypto_provider()?;
    let publisher = Arc::new(Publisher::new(PeerConfig::default())?);
    if viewers == 0 || viewers > 8 {
        return Err("viewer count must be in 1..=8".into());
    }
    let mut signaling_input = BufReader::new(tokio::io::stdin());
    for id in 0..viewers {
        let offer = publisher.offer(id).await?;
        println!("{}", serde_json::to_string(&offer)?);
        eprintln!(
            "Send the offer to a local receiver, then enter its SDP answer as one JSON string line."
        );
        let mut line = String::new();
        let count = (&mut signaling_input)
            .take(65537)
            .read_line(&mut line)
            .await?;
        if count == 0 {
            return Err("missing SDP answer".into());
        }
        if count > 65536 {
            return Err("SDP answer line exceeds byte limit".into());
        }
        publisher.answer(id, serde_json::from_str(&line)?).await?;
    }
    let (video, _video_rtcp) = rtp_ports::bind_rtp_pair().await?;
    let (audio, _audio_rtcp) = rtp_ports::bind_rtp_pair().await?;
    let options = RtpEncode {
        video: Some(RtpTarget {
            address: video.local_addr()?,
            payload_type: 96,
        }),
        audio: Some(RtpTarget {
            address: audio.local_addr()?,
            payload_type: 111,
        }),
        seek: None,
        duration: None,
        volume: None,
        threads: 1,
        video_bitrate: 500000,
        realtime: true,
    };
    let cancel = CancellationToken::new();
    let mut tasks = Vec::new();
    for (socket, track, codec, step) in [
        (video, Track::Video, Codec::Vp8, 3000),
        (audio, Track::Audio, Codec::Opus, 960),
    ] {
        let publisher = publisher.clone();
        let cancel = cancel.clone();
        tasks.push(tokio::spawn(async move{let mut continuity=Continuity::new(codec,step)?;let mut bytes=[0;1500];loop{let count=tokio::select!{biased;()=cancel.cancelled()=>break,count=socket.recv(&mut bytes)=>count?};continuity.rewrite(&mut bytes[..count])?;publisher.send(track,&bytes[..count]).await?;}Ok::<_,streamforge_rs::Error>(())}));
    }
    let result = Ffmpeg::new(Config::default())?
        .rtp(input, &options, &cancel)
        .await;
    cancel.cancel();
    for task in tasks {
        task.await??;
    }
    publisher.shutdown().await?;
    result?;
    Ok(())
}
