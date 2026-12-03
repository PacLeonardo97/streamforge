//! Send VP8/Opus RTP to explicitly supplied socket destinations.
use streamforge_rs::{
    CancellationToken,
    ffmpeg::{Config, Ffmpeg, RtpEncode, RtpTarget},
};
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    if args.len() != 4 {
        return Err("usage: local-to-rtp FILE VIDEO_IP:PORT AUDIO_IP:PORT".into());
    }
    let media = Ffmpeg::new(Config::default())?;
    media
        .rtp(
            std::path::Path::new(&args[1]),
            &RtpEncode {
                video: Some(RtpTarget {
                    address: args[2].parse()?,
                    payload_type: 96,
                }),
                audio: Some(RtpTarget {
                    address: args[3].parse()?,
                    payload_type: 111,
                }),
                seek: None,
                duration: None,
                volume: None,
                threads: 1,
                video_bitrate: 500000,
                realtime: true,
            },
            &CancellationToken::new(),
        )
        .await?;
    Ok(())
}
