//! Download a selected local-seeded torrent file, then probe and transcode it.
#[path = "support/download.rs"]
mod download;
use streamforge_rs::{
    CancellationToken,
    ffmpeg::{AudioCodec, Config, Container, Encode, Ffmpeg, VideoCodec},
};
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    if args.len() != 6 {
        return Err("usage: torrent-to-ffmpeg TORRENT_FILE PEER_IP:PORT FILE_INDEX NEW_LOCAL_FILE NEW_WEBM_FILE".into());
    }
    let input = download::download(&args).await?;
    let media = Ffmpeg::new(Config::default())?;
    let cancel = CancellationToken::new();
    let metadata = media.probe(&input, &cancel).await?;
    println!("{metadata:?}");
    media
        .convert(
            &input,
            std::path::Path::new(&args[5]),
            &Encode {
                video: VideoCodec::Vp8,
                audio: AudioCodec::Opus,
                container: Container::Webm,
                seek: None,
                duration: None,
                threads: Some(1),
                video_bitrate: Some(500000),
                volume: None,
            },
            &cancel,
        )
        .await?;
    Ok(())
}
