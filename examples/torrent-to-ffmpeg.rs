//! Probe and stream decoded PCM directly from a progressive torrent.

#[path = "support/progressive.rs"]
mod progressive;

use streamforge_rs::{
    CancellationToken,
    ffmpeg::{Config, Ffmpeg, PcmStreamConfig},
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();

    if args.len() != 4 {
        return Err("usage: torrent-to-ffmpeg TORRENT_FILE PEER_IP:PORT FILE_INDEX".into());
    }

    let cancel = CancellationToken::new();
    let media = Ffmpeg::new(Config::default())?;

    let input = progressive::ProgressiveInput::open(&args, &cancel).await?;

    let result = async {
        let metadata = media.probe_bridge(input.bridge(), &cancel).await?;

        eprintln!("{metadata:?}");

        let mut sink = tokio::io::stdout();

        let stats = media
            .pcm_stream_bridge(
                input.bridge(),
                PcmStreamConfig::default(),
                &mut sink,
                &cancel,
            )
            .await?;

        eprintln!("PCM stream completed: {stats:?}");

        Ok::<_, streamforge_rs::Error>(())
    }
    .await;

    cancel.cancel();

    let shutdown = input.shutdown().await;

    result?;
    shutdown?;

    Ok(())
}
