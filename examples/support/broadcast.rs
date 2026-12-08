use streamforge_rs::{
    CancellationToken,
    ffmpeg::{Config, Ffmpeg, rtp_output::Config as OutputConfig},
    webrtc::{Config as PeerConfig, Publisher, pipeline},
};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
pub async fn broadcast(
    input: pipeline::Input<'_>,
    viewers: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    streamforge_rs::webrtc::install_ring_crypto_provider()?;
    let publisher = Publisher::new(PeerConfig::default())?;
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
    let config = pipeline::Config {
        output: OutputConfig {
            video_bitrate: 500000,
            realtime: true,
            ..OutputConfig::default()
        },
        ..pipeline::Config::default()
    };

    let cancel = CancellationToken::new();
    let media = Ffmpeg::new(Config::default())?;

    let result = pipeline::run(&media, &publisher, input, &config, &cancel).await;

    cancel.cancel();

    let shutdown = publisher.shutdown().await;

    let stats = result?;
    shutdown?;

    eprintln!("Pipeline completed: {stats:?}");

    Ok(())
}
