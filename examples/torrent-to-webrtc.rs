//! Broadcast a selected torrent file without downloading it in full.

#[path = "support/broadcast.rs"]
mod broadcast;

#[path = "support/progressive.rs"]
mod progressive;

use streamforge_rs::{CancellationToken, webrtc::pipeline::Input};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();

    if args.len() != 4 {
        return Err("usage: torrent-to-webrtc TORRENT_FILE PEER_IP:PORT FILE_INDEX".into());
    }

    let cancel = CancellationToken::new();

    let input = progressive::ProgressiveInput::open(&args, &cancel).await?;

    let result = broadcast::broadcast(Input::Bridge(input.bridge()), 1).await;

    cancel.cancel();

    let shutdown = input.shutdown().await;

    result?;
    shutdown?;

    Ok(())
}
