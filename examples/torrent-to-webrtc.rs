//! Download into an explicitly selected new local file, then broadcast to one viewer.
#[path = "support/broadcast.rs"]
mod broadcast;
#[path = "support/download.rs"]
mod download;
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    if args.len() != 5 {
        return Err(
            "usage: torrent-to-webrtc TORRENT_FILE PEER_IP:PORT FILE_INDEX NEW_LOCAL_FILE".into(),
        );
    }
    let input = download::download(&args).await?;
    broadcast::broadcast(&input, 1).await
}
