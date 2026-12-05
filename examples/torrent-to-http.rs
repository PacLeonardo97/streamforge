//! Serve a selected torrent file through a bounded progressive cache.

#[path = "support/progressive.rs"]
mod progressive;

use std::time::Duration;
use streamforge_rs::CancellationToken;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();

    if args.len() != 5 {
        return Err("usage: torrent-to-http TORRENT_FILE PEER_IP:PORT FILE_INDEX SECONDS".into());
    }

    let duration = Duration::from_secs(args[4].parse()?);

    let cancel = CancellationToken::new();

    let input = progressive::ProgressiveInput::open(&args, &cancel).await?;

    println!("{}", input.bridge().url());

    tokio::time::sleep(duration).await;

    cancel.cancel();

    input.shutdown().await?;

    Ok(())
}
