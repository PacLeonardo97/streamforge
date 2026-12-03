//! Serve one selected file from bounded torrent RAM storage on loopback.
use std::{sync::Arc, time::Duration};
use streamforge_rs::{
    CancellationToken,
    torrent::{
        Config, Engine,
        http::{Bridge, Config as HttpConfig, TorrentFile},
    },
};
use tokio::io::AsyncReadExt;
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    if args.len() != 5 {
        return Err("usage: torrent-to-http TORRENT_FILE PEER_IP:PORT FILE_INDEX SECONDS".into());
    }
    let mut bytes = Vec::new();
    tokio::fs::File::open(&args[1])
        .await?
        .take(1024 * 1024 + 1)
        .read_to_end(&mut bytes)
        .await?;
    let engine = Engine::new(Config::default())?;
    let torrent = Arc::new(
        engine
            .open_bytes(bytes, vec![args[2].parse()?], &CancellationToken::new())
            .await?,
    );
    let source = Arc::new(TorrentFile::new(torrent.clone(), args[3].parse()?)?);
    let bridge = Bridge::start(source, HttpConfig::default()).await?;
    println!("{}", bridge.url());
    tokio::time::sleep(Duration::from_secs(args[4].parse()?)).await;
    bridge.shutdown().await?;
    Arc::try_unwrap(torrent)
        .map_err(|_| "torrent still referenced")?
        .shutdown()
        .await;
    Ok(())
}
