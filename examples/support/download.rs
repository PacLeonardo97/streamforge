use std::{path::PathBuf, sync::Arc};
use streamforge_rs::{
    CancellationToken, Reader,
    torrent::{Config, Engine},
};
use tokio::io::AsyncReadExt;
pub async fn download(args: &[String]) -> Result<PathBuf, Box<dyn std::error::Error>> {
    if args.len() < 5 {
        return Err("expected TORRENT_FILE PEER_IP:PORT FILE_INDEX NEW_LOCAL_FILE".into());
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
    let Reader::Seekable(mut reader) = torrent.open_reader(args[3].parse()?).await? else {
        return Err("torrent reader is not seekable".into());
    };
    let path = PathBuf::from(&args[4]);
    let mut output = tokio::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&path)
        .await?;
    tokio::io::copy(&mut reader, &mut output).await?;
    output.sync_all().await?;
    drop(output);
    drop(reader);
    Arc::try_unwrap(torrent)
        .map_err(|_| "torrent still referenced")?
        .shutdown()
        .await;
    Ok(path)
}
