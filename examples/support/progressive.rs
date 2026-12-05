use std::sync::Arc;

use streamforge_rs::{
    CancellationToken,
    torrent::{
        Config, Engine, ProgressiveConfig, Torrent,
        http::{Bridge, Config as HttpConfig, TorrentFile},
    },
};

use tokio::io::AsyncReadExt;

pub struct ProgressiveInput {
    engine: Engine,
    torrent: Arc<Torrent>,
    bridge: Bridge,
}

impl ProgressiveInput {
    pub async fn open(
        args: &[String],
        cancel: &CancellationToken,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        if args.len() < 4 {
            return Err("expected TORRENT_FILE PEER_IP:PORT FILE_INDEX".into());
        }

        let peer = args[2].parse()?;
        let index = args[3].parse()?;

        let config = Config::default();

        let mut bytes = Vec::new();

        tokio::fs::File::open(&args[1])
            .await?
            .take(1024 * 1024 + 1)
            .read_to_end(&mut bytes)
            .await?;

        if bytes.len() > 1024 * 1024 {
            return Err("torrent metadata exceeds byte limit".into());
        }

        let engine = Engine::new_progressive(config, ProgressiveConfig::default())?;

        let torrent = Arc::new(engine.open_bytes(bytes, vec![peer], cancel).await?);

        let bridge_result = async {
            let source = Arc::new(TorrentFile::new(torrent.clone(), index)?);

            Bridge::start(source, HttpConfig::default()).await
        }
        .await;

        let bridge = match bridge_result {
            Ok(bridge) => bridge,
            Err(error) => {
                Arc::try_unwrap(torrent)
                    .map_err(|_| "torrent still referenced")?
                    .shutdown()
                    .await;

                return Err(error.into());
            }
        };

        Ok(Self {
            engine,
            torrent,
            bridge,
        })
    }

    pub fn bridge(&self) -> &Bridge {
        &self.bridge
    }

    pub async fn shutdown(self) -> Result<(), Box<dyn std::error::Error>> {
        let Self {
            engine,
            torrent,
            bridge,
        } = self;

        let bridge_result = bridge.shutdown().await;

        Arc::try_unwrap(torrent)
            .map_err(|_| "torrent still referenced")?
            .shutdown()
            .await;

        if engine.reserved_bytes() != 0 {
            return Err("torrent storage was not fully released".into());
        }

        bridge_result?;

        eprintln!("Progressive torrent resources released");

        Ok(())
    }
}
