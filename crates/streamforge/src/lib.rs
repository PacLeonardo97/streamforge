//! StreamForge facade. Optional backends compile only when their feature is enabled.
//!
//! ```no_run
//! use streamforge::{CancellationToken, Source, StreamForge};
//! # async fn example() -> streamforge::Result<()> {
//! let toolkit = StreamForge::builder().build();
//! let cancel = CancellationToken::new();
//! let opened = toolkit.open(&Source::Local("input.webm".into()), &cancel).await?;
//! assert!(opened.capabilities.seekable);
//! # Ok(())
//! # }
//! ```
pub use streamforge_core::*;
/// FFmpeg process and probe backend.
#[cfg(feature = "ffmpeg")]
pub use streamforge_ffmpeg as ffmpeg;
/// RTP validation, continuity and pacing backend.
#[cfg(feature = "rtp")]
pub use streamforge_rtp as rtp;
/// Torrent discovery and streaming backend.
#[cfg(feature = "torrent")]
pub use streamforge_torrent as torrent;
/// Generic WebRTC publisher backend.
#[cfg(feature = "webrtc")]
pub use streamforge_webrtc as webrtc;
/// Ergonomic backend configuration. Unconfigured backends return explicit errors.
#[derive(Default)]
pub struct Builder {
    #[cfg(feature = "http")]
    http: Option<http::HttpProvider>,
    #[cfg(feature = "ffmpeg")]
    ffmpeg: Option<ffmpeg::Ffmpeg>,
    #[cfg(feature = "torrent")]
    torrent: Option<torrent::Engine>,
}
impl Builder {
    /// Configure an allowlisted HTTP(S) provider. Errors report invalid limits or TLS setup.
    #[cfg(feature = "http")]
    pub fn http(mut self, config: http::Config) -> Result<Self> {
        self.http = Some(http::HttpProvider::new(config)?);
        Ok(self)
    }
    /// Configure the shared FFmpeg process pool.
    #[cfg(feature = "ffmpeg")]
    pub fn ffmpeg(mut self, config: ffmpeg::Config) -> Result<Self> {
        self.ffmpeg = Some(ffmpeg::Ffmpeg::new(config)?);
        Ok(self)
    }
    /// Configure the shared torrent resource pool.
    #[cfg(feature = "torrent")]
    pub fn torrent(mut self, config: torrent::Config) -> Result<Self> {
        self.torrent = Some(torrent::Engine::new(config)?);
        Ok(self)
    }
    /// Finish configuration without network activity or starting processes.
    pub fn build(self) -> StreamForge {
        StreamForge { config: self }
    }
}
/// Entry point with explicitly configured optional backends.
#[derive(Default)]
pub struct StreamForge {
    config: Builder,
}
impl StreamForge {
    /// Begin backend configuration.
    pub fn builder() -> Builder {
        Builder::default()
    }
    /// Open a local file or configured HTTP(S) source. Torrent sources require
    /// explicit metadata/file selection through the torrent backend.
    pub async fn open(&self, source: &Source, cancel: &CancellationToken) -> Result<OpenedSource> {
        let _ = &self.config;
        match source {
            Source::Local(_) => LocalProvider.open(source, cancel).await,
            #[cfg(feature = "http")]
            Source::Http(_) => {
                self.config
                    .http
                    .as_ref()
                    .ok_or(Error::Unsupported("HTTP provider is not configured"))?
                    .open(source, cancel)
                    .await
            }
            _ => Err(Error::Unsupported(
                "source requires an explicitly configured provider",
            )),
        }
    }
    /// Configured process pool. Returns an explicit error when absent.
    #[cfg(feature = "ffmpeg")]
    pub fn media(&self) -> Result<&ffmpeg::Ffmpeg> {
        self.config
            .ffmpeg
            .as_ref()
            .ok_or(Error::Unsupported("FFmpeg is not configured"))
    }
    /// Configured torrent pool. File selection remains explicit.
    #[cfg(feature = "torrent")]
    pub fn torrents(&self) -> Result<&torrent::Engine> {
        self.config
            .torrent
            .as_ref()
            .ok_or(Error::Unsupported("torrent engine is not configured"))
    }
    /// Probe a local regular file with the configured process pool.
    #[cfg(feature = "ffmpeg")]
    pub async fn probe(
        &self,
        path: &std::path::Path,
        cancel: &CancellationToken,
    ) -> Result<Metadata> {
        self.media()?.probe(path, cancel).await
    }
}
