//! StreamForge facade. Optional backends compile only when their feature is enabled.
//!
//! ```no_run
//! use streamforge_rs::{CancellationToken, Source, StreamForge};
//! # async fn example() -> streamforge_rs::Result<()> {
//! let toolkit = StreamForge::builder().build();
//! let cancel = CancellationToken::new();
//! let opened = toolkit.open(&Source::Local("input.webm".into()), &cancel).await?;
//! assert!(opened.capabilities.seekable);
//! # Ok(())
//! # }
//! ```
/// Shared contracts, resource budgets and session ownership.
pub mod core;
pub use core::*;
/// External FFmpeg/FFprobe process backend.
#[cfg(feature = "ffmpeg")]
pub mod ffmpeg;
/// HTTP(S) source provider with explicit network policy.
#[cfg(feature = "http")]
pub mod http;
/// RTP parsing, continuity and pacing.
#[cfg(feature = "rtp")]
pub mod rtp;
/// Torrent discovery, readers and loopback Range bridge.
#[cfg(feature = "torrent")]
pub mod torrent;
/// Generic bounded WebRTC publisher.
#[cfg(feature = "webrtc")]
pub mod webrtc;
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
