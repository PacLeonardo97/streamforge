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
const MAX_CUSTOM_PROVIDERS: usize = 64;

/// Ergonomic backend configuration. Unconfigured backends return explicit errors.
#[derive(Default)]
pub struct Builder {
    #[cfg(feature = "http")]
    http: Option<http::HttpProvider>,
    #[cfg(feature = "ffmpeg")]
    ffmpeg: Option<ffmpeg::Ffmpeg>,
    #[cfg(feature = "ffmpeg-native")]
    ffmpeg_native: Option<ffmpeg::native::NativeFfmpeg>,
    #[cfg(feature = "torrent")]
    torrent: Option<torrent::Engine>,
    custom_providers: std::collections::BTreeMap<String, std::sync::Arc<dyn SourceProvider>>,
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
    /// Configure the optional in-process native FFmpeg backend (`libav*` bindings).
    #[cfg(feature = "ffmpeg-native")]
    pub fn ffmpeg_native(mut self, config: ffmpeg::native::NativeConfig) -> Result<Self> {
        self.ffmpeg_native = Some(ffmpeg::native::NativeFfmpeg::new(config)?);
        Ok(self)
    }
    /// Configure the shared torrent resource pool.
    #[cfg(feature = "torrent")]
    pub fn torrent(mut self, config: torrent::Config) -> Result<Self> {
        self.torrent = Some(torrent::Engine::new(config)?);
        Ok(self)
    }
    /// Register a custom [`SourceProvider`] for a validated lowercase scheme.
    ///
    /// Built-in schemes (`file`, `http`, `https`, `magnet`) cannot be overridden,
    /// duplicate schemes are rejected explicitly, and at most 64 custom providers
    /// may be registered.
    pub fn register_provider(
        mut self,
        scheme: impl AsRef<str>,
        provider: std::sync::Arc<dyn SourceProvider>,
    ) -> Result<Self> {
        let normalized = Source::validate_custom_scheme(scheme.as_ref())?;
        if self.custom_providers.contains_key(&normalized) {
            return Err(Error::Invalid(format!(
                "duplicate custom source provider for scheme '{normalized}'"
            )));
        }
        if self.custom_providers.len() >= MAX_CUSTOM_PROVIDERS {
            return Err(Error::Exhausted("custom source providers"));
        }
        self.custom_providers.insert(normalized, provider);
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
    /// Return registered custom source provider schemes in deterministic sorted order.
    pub fn custom_provider_schemes(&self) -> Vec<&str> {
        self.config
            .custom_providers
            .keys()
            .map(String::as_str)
            .collect()
    }
    /// Open a local file, configured HTTP(S) source, or registered custom source.
    /// Torrent sources require explicit metadata/file selection through the torrent backend.
    /// Built-in sources never fall back to custom providers.
    pub async fn open(&self, source: &Source, cancel: &CancellationToken) -> Result<OpenedSource> {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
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
            Source::Custom { scheme, .. } => {
                let normalized = Source::validate_custom_scheme(scheme)?;
                let provider =
                    self.config
                        .custom_providers
                        .get(&normalized)
                        .ok_or(Error::Unsupported(
                            "no custom provider registered for source scheme",
                        ))?;
                provider.open(source, cancel).await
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
    /// Configured in-process native FFmpeg backend. Returns an explicit error when absent.
    #[cfg(feature = "ffmpeg-native")]
    pub fn native_media(&self) -> Result<&ffmpeg::native::NativeFfmpeg> {
        self.config.ffmpeg_native.as_ref().ok_or(Error::Unsupported(
            "native FFmpeg backend is not configured",
        ))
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
