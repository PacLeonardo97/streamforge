//! Owned RTP output destinations for FFmpeg media encoding.

use super::{Ffmpeg, RtpEncode, RtpTarget};
use crate::{
    CancellationToken, Error, Result,
    rtp::transport::{ResourceObserver, SocketPair},
};
use std::{path::Path, time::Duration};

/// Encoding parameters independent of transport allocation.
#[derive(Debug, Clone)]
pub struct Config {
    /// Enable VP8 video output.
    pub video: bool,
    /// Enable Opus audio output.
    pub audio: bool,
    /// Optional starting position.
    pub seek: Option<Duration>,
    /// Optional output duration.
    pub duration: Option<Duration>,
    /// Optional audio gain.
    pub volume: Option<f32>,
    /// Encoder thread count.
    pub threads: u16,
    /// Video bitrate in bits per second.
    pub video_bitrate: u32,
    /// Read input at its native playback rate.
    pub realtime: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            video: true,
            audio: true,
            seek: None,
            duration: None,
            volume: None,
            threads: 1,
            video_bitrate: 500_000,
            realtime: true,
        }
    }
}

/// Owns the RTP and RTCP sockets for enabled media tracks.
///
/// Reservations remain active for the lifetime of this output.
pub struct RtpOutput {
    video: Option<SocketPair>,
    audio: Option<SocketPair>,
    options: RtpEncode,
    resources: ResourceObserver,
}

impl RtpOutput {
    /// Reserve independent loopback destinations for enabled tracks.
    pub async fn bind(config: Config) -> Result<Self> {
        Self::bind_observed(config, ResourceObserver::new()).await
    }

    /// Reserve enabled tracks in a shared socket ownership observation scope.
    /// Reports actual successful binds and releases, not process-wide socket use.
    /// Returns configuration, allocation or I/O errors without retaining sockets.
    pub async fn bind_observed(config: Config, resources: ResourceObserver) -> Result<Self> {
        if !config.video && !config.audio {
            return Err(Error::Invalid(
                "at least one RTP output track is required".into(),
            ));
        }

        let video = if config.video {
            Some(SocketPair::bind_observed(resources.clone()).await?)
        } else {
            None
        };

        let audio = if config.audio {
            Some(SocketPair::bind_observed(resources.clone()).await?)
        } else {
            None
        };

        let video_target = video
            .as_ref()
            .map(|pair| {
                Ok::<_, Error>(RtpTarget {
                    address: pair.rtp_addr()?,
                    payload_type: 96,
                })
            })
            .transpose()?;

        let audio_target = audio
            .as_ref()
            .map(|pair| {
                Ok::<_, Error>(RtpTarget {
                    address: pair.rtp_addr()?,
                    payload_type: 111,
                })
            })
            .transpose()?;

        let options = RtpEncode {
            video: video_target,
            audio: audio_target,
            seek: config.seek,
            duration: config.duration,
            volume: config.volume,
            threads: config.threads,
            video_bitrate: config.video_bitrate,
            realtime: config.realtime,
        };

        Ok(Self {
            video,
            audio,
            options,
            resources,
        })
    }

    /// Clone the shared ownership observation scope for both media tracks.
    pub fn resources(&self) -> ResourceObserver {
        self.resources.clone()
    }

    /// Borrow the reserved video transport, if enabled.
    pub fn video(&self) -> Option<&SocketPair> {
        self.video.as_ref()
    }

    /// Borrow the reserved audio transport, if enabled.
    pub fn audio(&self) -> Option<&SocketPair> {
        self.audio.as_ref()
    }

    /// Borrow the resolved encoder configuration.
    pub fn options(&self) -> &RtpEncode {
        &self.options
    }

    /// Encode a consumer-owned local media file.
    pub async fn encode(
        &self,
        ffmpeg: &Ffmpeg,
        input: &Path,
        cancel: &CancellationToken,
    ) -> Result<()> {
        ffmpeg.rtp(input, &self.options, cancel).await
    }

    /// Encode media through an owned torrent Range bridge.
    #[cfg(feature = "torrent")]
    pub async fn encode_bridge(
        &self,
        ffmpeg: &Ffmpeg,
        bridge: &crate::torrent::http::Bridge,
        cancel: &CancellationToken,
    ) -> Result<()> {
        ffmpeg.rtp_bridge(bridge, &self.options, cancel).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reserves_both_tracks_without_port_overlap() {
        let output = RtpOutput::bind(Config::default()).await.unwrap();

        let video = output.video().unwrap();
        let audio = output.audio().unwrap();

        let addresses = [
            video.rtp_addr().unwrap(),
            video.rtcp_addr().unwrap(),
            audio.rtp_addr().unwrap(),
            audio.rtcp_addr().unwrap(),
        ];

        for (index, address) in addresses.iter().enumerate() {
            assert!(!addresses[..index].contains(address));
        }

        assert_eq!(output.options().video.as_ref().unwrap().payload_type, 96);

        assert_eq!(output.options().audio.as_ref().unwrap().payload_type, 111);
    }

    #[tokio::test]
    async fn supports_audio_only() {
        let output = RtpOutput::bind(Config {
            video: false,
            ..Config::default()
        })
        .await
        .unwrap();

        assert!(output.video().is_none());
        assert!(output.audio().is_some());
        assert!(output.options().video.is_none());
    }

    #[tokio::test]
    async fn supports_video_only() {
        let output = RtpOutput::bind(Config {
            audio: false,
            ..Config::default()
        })
        .await
        .unwrap();

        assert!(output.video().is_some());
        assert!(output.audio().is_none());
        assert!(output.options().audio.is_none());
    }

    #[tokio::test]
    async fn rejects_empty_output() {
        let result = RtpOutput::bind(Config {
            video: false,
            audio: false,
            ..Config::default()
        })
        .await;

        assert!(matches!(result, Err(Error::Invalid(_))));
    }

    #[tokio::test]
    async fn preserves_encoding_parameters() {
        let output = RtpOutput::bind(Config {
            seek: Some(Duration::from_secs(5)),
            duration: Some(Duration::from_secs(10)),
            volume: Some(0.5),
            threads: 2,
            video_bitrate: 750_000,
            realtime: false,
            ..Config::default()
        })
        .await
        .unwrap();

        let options = output.options();

        assert_eq!(options.seek, Some(Duration::from_secs(5)));
        assert_eq!(options.duration, Some(Duration::from_secs(10)));
        assert_eq!(options.volume, Some(0.5));
        assert_eq!(options.threads, 2);
        assert_eq!(options.video_bitrate, 750_000);
        assert!(!options.realtime);
    }

    #[tokio::test]
    async fn dropping_output_releases_all_ports() {
        let output = RtpOutput::bind(Config::default()).await.unwrap();

        let video = output.video().unwrap();
        let audio = output.audio().unwrap();

        let addresses = [
            video.rtp_addr().unwrap(),
            video.rtcp_addr().unwrap(),
            audio.rtp_addr().unwrap(),
            audio.rtcp_addr().unwrap(),
        ];

        drop(output);

        let mut sockets = Vec::new();

        for address in addresses {
            sockets.push(tokio::net::UdpSocket::bind(address).await.unwrap());
        }

        assert_eq!(sockets.len(), 4);
    }
}
