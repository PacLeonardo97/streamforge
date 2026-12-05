//! Supervised media encoding and RTP forwarding to WebRTC viewers.

use super::{Publisher, Track};
use crate::{
    CancellationToken, Error, Result,
    ffmpeg::{
        Ffmpeg,
        rtp_output::{Config as OutputConfig, RtpOutput},
    },
    rtp::{Codec, Continuity, Packet},
};
use std::{future::Future, path::Path, time::Duration};
use tokio::net::UdpSocket;

/// Media input accepted by the supervised pipeline.
#[derive(Clone, Copy)]
pub enum Input<'a> {
    /// Consumer-owned local media file.
    Local(&'a Path),
    /// Consumer-owned seekable loopback Range bridge.
    #[cfg(feature = "torrent")]
    Bridge(&'a crate::torrent::http::Bridge),
}

/// Encoding and RTP forwarding configuration.
#[derive(Debug, Clone)]
pub struct Config {
    /// FFmpeg encoding and enabled media tracks.
    pub output: OutputConfig,
    /// Video timestamp step used when initializing RTP continuity.
    pub video_timestamp_step: u32,
    /// Audio timestamp step used when initializing RTP continuity.
    pub audio_timestamp_step: u32,
    /// Bounded grace period for receiving final UDP packets.
    pub drain_timeout: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            output: OutputConfig::default(),
            video_timestamp_step: 3000,
            audio_timestamp_step: 960,
            drain_timeout: Duration::from_millis(100),
        }
    }
}

/// Successfully forwarded RTP packet counts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    /// Video packets accepted by the publisher.
    pub video_packets: u64,
    /// Audio packets accepted by the publisher.
    pub audio_packets: u64,
}

impl Config {
    fn validate(&self) -> Result<()> {
        if !self.output.video && !self.output.audio {
            return Err(Error::Invalid(
                "pipeline requires at least one track".into(),
            ));
        }

        if (self.output.video && self.video_timestamp_step == 0)
            || (self.output.audio && self.audio_timestamp_step == 0)
        {
            return Err(Error::Invalid(
                "RTP timestamp steps must be positive".into(),
            ));
        }

        if self.drain_timeout > Duration::from_secs(5) {
            return Err(Error::Invalid(
                "RTP drain timeout exceeds five seconds".into(),
            ));
        }

        Ok(())
    }
}

/// Run one encoding segment and forward its RTP packets.
///
/// The publisher and source remain owned by the consumer.
/// Cancellation is propagated to the encoder before returning.
/// Each invocation reserves independent transport sockets.
/// This operation does not negotiate or close WebRTC viewers.
pub async fn run(
    ffmpeg: &Ffmpeg,
    publisher: &Publisher,
    input: Input<'_>,
    config: &Config,
    cancel: &CancellationToken,
) -> Result<Stats> {
    config.validate()?;

    if cancel.is_cancelled() {
        return Err(Error::Cancelled);
    }

    let output = RtpOutput::bind(config.output.clone()).await?;
    let encode_cancel = cancel.child_token();
    let forward_cancel = CancellationToken::new();

    let video = forward(
        output.video().map(|pair| pair.rtp()),
        publisher,
        Track::Video,
        Codec::Vp8,
        config.video_timestamp_step,
        96,
        &forward_cancel,
    );

    let audio = forward(
        output.audio().map(|pair| pair.rtp()),
        publisher,
        Track::Audio,
        Codec::Opus,
        config.audio_timestamp_step,
        111,
        &forward_cancel,
    );

    let forwarding = async {
        let (video_packets, audio_packets) = tokio::try_join!(video, audio)?;

        Ok(Stats {
            video_packets,
            audio_packets,
        })
    };

    let encoding = async {
        match input {
            Input::Local(path) => output.encode(ffmpeg, path, &encode_cancel).await,
            #[cfg(feature = "torrent")]
            Input::Bridge(bridge) => output.encode_bridge(ffmpeg, bridge, &encode_cancel).await,
        }
    };

    supervise(
        encoding,
        forwarding,
        &encode_cancel,
        &forward_cancel,
        cancel,
        config.drain_timeout,
    )
    .await
}

async fn supervise(
    encoding: impl Future<Output = Result<()>>,
    forwarding: impl Future<Output = Result<Stats>>,
    encode_cancel: &CancellationToken,
    forward_cancel: &CancellationToken,
    cancel: &CancellationToken,
    drain_timeout: Duration,
) -> Result<Stats> {
    tokio::pin!(encoding);
    tokio::pin!(forwarding);

    tokio::select! {
        biased;

        () = cancel.cancelled() => {
            encode_cancel.cancel();
            forward_cancel.cancel();

            let _ = tokio::join!(
                &mut encoding,
                &mut forwarding
            );

            Err(Error::Cancelled)
        }

        result = &mut forwarding => {
            encode_cancel.cancel();
            let _ = encoding.await;

            match result {
                Err(error) => Err(error),
                Ok(_) => Err(Error::Provider(
                    "RTP forwarding ended before encoding".into(),
                )),
            }
        }

        result = &mut encoding => {
            if let Err(error) = result {
                forward_cancel.cancel();
                let _ = forwarding.await;
                return Err(error);
            }

            tokio::select! {
                biased;

                () = cancel.cancelled() => {
                    forward_cancel.cancel();
                    let _ = forwarding.await;
                    Err(Error::Cancelled)
                }

                result = &mut forwarding => result,

                () = tokio::time::sleep(drain_timeout) => {
                    forward_cancel.cancel();
                    forwarding.await
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn forward(
    socket: Option<&UdpSocket>,
    publisher: &Publisher,
    track: Track,
    codec: Codec,
    timestamp_step: u32,
    payload_type: u8,
    cancel: &CancellationToken,
) -> Result<u64> {
    let Some(socket) = socket else {
        cancel.cancelled().await;
        return Ok(0);
    };

    let mut continuity = Continuity::new(codec, timestamp_step)?;
    let mut bytes = [0_u8; 1501];
    let mut packets = 0_u64;

    loop {
        let count = tokio::select! {
            biased;
            () = cancel.cancelled() => return Ok(packets),
            result = socket.recv(&mut bytes) => result?,
        };

        if count > 1500 {
            return Err(Error::Invalid("RTP datagram exceeds pipeline limit".into()));
        }

        Packet::parse(&bytes[..count])?;

        if bytes[1] & 0x7f != payload_type {
            return Err(Error::Invalid("unexpected RTP payload type".into()));
        }

        continuity.rewrite(&mut bytes[..count])?;

        tokio::select! {
            biased;
            () = cancel.cancelled() => return Ok(packets),
            result = publisher.send(track, &bytes[..count]) => {
                result?;
            }
        }

        packets = packets
            .checked_add(1)
            .ok_or(Error::Exhausted("RTP packet counter"))?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_empty_pipeline() {
        let config = Config {
            output: OutputConfig {
                video: false,
                audio: false,
                ..OutputConfig::default()
            },
            ..Config::default()
        };

        assert!(matches!(config.validate(), Err(Error::Invalid(_))));
    }

    #[test]
    fn rejects_zero_timestamp_step() {
        let config = Config {
            video_timestamp_step: 0,
            ..Config::default()
        };

        assert!(matches!(config.validate(), Err(Error::Invalid(_))));
    }

    #[test]
    fn rejects_excessive_drain_timeout() {
        let config = Config {
            drain_timeout: Duration::from_secs(6),
            ..Config::default()
        };

        assert!(matches!(config.validate(), Err(Error::Invalid(_))));
    }

    #[tokio::test]
    async fn successful_encoding_drains_forwarder() {
        let cancel = CancellationToken::new();
        let encoder = cancel.child_token();
        let forwarder = CancellationToken::new();

        let stats = supervise(
            async { Ok(()) },
            async {
                forwarder.cancelled().await;
                Ok(Stats {
                    video_packets: 10,
                    audio_packets: 20,
                })
            },
            &encoder,
            &forwarder,
            &cancel,
            Duration::from_millis(1),
        )
        .await
        .unwrap();

        assert_eq!(stats.video_packets, 10);
        assert_eq!(stats.audio_packets, 20);
        assert!(forwarder.is_cancelled());
    }

    #[tokio::test]
    async fn forwarding_failure_cancels_encoder() {
        let cancel = CancellationToken::new();
        let encoder = cancel.child_token();
        let forwarder = CancellationToken::new();

        let result = supervise(
            async {
                encoder.cancelled().await;
                Err(Error::Cancelled)
            },
            async { Err(Error::Invalid("invalid RTP".into())) },
            &encoder,
            &forwarder,
            &cancel,
            Duration::ZERO,
        )
        .await;

        assert!(matches!(result, Err(Error::Invalid(_))));
        assert!(encoder.is_cancelled());
    }

    #[tokio::test]
    async fn encoder_failure_stops_forwarding() {
        let cancel = CancellationToken::new();
        let encoder = cancel.child_token();
        let forwarder = CancellationToken::new();

        let result = supervise(
            async { Err(Error::Provider("encoder failed".into())) },
            async {
                forwarder.cancelled().await;
                Ok(Stats::default())
            },
            &encoder,
            &forwarder,
            &cancel,
            Duration::ZERO,
        )
        .await;

        assert!(matches!(result, Err(Error::Provider(_))));
        assert!(forwarder.is_cancelled());
    }

    #[tokio::test]
    async fn cancellation_joins_both_operations() {
        let cancel = CancellationToken::new();
        let encoder = cancel.child_token();
        let forwarder = CancellationToken::new();

        cancel.cancel();

        let result = supervise(
            async {
                encoder.cancelled().await;
                Err(Error::Cancelled)
            },
            async {
                forwarder.cancelled().await;
                Ok(Stats::default())
            },
            &encoder,
            &forwarder,
            &cancel,
            Duration::ZERO,
        )
        .await;

        assert!(matches!(result, Err(Error::Cancelled)));
        assert!(encoder.is_cancelled());
        assert!(forwarder.is_cancelled());
    }
}
