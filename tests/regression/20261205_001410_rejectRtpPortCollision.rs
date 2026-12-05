//! Regression: Windows CI received RTCP payload 72 instead of Opus 111.
//! Adjacent RTP destinations must not overlap their RTCP ports.

use streamforge_rs::core::{CancellationToken, Error};
use streamforge_rs::ffmpeg::{Config, Ffmpeg, RtpEncode, RtpTarget};

#[tokio::test]
async fn rejects_overlapping_rtp_and_rtcp_destinations() {
    let api = Ffmpeg::new(Config::default()).unwrap();

    for (video_port, audio_port) in [(20000, 20001), (20001, 20000), (20000, 20000)] {
        let options = RtpEncode {
            video: Some(RtpTarget {
                address: ([127, 0, 0, 1], video_port).into(),
                payload_type: 96,
            }),
            audio: Some(RtpTarget {
                address: ([127, 0, 0, 1], audio_port).into(),
                payload_type: 111,
            }),
            seek: None,
            duration: None,
            volume: None,
            threads: 1,
            video_bitrate: 100000,
            realtime: false,
        };

        let result = api
            .rtp(
                std::path::Path::new("nonexistent-input.webm"),
                &options,
                &CancellationToken::new(),
            )
            .await;

        assert!(matches!(result, Err(Error::Invalid(_))));
    }
}
