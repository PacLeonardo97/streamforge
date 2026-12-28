//! Integration tests for the optional in-process native FFmpeg backend (`ffmpeg-native`).
#![cfg(feature = "ffmpeg-native")]
use std::time::Duration;
use streamforge_rs::{
    CancellationToken, Error, StreamForge,
    ffmpeg::{
        AudioCodec, Config as CliConfig, Container,
        native::{AudioTranscodeOptions, NativeConfig, NativeFfmpeg},
    },
};

async fn generate_fixture(path: &std::path::Path) {
    let status = tokio::process::Command::new("ffmpeg")
        .args([
            "-v",
            "error",
            "-y",
            "-f",
            "lavfi",
            "-i",
            "testsrc=duration=1:size=160x120:rate=25",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:duration=1:sample_rate=48000",
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            "-c:a",
            "aac",
            "-ac",
            "2",
        ])
        .arg(path)
        .status()
        .await
        .unwrap();
    assert!(status.success(), "ffmpeg fixture generation failed");
}

#[tokio::test]
async fn native_probe_demux_decode_remux_and_transcode_work_in_process() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("fixture.mkv");
    generate_fixture(&input).await;

    let cancel = CancellationToken::new();
    let toolkit = StreamForge::builder()
        .ffmpeg_native(NativeConfig::default())
        .unwrap()
        .ffmpeg(CliConfig::default())
        .unwrap()
        .build();
    let native = toolkit.native_media().unwrap();
    let cli = toolkit.media().unwrap();

    // 1. Probe parity (native vs CLI) without invoking ffprobe.
    let native_meta = native.probe(&input, &cancel).await.unwrap();
    let cli_meta = cli.probe(&input, &cancel).await.unwrap();
    assert_eq!(native_meta.tracks.len(), cli_meta.tracks.len());
    let nv = native_meta
        .tracks
        .iter()
        .find(|t| t.kind == "video")
        .unwrap();
    let cv = cli_meta.tracks.iter().find(|t| t.kind == "video").unwrap();
    assert_eq!(nv.width, cv.width);
    assert_eq!(nv.height, cv.height);
    assert_eq!(nv.pixel_format, cv.pixel_format);
    let na = native_meta
        .tracks
        .iter()
        .find(|t| t.kind == "audio")
        .unwrap();
    let ca = cli_meta.tracks.iter().find(|t| t.kind == "audio").unwrap();
    assert_eq!(na.sample_rate, ca.sample_rate);
    assert_eq!(na.channels, ca.channels);
    assert_eq!(na.channel_layout, ca.channel_layout);

    // 2. Demux summary.
    let demux = native.demux_summary(&input, &cancel).await.unwrap();
    assert!(demux.packets > 0);
    assert!(demux.video_packets > 0);
    assert!(demux.audio_packets > 0);
    assert!(demux.bytes > 0);

    // 3. In-process PCM decode + libswresample resampling (16kHz mono).
    let pcm = native
        .pcm(&input, Duration::from_millis(500), 1, 16_000, &cancel)
        .await
        .unwrap();
    assert!(!pcm.is_empty());
    assert_eq!(pcm.len() % 2, 0);

    // 4. In-process video decode + libswscale RGB24 scaling.
    let frames = native
        .decode_video_frames(&input, 3, Some(80), &cancel)
        .await
        .unwrap();
    assert_eq!(frames.len(), 3);
    assert_eq!(frames[0].width, 80);
    assert_eq!(frames[0].height, 60);
    assert_eq!(frames[0].rgb24.len(), 80 * 60 * 3);

    // 5. In-process remux with atomic no-replace publication.
    let remuxed = dir.path().join("remuxed.mkv");
    let remux_stats = native
        .remux(&input, &remuxed, Container::Matroska, &cancel)
        .await
        .unwrap();
    assert!(remux_stats.packets > 0);
    assert!(remuxed.is_file());
    // Must never overwrite an existing destination.
    assert!(matches!(
        native.remux(&input, &remuxed, Container::Matroska, &cancel).await,
        Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::AlreadyExists
    ));
    let remuxed_meta = native.probe(&remuxed, &cancel).await.unwrap();
    assert_eq!(remuxed_meta.tracks.len(), 2);

    // 6. In-process audio transcode (AAC -> Opus in Matroska).
    let transcoded = dir.path().join("transcoded.mkv");
    let tx_stats = native
        .transcode_audio(
            &input,
            &transcoded,
            AudioTranscodeOptions {
                codec: AudioCodec::Opus,
                container: Container::Matroska,
                sample_rate: 48_000,
                channels: 2,
            },
            &cancel,
        )
        .await
        .unwrap();
    assert!(tx_stats.audio_packets > 0);
    let tx_meta = native.probe(&transcoded, &cancel).await.unwrap();
    assert_eq!(tx_meta.tracks.len(), 1);
    assert_eq!(tx_meta.tracks[0].kind, "audio");
    assert_eq!(tx_meta.tracks[0].channels, Some(2));

    // Verify resource accounting returned to 0 admitted jobs.
    let res = native.resources();
    assert_eq!(res.admitted_jobs, 0);
    assert!(res.completed >= 7);
    assert_eq!(res.failed, 0);
}

#[tokio::test]
async fn native_backend_enforces_limits_cancellation_and_invalid_inputs() {
    assert!(
        NativeFfmpeg::new(NativeConfig {
            max_jobs: 0,
            ..Default::default()
        })
        .is_err()
    );

    let dir = tempfile::tempdir().unwrap();
    let invalid = dir.path().join("not-media.bin");
    tokio::fs::write(&invalid, b"not a valid media container")
        .await
        .unwrap();

    let native = NativeFfmpeg::new(NativeConfig {
        max_packets: 2,
        ..Default::default()
    })
    .unwrap();
    let cancel = CancellationToken::new();

    // Invalid media fails cleanly with typed error.
    assert!(native.probe(&invalid, &cancel).await.is_err());

    // Packet limit stops demuxing cleanly with Error::Exhausted.
    let valid = dir.path().join("valid.mkv");
    generate_fixture(&valid).await;
    assert!(matches!(
        native.demux_summary(&valid, &cancel).await,
        Err(Error::Exhausted(_))
    ));

    // Cancellation prevents work and increments cancelled counter.
    cancel.cancel();
    assert!(matches!(
        native.probe(&valid, &cancel).await,
        Err(Error::Cancelled)
    ));
    let res = native.resources();
    assert_eq!(res.admitted_jobs, 0);
    assert!(res.cancelled >= 1);
    assert!(res.failed >= 2);
}
