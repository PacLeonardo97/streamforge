//! Real FFmpeg integration tests. Missing executables fail rather than skip.
use std::{path::Path, time::Duration};
use streamforge_rs::core::{CancellationToken, Error};
use streamforge_rs::ffmpeg::*;
async fn fixture(path: &Path, video: bool) {
    let mut command = tokio::process::Command::new("ffmpeg");
    command.args([
        "-v",
        "error",
        "-nostdin",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=440:sample_rate=48000",
    ]);
    if video {
        command.args([
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=64x48:rate=10",
            "-c:v",
            "libvpx",
        ]);
    }
    let output = command
        .args(["-t", "0.3", "-c:a", "libopus", "-f", "webm"])
        .arg(path)
        .output()
        .await
        .expect("FFmpeg is required");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
fn encoder() -> Encode {
    Encode {
        video: VideoCodec::Vp8,
        audio: AudioCodec::Opus,
        container: Container::Webm,
        seek: Some(Duration::from_millis(50)),
        duration: Some(Duration::from_millis(100)),
        threads: Some(1),
        video_bitrate: Some(100_000),
        volume: Some(0.5),
    }
}
#[tokio::test]
async fn probes_audio_video_thumbnails_pcm_and_transcoding() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixture.webm");
    fixture(&path, true).await;
    let api = Ffmpeg::new(Config::default()).unwrap();
    let token = CancellationToken::new();
    let metadata = api.probe(&path, &token).await.unwrap();
    assert!(metadata.duration.unwrap() > Duration::ZERO);
    assert!(
        metadata
            .tracks
            .iter()
            .any(|t| t.kind == "video" && t.width == Some(64) && t.height == Some(48))
    );
    assert!(
        metadata
            .tracks
            .iter()
            .any(|t| t.kind == "audio" && t.sample_rate == Some(48000))
    );
    let png = api
        .thumbnail(&path, Duration::from_millis(50), 32, &token)
        .await
        .unwrap();
    assert!(png.starts_with(b"\x89PNG"));
    let pcm = api
        .pcm(&path, Duration::from_millis(100), 2, 48000, &token)
        .await
        .unwrap();
    assert_eq!(pcm.len(), 19200);
    assert!(pcm.iter().any(|b| *b != 0));
    let output = dir.path().join("result.webm");
    api.convert(&path, &output, &encoder(), &token)
        .await
        .unwrap();
    let metadata = api.probe(&output, &token).await.unwrap();
    assert!(
        metadata
            .tracks
            .iter()
            .any(|t| t.codec.as_deref() == Some("vp8"))
    );
    let before = tokio::fs::read(&output).await.unwrap();
    assert!(
        api.convert(&path, &output, &encoder(), &token)
            .await
            .is_err()
    );
    assert_eq!(tokio::fs::read(&output).await.unwrap(), before);
    assert!(
        !api.compiled_accelerators(&token)
            .await
            .unwrap()
            .iter()
            .any(|s| s.is_empty())
    );
}
#[tokio::test]
async fn audio_only_and_invalid_media_are_explicit() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("audio.webm");
    fixture(&path, false).await;
    let api = Ffmpeg::new(Config::default()).unwrap();
    let token = CancellationToken::new();
    let metadata = api.probe(&path, &token).await.unwrap();
    assert!(metadata.tracks.iter().all(|t| t.kind == "audio"));
    let invalid = dir.path().join("invalid");
    tokio::fs::write(&invalid, b"not media").await.unwrap();
    assert!(matches!(
        api.probe(&invalid, &token).await,
        Err(Error::Provider(_))
    ));
}
#[tokio::test]
async fn process_limits_missing_binary_timeout_and_cancellation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("audio.webm");
    fixture(&path, false).await;
    let token = CancellationToken::new();
    let api = Ffmpeg::new(Config {
        ffprobe: dir.path().join("missing"),
        ..Config::default()
    })
    .unwrap();
    assert!(matches!(api.probe(&path, &token).await, Err(Error::Io(_))));
    let api = Ffmpeg::new(Config {
        stdout_bytes: 1,
        ..Config::default()
    })
    .unwrap();
    assert!(matches!(
        api.probe(&path, &token).await,
        Err(Error::Exhausted(_))
    ));
    let api = Ffmpeg::new(Config {
        timeout: Duration::from_nanos(1),
        ..Config::default()
    })
    .unwrap();
    assert!(matches!(
        api.probe(&path, &token).await,
        Err(Error::Timeout)
    ));
    token.cancel();
    assert!(matches!(
        api.probe(&path, &token).await,
        Err(Error::Cancelled)
    ));
}
#[tokio::test]
async fn emits_real_vp8_and_opus_rtp() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixture.webm");
    fixture(&path, true).await;
    let api = Ffmpeg::new(Config::default()).unwrap();
    let video = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let audio = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let options = RtpEncode {
        video: Some(RtpTarget {
            address: video.local_addr().unwrap(),
            payload_type: 96,
        }),
        audio: Some(RtpTarget {
            address: audio.local_addr().unwrap(),
            payload_type: 111,
        }),
        seek: None,
        duration: None,
        volume: Some(0.5),
        threads: 1,
        video_bitrate: 100000,
        realtime: false,
    };
    let token = CancellationToken::new();
    let (_, (video_packet, audio_packet)) = tokio::join!(
        async {
            api.rtp(&path, &options, &token).await.unwrap();
        },
        async {
            let mut v = [0; 1500];
            let mut a = [0; 1500];
            let (nv, na) = tokio::join!(video.recv(&mut v), audio.recv(&mut a));
            (v[..nv.unwrap()].to_vec(), a[..na.unwrap()].to_vec())
        }
    );
    assert_eq!(video_packet[1] & 127, 96);
    assert_eq!(audio_packet[1] & 127, 111);
    assert!(video_packet.len() > 12);
    assert!(audio_packet.len() > 12);
}

#[tokio::test]
async fn indirect_playlist_inputs_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("audio.webm");
    fixture(&path, false).await;
    let playlist = dir.path().join("untrusted.ffconcat");
    tokio::fs::write(&playlist, b"ffconcat version 1.0\nfile 'audio.webm'\n")
        .await
        .unwrap();
    let api = Ffmpeg::new(Config::default()).unwrap();
    assert!(
        api.probe(&playlist, &CancellationToken::new())
            .await
            .is_err()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn cancelling_live_child_reaps_it_and_bounds_stderr() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("input");
    tokio::fs::write(&input, b"fixture").await.unwrap();
    let pid = dir.path().join("pid");
    let script = dir.path().join("probe");
    let quoted = pid.to_str().unwrap().replace('\'', "'\\''");
    tokio::fs::write(
        &script,
        format!("#!/bin/sh\nprintf '%s' \"$$\" > '{quoted}'\nexec sleep 30\n"),
    )
    .await
    .unwrap();
    tokio::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700))
        .await
        .unwrap();
    let api = Ffmpeg::new(Config {
        ffprobe: script.clone(),
        ..Config::default()
    })
    .unwrap();
    let token = CancellationToken::new();
    let child_token = token.clone();
    let child_input = input.clone();
    let running = tokio::spawn(async move { api.probe(&child_input, &child_token).await });
    tokio::time::timeout(Duration::from_secs(2), async {
        while !tokio::fs::try_exists(&pid).await.unwrap() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let id = tokio::fs::read_to_string(&pid).await.unwrap();
    token.cancel();
    assert!(matches!(running.await.unwrap(), Err(Error::Cancelled)));
    let exists = tokio::process::Command::new("kill")
        .args(["-0", &id])
        .output()
        .await
        .unwrap();
    assert!(!exists.status.success(), "cancelled child must be reaped");
    tokio::fs::write(&script, b"#!/bin/sh\nexec yes diagnostic >&2\n")
        .await
        .unwrap();
    let api = Ffmpeg::new(Config {
        ffprobe: script,
        stderr_bytes: 1024,
        ..Config::default()
    })
    .unwrap();
    assert!(matches!(
        api.probe(&input, &CancellationToken::new()).await,
        Err(Error::Exhausted(_))
    ));
}

#[tokio::test]
async fn h264_aac_and_stream_copy_use_real_containers() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("source.webm");
    fixture(&input, true).await;
    let api = Ffmpeg::new(Config::default()).unwrap();
    let cancel = CancellationToken::new();
    let mp4 = dir.path().join("encoded.mp4");
    let mut options = encoder();
    options.seek = None;
    options.duration = None;
    options.video = VideoCodec::H264;
    options.audio = AudioCodec::Aac;
    options.container = Container::Mp4;
    api.convert(&input, &mp4, &options, &cancel).await.unwrap();
    let metadata = api.probe(&mp4, &cancel).await.unwrap();
    assert!(
        metadata
            .tracks
            .iter()
            .any(|t| t.codec.as_deref() == Some("h264"))
    );
    assert!(
        metadata
            .tracks
            .iter()
            .any(|t| t.codec.as_deref() == Some("aac"))
    );
    let remux = dir.path().join("copied.mkv");
    options.video = VideoCodec::Copy;
    options.audio = AudioCodec::Copy;
    options.container = Container::Matroska;
    options.seek = None;
    options.duration = None;
    options.volume = None;
    api.convert(&mp4, &remux, &options, &cancel).await.unwrap();
    let copied = api.probe(&remux, &cancel).await.unwrap();
    assert_eq!(metadata.tracks, copied.tracks);
}
