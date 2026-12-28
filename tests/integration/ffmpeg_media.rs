//! Real FFmpeg integration tests. Missing executables fail rather than skip.
#[path = "../fixtures/media.rs"]
mod media;

use std::time::Duration;
use streamforge_rs::core::{CancellationToken, Error};
use streamforge_rs::ffmpeg::*;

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
async fn jpeg_thumbnail_preserves_consumer_file_ownership() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("thumbnail-source.webm");
    media::generate_webm_fixture(&path, true, "1.3").await;
    let before = tokio::fs::read(&path).await.unwrap();
    let api = Ffmpeg::new(Config::default()).unwrap();
    let bytes = api
        .thumbnail_as(
            &path,
            Duration::from_millis(50),
            48,
            ThumbnailFormat::Jpeg,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(bytes.starts_with(&[0xff, 0xd8]));
    assert!(bytes.ends_with(&[0xff, 0xd9]));
    assert_eq!(tokio::fs::read(&path).await.unwrap(), before);
}

#[cfg(feature = "torrent")]
#[tokio::test]
async fn probe_owned_bridge_without_materializing_its_payload() {
    use std::sync::Arc;
    use streamforge_rs::torrent::http::{Bridge, LocalFile};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bridge.webm");
    media::generate_webm_fixture(&path, true, "0.5").await;
    let bridge = Bridge::start(
        Arc::new(LocalFile::open(&path).await.unwrap()),
        Default::default(),
    )
    .await
    .unwrap();
    let api = Ffmpeg::new(Config::default()).unwrap();
    let metadata = api
        .probe_bridge(&bridge, &CancellationToken::new())
        .await
        .unwrap();
    assert!(metadata.tracks.iter().any(|track| track.kind == "video"));
    assert!(metadata.tracks.iter().any(|track| track.kind == "audio"));
    bridge.shutdown().await.unwrap();
}

#[tokio::test]
async fn deterministic_wav_pcm_exact_length_and_short_input_eof() {
    let dir = tempfile::tempdir().unwrap();
    let api = Ffmpeg::new(Config::default()).unwrap();
    let token = CancellationToken::new();

    // 300 ms stereo 48 kHz WAV -> exact 100 ms excerpt (4,800 frames = 19,200 bytes).
    let stereo_wav = dir.path().join("stereo_48k.wav");
    let stereo_src = media::write_sine_wav(&stereo_wav, 48_000, 2, 14_400, 440.0).await;
    let stereo_pcm = api
        .pcm(&stereo_wav, Duration::from_millis(100), 2, 48_000, &token)
        .await
        .unwrap();
    assert_eq!(stereo_pcm.len(), 19_200);
    assert_eq!(stereo_pcm, &stereo_src[..19_200]);

    // 250 ms mono 16 kHz WAV -> exact 100 ms excerpt (1,600 frames = 3,200 bytes).
    let mono_wav = dir.path().join("mono_16k.wav");
    let mono_src = media::write_sine_wav(&mono_wav, 16_000, 1, 4_000, 440.0).await;
    let mono_pcm = api
        .pcm(&mono_wav, Duration::from_millis(100), 1, 16_000, &token)
        .await
        .unwrap();
    assert_eq!(mono_pcm.len(), 3_200);
    assert_eq!(mono_pcm, &mono_src[..3_200]);

    // Short 40 ms WAV -> must terminate at EOF (7,680 bytes) without silent padding.
    let short_wav = dir.path().join("short_48k.wav");
    let short_src = media::write_sine_wav(&short_wav, 48_000, 2, 1_920, 440.0).await;
    let short_pcm = api
        .pcm(&short_wav, Duration::from_millis(100), 2, 48_000, &token)
        .await
        .unwrap();
    assert_eq!(short_pcm.len(), 7_680);
    assert_eq!(short_pcm, short_src);
}

#[tokio::test]
async fn probes_audio_video_thumbnails_pcm_and_transcoding() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixture.webm");
    media::generate_webm_fixture(&path, true, "0.3").await;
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

    let audio_info = media::inspect_audio_stream(&path).await;
    let requested = Duration::from_millis(100);
    let channels = 2u8;
    let sample_rate = 48_000u32;
    let frame_bytes = usize::from(channels) * 2;
    let max_frames = 4_800usize;
    let max_bytes = max_frames * frame_bytes;
    let min_bytes = max_frames.saturating_sub(audio_info.initial_padding as usize) * frame_bytes;
    let pcm = api
        .pcm(&path, requested, channels, sample_rate, &token)
        .await
        .unwrap();
    let diag =
        media::pcm_diagnostics(&path, &pcm, channels, sample_rate, requested, &audio_info).await;
    assert_eq!(pcm.len() % frame_bytes, 0, "PCM not frame-aligned\n{diag}");
    assert!(
        pcm.len() <= max_bytes,
        "PCM exceeded upper bound ({max_bytes} bytes)\n{diag}"
    );
    assert!(
        pcm.len() >= min_bytes,
        "PCM fell below Opus pre-skip lower bound ({min_bytes} bytes)\n{diag}"
    );
    let (peak, rms) = media::pcm_peak_and_rms(&pcm);
    assert!(
        peak > 1_000 && rms > 500.0,
        "decoded WebM/Opus audio signal too weak\n{diag}"
    );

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
    media::generate_webm_fixture(&path, false, "0.3").await;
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
    media::generate_webm_fixture(&path, false, "0.3").await;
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

#[cfg(feature = "rtp")]
#[tokio::test]
async fn emits_real_vp8_and_opus_rtp() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixture.webm");
    media::generate_webm_fixture(&path, true, "0.3").await;
    let api = Ffmpeg::new(Config::default()).unwrap();
    let (video, _video_rtcp) = streamforge_rs::rtp::transport::SocketPair::bind()
        .await
        .unwrap()
        .into_sockets();
    let (audio, _audio_rtcp) = streamforge_rs::rtp::transport::SocketPair::bind()
        .await
        .unwrap()
        .into_sockets();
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
    let (video_packet, audio_packet) = tokio::time::timeout(Duration::from_secs(20), async {
        let mut encode = std::pin::pin!(api.rtp(&path, &options, &token));
        let mut v = [0u8; 1500];
        let mut a = [0u8; 1500];
        let mut got_video: Option<Vec<u8>> = None;
        let mut got_audio: Option<Vec<u8>> = None;
        let mut encode_done = false;
        while got_video.is_none() || got_audio.is_none() {
            tokio::select! {
                res = &mut encode, if !encode_done => {
                    res.expect("FFmpeg RTP encode failed before both packets were received");
                    encode_done = true;
                }
                res = video.recv(&mut v), if got_video.is_none() => {
                    let n = res.unwrap();
                    got_video = Some(v[..n].to_vec());
                }
                res = audio.recv(&mut a), if got_audio.is_none() => {
                    let n = res.unwrap();
                    got_audio = Some(a[..n].to_vec());
                }
            }
        }
        if !encode_done {
            encode.await.unwrap();
        }
        (got_video.unwrap(), got_audio.unwrap())
    })
    .await
    .expect("timed out waiting for VP8 and Opus RTP packets");
    assert_eq!(video_packet[1] & 127, 96);
    assert_eq!(audio_packet[1] & 127, 111);
    assert!(video_packet.len() > 12);
    assert!(audio_packet.len() > 12);
}

#[tokio::test]
async fn indirect_playlist_inputs_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("audio.webm");
    media::generate_webm_fixture(&path, false, "0.3").await;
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
    let script = dir.path().join("probe_sleep");
    let quoted = pid.to_str().unwrap().replace('\'', "'\\''");
    tokio::fs::write(
        &script,
        format!(
            "#!/bin/sh\nprintf '%s' \"$$\" > '{quoted}.tmp' && mv '{quoted}.tmp' '{quoted}'\nexec sleep 30\n"
        ),
    )
    .await
    .unwrap();
    tokio::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700))
        .await
        .unwrap();
    let api = Ffmpeg::new(Config {
        ffprobe: script,
        ..Config::default()
    })
    .unwrap();
    let token = CancellationToken::new();
    let child_token = token.clone();
    let child_input = input.clone();
    let running = tokio::spawn(async move { api.probe(&child_input, &child_token).await });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !tokio::fs::try_exists(&pid).await.unwrap() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("child process did not publish PID file in time");
    let id = tokio::fs::read_to_string(&pid).await.unwrap();
    let id = id.trim();
    assert!(
        !id.is_empty() && id.parse::<u32>().is_ok(),
        "PID file must contain a valid numeric PID, got: {id:?}"
    );
    token.cancel();
    assert!(matches!(running.await.unwrap(), Err(Error::Cancelled)));
    let exists = tokio::process::Command::new("kill")
        .args(["-0", id])
        .output()
        .await
        .unwrap();
    assert!(!exists.status.success(), "cancelled child must be reaped");

    // Use a distinct script path to avoid Linux ETXTBSY on recently-executed files.
    let stderr_script = dir.path().join("probe_stderr");
    tokio::fs::write(&stderr_script, b"#!/bin/sh\nexec yes diagnostic >&2\n")
        .await
        .unwrap();
    tokio::fs::set_permissions(&stderr_script, std::fs::Permissions::from_mode(0o700))
        .await
        .unwrap();
    let api = Ffmpeg::new(Config {
        ffprobe: stderr_script,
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
    media::generate_webm_fixture(&input, true, "0.3").await;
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
    // MP4 reports per-stream bitrate while Matroska stream-copy omits it;
    // all other track properties must match identically across remux.
    let strip_container_bitrate = |tracks: &[streamforge_rs::MediaTrack]| {
        tracks
            .iter()
            .cloned()
            .map(|mut t| {
                t.bitrate = None;
                t
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(
        strip_container_bitrate(&metadata.tracks),
        strip_container_bitrate(&copied.tracks)
    );
}

#[tokio::test]
async fn continuous_pcm_exceeds_capture_limit() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("continuous.wav");

    let expected = media::write_sine_wav(&input, 48_000, 2, 48_000, 440.0).await;

    let api = Ffmpeg::new(Config {
        stdout_bytes: 1024,
        ..Config::default()
    })
    .unwrap();

    let mut output = Vec::new();

    let stats = api
        .pcm_stream(
            &input,
            PcmStreamConfig {
                chunk_bytes: 3840,
                ..PcmStreamConfig::default()
            },
            &mut output,
            &CancellationToken::new(),
        )
        .await
        .unwrap();

    assert_eq!(output, expected);
    assert_eq!(stats.bytes, 192_000);
    assert_eq!(stats.frames, 48_000);

    println!("Continuous PCM bytes: {}", stats.bytes);
}

#[tokio::test]
async fn continuous_pcm_rejects_invalid_configuration() {
    let api = Ffmpeg::new(Config::default()).unwrap();

    let mut output = Vec::new();

    for options in [
        PcmStreamConfig {
            channels: 0,
            ..Default::default()
        },
        PcmStreamConfig {
            sample_rate: 0,
            ..Default::default()
        },
        PcmStreamConfig {
            chunk_bytes: 3,
            ..Default::default()
        },
        PcmStreamConfig {
            chunk_bytes: 2 * 1024 * 1024,
            ..Default::default()
        },
    ] {
        let result = api
            .pcm_stream(
                std::path::Path::new("not-opened.wav"),
                options,
                &mut output,
                &CancellationToken::new(),
            )
            .await;

        assert!(matches!(result, Err(Error::Invalid(_))));
    }

    assert!(output.is_empty());
}

#[tokio::test]
async fn continuous_pcm_cancellation_releases_process_permit() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("cancel.wav");

    media::write_sine_wav(&input, 48_000, 2, 48_000, 440.0).await;

    let api = Ffmpeg::new(Config {
        processes: 1,
        ..Config::default()
    })
    .unwrap();

    let cancel = CancellationToken::new();
    cancel.cancel();

    let mut output = Vec::new();

    let result = api
        .pcm_stream(&input, PcmStreamConfig::default(), &mut output, &cancel)
        .await;

    assert!(matches!(result, Err(Error::Cancelled)));
    assert!(output.is_empty());

    let stats = tokio::time::timeout(
        Duration::from_secs(5),
        api.pcm_stream(
            &input,
            PcmStreamConfig::default(),
            &mut output,
            &CancellationToken::new(),
        ),
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(stats.frames, 48_000);
}

#[tokio::test]
async fn continuous_pcm_backpressure_observes_cancellation() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("backpressure.wav");

    media::write_sine_wav(&input, 48_000, 2, 96_000, 440.0).await;

    let api = Ffmpeg::new(Config {
        processes: 1,
        ..Config::default()
    })
    .unwrap();

    let cancel = CancellationToken::new();

    let (mut writer, mut reader) = tokio::io::duplex(64);

    let consumer = async {
        use tokio::io::AsyncReadExt;

        let mut first = [0u8; 4];

        reader.read_exact(&mut first).await.unwrap();

        // Keep the reader alive without draining the pipe.
        cancel.cancel();
    };

    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            api.pcm_stream(&input, PcmStreamConfig::default(), &mut writer, &cancel,),
            consumer,
        )
    })
    .await
    .unwrap();

    assert!(matches!(result, Err(Error::Cancelled)));

    let stats = tokio::time::timeout(
        Duration::from_secs(5),
        api.pcm_stream(
            &input,
            PcmStreamConfig::default(),
            &mut tokio::io::sink(),
            &CancellationToken::new(),
        ),
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(stats.frames, 96_000);
}

#[tokio::test]
async fn continuous_pcm_backpressure_observes_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("timeout.wav");

    media::write_sine_wav(&input, 48_000, 2, 48_000, 440.0).await;

    let api = Ffmpeg::new(Config {
        timeout: Duration::from_millis(300),
        ..Config::default()
    })
    .unwrap();

    let (mut writer, _reader) = tokio::io::duplex(64);

    let result = api
        .pcm_stream(
            &input,
            PcmStreamConfig::default(),
            &mut writer,
            &CancellationToken::new(),
        )
        .await;

    assert!(matches!(result, Err(Error::Timeout)));
}

#[cfg(feature = "torrent")]
#[tokio::test]
async fn continuous_pcm_reads_owned_bridge() {
    use std::sync::Arc;
    use streamforge_rs::torrent::http::{Bridge, LocalFile};

    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("bridge-continuous.wav");

    let expected = media::write_sine_wav(&input, 48_000, 2, 48_000, 440.0).await;

    let bridge = Bridge::start(
        Arc::new(LocalFile::open(&input).await.unwrap()),
        Default::default(),
    )
    .await
    .unwrap();

    let api = Ffmpeg::new(Config {
        stdout_bytes: 1024,
        ..Config::default()
    })
    .unwrap();

    let mut output = Vec::new();

    let stats = api
        .pcm_stream_bridge(
            &bridge,
            PcmStreamConfig::default(),
            &mut output,
            &CancellationToken::new(),
        )
        .await
        .unwrap();

    assert_eq!(output, expected);
    assert_eq!(stats.frames, 48_000);

    bridge.shutdown().await.unwrap();
}

#[tokio::test]
async fn continuous_pcm_progress_outlives_timeout() {
    use tokio::io::AsyncReadExt;

    tokio::time::timeout(Duration::from_secs(30), async {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("long-pcm.wav");

        let expected = media::write_sine_wav(&input, 48_000, 2, 48_000, 440.0).await;

        let idle_timeout = Duration::from_millis(500);

        let api = Ffmpeg::new(Config {
            timeout: idle_timeout,
            processes: 1,
            stdout_bytes: 1024,
            ..Config::default()
        })
        .unwrap();

        let cancel = CancellationToken::new();

        let (mut writer, mut reader) = tokio::io::duplex(4096);

        let started = std::time::Instant::now();

        let (result, received) = tokio::join!(
            async {
                let result = api
                    .pcm_stream(&input, PcmStreamConfig::default(), &mut writer, &cancel)
                    .await;

                drop(writer);

                result
            },
            async {
                let mut received = Vec::new();
                let mut buffer = [0_u8; 4096];

                loop {
                    let count = reader.read(&mut buffer).await.unwrap();

                    if count == 0 {
                        break;
                    }

                    received.extend_from_slice(&buffer[..count]);

                    tokio::time::sleep(Duration::from_millis(30)).await;
                }

                received
            }
        );

        let elapsed = started.elapsed();

        let stats = result.unwrap();

        assert_eq!(received, expected);
        assert_eq!(stats.bytes, received.len() as u64);
        assert_eq!(stats.frames, stats.bytes / 4);

        assert!(
            elapsed > idle_timeout * 2,
            "active stream must exceed the old total deadline"
        );

        println!("PCM stream duration: {elapsed:?}");
        println!("PCM idle timeout: {idle_timeout:?}");
        println!("Delivered bytes: {}", stats.bytes);
        println!("Delivered frames: {}", stats.frames);

        // Verify that successful streaming released admission.
        let mut output = Vec::new();

        let second = api
            .pcm_stream(&input, PcmStreamConfig::default(), &mut output, &cancel)
            .await
            .unwrap();

        assert_eq!(second, stats);
        assert_eq!(output, received);

        println!("Process permit reuse: verified");
    })
    .await
    .expect("continuous PCM regression deadline");
}

#[cfg(feature = "rtp")]
#[tokio::test]
async fn realtime_rtp_progress_outlives_timeout() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("realtime-rtp.webm");

        media::generate_webm_fixture(&path, true, "3").await;

        let idle_timeout = Duration::from_secs(1);

        let api = Ffmpeg::new(Config {
            timeout: idle_timeout,
            processes: 1,
            ..Config::default()
        })
        .unwrap();

        let (audio, _audio_rtcp) = streamforge_rs::rtp::transport::SocketPair::bind()
            .await
            .unwrap()
            .into_sockets();

        let options = RtpEncode {
            video: None,
            audio: Some(RtpTarget {
                address: audio.local_addr().unwrap(),
                payload_type: 111,
            }),
            seek: None,
            duration: None,
            volume: None,
            threads: 1,
            video_bitrate: 100000,
            realtime: true,
        };

        let cancel = CancellationToken::new();

        let started = std::time::Instant::now();

        let mut encode = std::pin::pin!(api.rtp(&path, &options, &cancel));

        let mut packets = 0_u64;
        let mut late_packets = 0_u64;
        let mut buffer = [0_u8; 1500];

        loop {
            tokio::select! {
                result = &mut encode => {
                    result.unwrap();
                    break;
                }
                result = audio.recv(&mut buffer) => {
                    let count = result.unwrap();

                    assert!(count > 12);
                    assert_eq!(buffer[1] & 127, 111);

                    packets += 1;

                    if started.elapsed() > idle_timeout {
                        late_packets += 1;
                    }
                }
            }
        }

        let elapsed = started.elapsed();

        assert!(elapsed > idle_timeout * 2);
        assert!(packets > 50);
        assert!(late_packets > 20);

        println!("RTP duration: {elapsed:?}");
        println!("RTP idle timeout: {idle_timeout:?}");
        println!("Received RTP packets: {packets}");
        println!("Packets after old deadline: {late_packets}");

        // A completed RTP operation must release process admission.
        let metadata = api.probe(&path, &cancel).await.unwrap();

        assert!(!metadata.tracks.is_empty());

        println!("Process permit reuse: verified");
    })
    .await
    .expect("realtime RTP regression deadline");
}

fn hardware_request() -> hardware::Request {
    hardware::Request {
        codec: VideoCodec::Vp8,
        container: Container::Webm,
        pixel_format: hardware::PixelFormat::Yuv420p,
        width: 64,
        height: 48,
        frame_rate: 10,
        threads: 1,
        bit_rate: 100_000,
        protocol: hardware::Protocol::File,
    }
}

#[tokio::test]
async fn hardware_manager_validates_software_and_bounded_cache() {
    use hardware::{Backend, Device, Manager, Validation};
    let manager = Manager::new(
        Ffmpeg::new(Config::default()).unwrap(),
        hardware::Config {
            cache_entries: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let token = CancellationToken::new();
    let device = Device::automatic(Backend::Software);
    let request = hardware_request();
    let first = manager.probe(&device, request, &token).await.unwrap();
    assert_eq!(first.encode, Validation::Verified);
    assert_eq!(first.decode, Validation::Verified);
    manager.probe(&device, request, &token).await.unwrap();
    assert_eq!(manager.stats().await.hits, 1);
    manager
        .probe(
            &device,
            hardware::Request {
                width: 80,
                ..request
            },
            &token,
        )
        .await
        .unwrap();
    assert_eq!(manager.stats().await.entries, 1);
    assert_eq!(manager.stats().await.probes, 2);
    manager.refresh().await;
    assert_eq!(manager.stats().await.entries, 0);
    token.cancel();
    assert!(matches!(
        manager.probe(&device, request, &token).await,
        Err(Error::Cancelled)
    ));
}

#[tokio::test]
async fn hardware_selection_converts_real_media_and_preserves_existing_output() {
    use hardware::{Backend, Device, Manager};
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("input.webm");
    let output = dir.path().join("output.webm");
    media::generate_webm_fixture(&input, true, "0.5").await;
    let manager =
        Manager::new(Ffmpeg::new(Config::default()).unwrap(), Default::default()).unwrap();
    let token = CancellationToken::new();
    let options = encoder();
    // D3D11VA has no encoder: its presence must never count as encode proof.
    let devices = [Device::automatic(Backend::D3d11va)];
    let result = manager
        .convert(
            &input,
            &output,
            &options,
            hardware_request(),
            hardware::Policy {
                devices: &devices,
                allow_software: true,
            },
            &token,
        )
        .await
        .unwrap();
    assert!(result.selection.software_fallback);
    assert_eq!(
        result.selection.capability.device.backend,
        Backend::Software
    );
    assert_eq!(result.attempts, 1);
    let before = tokio::fs::read(&output).await.unwrap();
    assert!(!before.is_empty());
    assert!(
        manager
            .convert(
                &input,
                &output,
                &options,
                hardware_request(),
                hardware::Policy {
                    devices: &devices,
                    allow_software: true
                },
                &token
            )
            .await
            .is_err()
    );
    assert_eq!(tokio::fs::read(&output).await.unwrap(), before);
    let metadata = Ffmpeg::new(Config::default())
        .unwrap()
        .probe(&output, &token)
        .await
        .unwrap();
    let video = metadata.tracks.iter().find(|t| t.kind == "video").unwrap();
    assert_eq!(video.width, Some(64));
    assert_eq!(video.height, Some(48));
}

#[tokio::test]
async fn native_acceleration_reports_execution_evidence_without_assuming_hardware() {
    use hardware::{Backend, Device, Manager, Validation};
    let manager =
        Manager::new(Ffmpeg::new(Config::default()).unwrap(), Default::default()).unwrap();
    let mut candidates = vec![
        Backend::VideoToolbox,
        Backend::Nvidia,
        Backend::Qsv,
        Backend::Vaapi,
        Backend::V4l2M2m,
        Backend::D3d11va,
        Backend::Dxva2,
    ];
    let token = CancellationToken::new();
    for backend in candidates.drain(..) {
        let request = hardware::Request {
            codec: VideoCodec::H264,
            container: Container::Matroska,
            pixel_format: if backend == Backend::Vaapi {
                hardware::PixelFormat::Nv12
            } else {
                hardware::PixelFormat::Yuv420p
            },
            ..hardware_request()
        };
        let capability = manager
            .probe(&Device::automatic(backend), request, &token)
            .await
            .unwrap();
        eprintln!("native probe {backend:?}: {capability:?}");
        if capability.encode == Validation::Verified {
            assert!(capability.system_supported);
            assert!(capability.encoder_advertised);
        }
        if capability.decode == Validation::Verified {
            assert!(capability.system_supported);
            assert!(capability.decoder_advertised);
        }
        if !capability.system_supported {
            assert_ne!(capability.encode, Validation::Verified);
            assert_ne!(capability.decode, Validation::Verified);
        }
    }
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
#[tokio::test]
async fn unavailable_encoder_retries_once_and_invalid_input_never_converts() {
    use hardware::{Backend, Device, Manager, Policy};
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("input.webm");
    media::generate_webm_fixture(&input, true, "0.3").await;
    let (backend, encoder_name, accelerator, diagnostic) = if cfg!(target_os = "macos") {
        (
            Backend::VideoToolbox,
            "h264_videotoolbox",
            "videotoolbox",
            "Cannot create compression session",
        )
    } else {
        (
            Backend::Nvidia,
            "h264_nvenc",
            "cuda",
            "No NVENC capable devices found",
        )
    };
    let executable = dir.path().join("simulated-encoder");
    let script = format!(
        "#!/bin/sh\ncase \"$*\" in\n *-encoders*) printf ' V..... {encoder_name} encoder\\n V..... libx264 encoder\\n'; exit 0;;\n *-decoders*) exit 0;;\n *-hwaccels*) printf '{accelerator}\\n'; exit 0;;\n *'null -'*) printf 'frame=2\\nprogress=end\\n'; exit 0;;\nesac\ncase \"$*\" in\n *{encoder_name}*) printf '{encoder_name}: {diagnostic}\\n' >&2; exit 1;;\nesac\nfor destination do :; done\nprintf 'owned conversion' > \"$destination\"\n"
    );
    tokio::fs::write(&executable, script).await.unwrap();
    tokio::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o700))
        .await
        .unwrap();
    let manager = Manager::new(
        Ffmpeg::new(Config {
            ffmpeg: executable,
            ..Default::default()
        })
        .unwrap(),
        Default::default(),
    )
    .unwrap();
    let devices = [Device::automatic(backend)];
    let policy = Policy {
        devices: &devices,
        allow_software: true,
    };
    let request = hardware::Request {
        codec: VideoCodec::H264,
        container: Container::Matroska,
        ..hardware_request()
    };
    let options = Encode {
        video: VideoCodec::H264,
        container: Container::Matroska,
        ..encoder()
    };
    let token = CancellationToken::new();
    let output = dir.path().join("output.mkv");
    let conversion = manager
        .convert(&input, &output, &options, request, policy, &token)
        .await
        .unwrap();
    assert_eq!(conversion.attempts, 2);
    assert!(conversion.selection.software_fallback);
    assert_eq!(
        conversion.selection.capability.device.backend,
        Backend::Software
    );
    assert_eq!(tokio::fs::read(&output).await.unwrap(), b"owned conversion");
    let invalid = dir.path().join("invalid.webm");
    tokio::fs::write(&invalid, b"invalid media").await.unwrap();
    let rejected = dir.path().join("rejected.mkv");
    assert!(
        manager
            .convert(&invalid, &rejected, &options, request, policy, &token)
            .await
            .is_err()
    );
    assert!(!tokio::fs::try_exists(&rejected).await.unwrap());
}

#[tokio::test]
async fn probe_populates_extended_media_track_metadata_and_hdr_fields() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("extended-meta.mkv");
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
            "-profile:v",
            "high",
            "-pix_fmt",
            "yuv420p",
            "-color_primaries",
            "bt2020",
            "-color_trc",
            "smpte2084",
            "-colorspace",
            "bt2020nc",
            "-x264-params",
            "colorprim=bt2020:transfer=smpte2084:colormatrix=bt2020nc",
            "-b:v",
            "200k",
            "-c:a",
            "aac",
            "-ac",
            "2",
            "-metadata:s:a:0",
            "language=por",
            "-metadata:s:v:0",
            "language=eng",
        ])
        .arg(&input)
        .status()
        .await
        .unwrap();
    assert!(status.success(), "ffmpeg fixture generation failed");

    let api = Ffmpeg::new(Config::default()).unwrap();
    let cancel = CancellationToken::new();
    let meta = api.probe(&input, &cancel).await.unwrap();
    let video = meta.tracks.iter().find(|t| t.kind == "video").unwrap();
    assert_eq!(video.width, Some(160));
    assert_eq!(video.height, Some(120));
    assert_eq!(
        video.frame_rate,
        Some(streamforge_rs::FrameRate {
            numerator: 25,
            denominator: 1
        })
    );
    assert_eq!(video.pixel_format.as_deref(), Some("yuv420p"));
    assert_eq!(video.profile.as_deref(), Some("High"));
    assert_eq!(video.language.as_deref(), Some("eng"));
    let hdr = video.hdr.as_ref().expect("HDR metadata must be mapped");
    assert!(hdr.is_hdr);
    assert_eq!(hdr.color_transfer.as_deref(), Some("smpte2084"));
    assert_eq!(hdr.color_primaries.as_deref(), Some("bt2020"));

    let audio = meta.tracks.iter().find(|t| t.kind == "audio").unwrap();
    assert_eq!(audio.channels, Some(2));
    assert_eq!(audio.channel_layout.as_deref(), Some("stereo"));
    assert_eq!(audio.language.as_deref(), Some("por"));
    assert_eq!(audio.hdr, None);
}

#[tokio::test]
async fn pcm_stream_with_events_emits_progress_and_protects_terminal_events_under_saturation() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("events.wav");
        media::write_sine_wav(&input, 48_000, 2, 48_000, 440.0).await;

        let api = Ffmpeg::new(Config::default()).unwrap();
        let cancel = CancellationToken::new();

        // 1. Concurrent consumer on a bounded queue: Started -> Progress -> Stopped.
        let (events, mut rx) = streamforge_rs::Events::channel(16).unwrap();
        let collector = tokio::spawn(async move {
            let mut emitted = Vec::new();
            while let Some(ev) = rx.recv().await {
                emitted.push(ev);
            }
            emitted
        });
        let mut sink = Vec::new();
        let stats = api
            .pcm_stream_with_events(
                &input,
                PcmStreamConfig::default(),
                &mut sink,
                &events,
                &cancel,
            )
            .await
            .unwrap();
        assert!(stats.bytes > 0);
        assert_eq!(events.failed_terminal(), 0);
        drop(events);
        let emitted = collector.await.unwrap();
        assert!(matches!(
            emitted.first(),
            Some(streamforge_rs::Event::Started)
        ));
        assert!(emitted.iter().any(|e| matches!(
            e,
            streamforge_rs::Event::Progress(p) if p.bytes_processed > 0 && p.position.is_some()
        )));
        assert!(matches!(
            emitted.last(),
            Some(streamforge_rs::Event::Stopped)
        ));

        // 2. Deterministic saturation on capacity=1 queue: hold the queue full until
        //    non-terminal Progress events are shed, then drain and confirm terminal Stopped arrives.
        let (sat_events, mut sat_rx) = streamforge_rs::Events::channel(1).unwrap();
        let sat_events_probe = sat_events.clone();
        let drain_task = tokio::spawn(async move {
            // Wait deterministically until at least one non-terminal event is shed
            // (or a short safety bound elapses) before draining.
            let deadline = tokio::time::Instant::now() + Duration::from_millis(200);
            while sat_events_probe.dropped_non_terminal() == 0
                && tokio::time::Instant::now() < deadline
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            drop(sat_events_probe);
            let mut seen_stopped = false;
            while let Some(ev) = sat_rx.recv().await {
                if matches!(ev, streamforge_rs::Event::Stopped) {
                    seen_stopped = true;
                }
            }
            seen_stopped
        });
        let mut sink2 = Vec::new();
        api.pcm_stream_with_events(
            &input,
            PcmStreamConfig::default(),
            &mut sink2,
            &sat_events,
            &cancel,
        )
        .await
        .unwrap();
        assert!(
            sat_events.dropped_non_terminal() > 0,
            "capacity=1 queue with delayed drain must deterministically shed non-terminal events"
        );
        assert_eq!(sat_events.failed_terminal(), 0);
        drop(sat_events);
        assert!(
            drain_task.await.unwrap(),
            "terminal Stopped must be delivered once saturated queue drains"
        );
    })
    .await
    .expect("pcm_stream_with_events test exceeded bounded deadline");
}
