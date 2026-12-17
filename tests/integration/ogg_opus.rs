//! Real fixtures and hostile fragmented Ogg framing; no codec implementation.
use std::time::Duration;
use streamforge_rs::{
    CancellationToken, Error,
    ffmpeg::ogg_opus::{Config, OggOpusReader, packet_samples},
};
fn page(flags: u8, granule: u64, sequence: u32, data: &[u8], laces: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(b"OggS\0");
    bytes.push(flags);
    bytes.extend_from_slice(&granule.to_le_bytes());
    bytes.extend_from_slice(&7u32.to_le_bytes());
    bytes.extend_from_slice(&sequence.to_le_bytes());
    bytes.extend_from_slice(&[0; 4]);
    bytes.push(laces.len() as u8);
    bytes.extend_from_slice(laces);
    bytes.extend_from_slice(data);
    let mut crc = 0u32;
    for byte in &bytes {
        crc ^= u32::from(*byte) << 24;
        for _ in 0..8 {
            crc = if crc & 0x80000000 != 0 {
                (crc << 1) ^ 0x04c11db7
            } else {
                crc << 1
            };
        }
    }
    bytes[22..26].copy_from_slice(&crc.to_le_bytes());
    bytes
}
fn headers() -> Vec<u8> {
    let mut head = b"OpusHead\x01\x01".to_vec();
    head.extend_from_slice(&312u16.to_le_bytes());
    head.extend_from_slice(&48000u32.to_le_bytes());
    head.extend_from_slice(&[0; 3]);
    let mut tags = b"OpusTags".to_vec();
    tags.extend_from_slice(&[0; 8]);
    [page(2, 0, 0, &head, &[19]), page(0, 0, 1, &tags, &[16])].concat()
}
fn stream() -> Vec<u8> {
    [headers(), page(4, 1200, 2, &[0xf8, 0, 0xf8, 0], &[2, 2])].concat()
}

#[test]
fn duration_validates_all_frame_codes_and_duration_limit() {
    assert_eq!(packet_samples(&[0xf8, 0]).unwrap(), 960);
    assert_eq!(packet_samples(&[0xf9, 0, 0]).unwrap(), 1920);
    assert_eq!(packet_samples(&[0xfa, 1, 0, 0]).unwrap(), 1920);
    assert_eq!(packet_samples(&[0xfb, 2, 0, 0]).unwrap(), 1920);
    assert_eq!(packet_samples(&[0x80, 0]).unwrap(), 120);
    assert!(packet_samples(&[]).is_err());
    assert!(packet_samples(&[0xfb, 0]).is_err());
    assert!(packet_samples(&[0xfb, 7, 0, 0]).is_err());
    assert!(packet_samples(&[0xfa, 10, 0]).is_err());
    assert!(packet_samples(&[0xfb, 0x42, 255]).is_err());
}
#[tokio::test]
async fn fragmented_reads_preserve_preskip_granules_and_end_trimming() {
    use tokio::io::AsyncWriteExt;
    let bytes = stream();
    let (input, mut output) = tokio::io::duplex(1);
    let writer = tokio::spawn(async move {
        for byte in bytes {
            output.write_all(&[byte]).await.unwrap();
        }
    });
    let mut reader = OggOpusReader::new(input, Config::default()).unwrap();
    let token = CancellationToken::new();
    let first = reader.next_packet(&token).await.unwrap().unwrap();
    let second = reader.next_packet(&token).await.unwrap().unwrap();
    assert_eq!(reader.info().unwrap().pre_skip, 312);
    assert_eq!(first.discard_start, 312);
    assert_eq!(first.presentation_samples(), 648);
    assert_eq!(second.discard_end, 720);
    assert_eq!(second.presentation_samples(), 240);
    assert_eq!(second.position, 648);
    assert!(reader.next_packet(&token).await.unwrap().is_none());
    writer.await.unwrap();
    assert_eq!(reader.buffered_bytes(), 0);
}
#[tokio::test]
async fn malformed_truncated_and_oversized_streams_are_terminal() {
    let token = CancellationToken::new();
    let mut bad_crc = stream();
    bad_crc[30] ^= 1;
    let mut variants = vec![
        bad_crc,
        b"Ogg".to_vec(),
        [headers(), page(4, 960, 5, &[0xf8, 0], &[2])].concat(),
    ];
    for cut in [1, 26, 40, stream().len() - 1] {
        variants.push(stream()[..cut].to_vec());
    }
    for bytes in variants {
        let mut reader = OggOpusReader::new(bytes.as_slice(), Config::default()).unwrap();
        assert!(reader.next_packet(&token).await.is_err());
        assert!(reader.next_packet(&token).await.is_err());
    }
    let bytes = [
        headers(),
        page(0, u64::MAX, 2, &[0; 255], &[255]),
        page(5, 960, 3, &[0; 255], &[255]),
    ]
    .concat();
    let mut reader = OggOpusReader::new(
        bytes.as_slice(),
        Config {
            packet_bytes: 300,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(matches!(
        reader.next_packet(&token).await,
        Err(Error::Exhausted(_))
    ));
    assert!(reader.buffered_bytes() <= 300);
}
#[tokio::test]
async fn cancellation_timeout_and_dropped_read_prevent_partial_reuse() {
    let (input, _output) = tokio::io::duplex(1);
    let mut reader = OggOpusReader::new(
        input,
        Config {
            timeout: Duration::from_millis(20),
            ..Default::default()
        },
    )
    .unwrap();
    let token = CancellationToken::new();
    assert!(matches!(
        reader.next_packet(&token).await,
        Err(Error::Timeout)
    ));
    assert!(reader.next_packet(&token).await.is_err());
    let (input, _output) = tokio::io::duplex(1);
    let mut reader = OggOpusReader::new(input, Config::default()).unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(10), reader.next_packet(&token))
            .await
            .is_err()
    );
    assert!(reader.next_packet(&token).await.is_err());
    let bytes = stream();
    let mut reader = OggOpusReader::new(bytes.as_slice(), Config::default()).unwrap();
    token.cancel();
    assert!(matches!(
        reader.next_packet(&token).await,
        Err(Error::Cancelled)
    ));
}
#[tokio::test]
async fn real_opus_durations_and_trim_match_decoded_pcm_samples() {
    let dir = tempfile::tempdir().unwrap();
    for duration in [5, 10, 20, 40, 60] {
        let path = dir.path().join(format!("audio-{duration}.ogg"));
        let output = tokio::process::Command::new("ffmpeg")
            .args([
                "-hide_banner",
                "-v",
                "error",
                "-nostdin",
                "-f",
                "lavfi",
                "-i",
                "sine=frequency=440:sample_rate=48000",
                "-t",
                "0.123",
                "-c:a",
                "libopus",
                "-frame_duration",
                &duration.to_string(),
                "-threads",
                "1",
            ])
            .arg(&path)
            .kill_on_drop(true)
            .output()
            .await
            .expect("real FFmpeg required");
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let input = tokio::fs::File::open(&path).await.unwrap();
        let mut reader = OggOpusReader::new(input, Config::default()).unwrap();
        let token = CancellationToken::new();
        let mut samples = 0u64;
        while let Some(packet) = reader.next_packet(&token).await.unwrap() {
            samples += u64::from(packet.presentation_samples());
            assert!(packet.samples <= 5760);
        }
        let decoded = tokio::process::Command::new("ffmpeg")
            .args(["-v", "error", "-nostdin", "-i"])
            .arg(&path)
            .args(["-ac", "1", "-ar", "48000", "-f", "s16le", "pipe:1"])
            .kill_on_drop(true)
            .output()
            .await
            .unwrap();
        assert!(decoded.status.success());
        assert_eq!(
            samples,
            (decoded.stdout.len() / 2) as u64,
            "frame duration {duration}"
        );
        assert_eq!(samples, 5904);
    }
}

#[tokio::test]
async fn supervised_opus_stream_delivers_bounded_packets_and_reuses_permit() {
    use streamforge_rs::ffmpeg::{Config as ProcessConfig, Ffmpeg, opus_stream};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("source.wav");
    let generated = tokio::process::Command::new("ffmpeg")
        .args([
            "-v",
            "error",
            "-nostdin",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:sample_rate=48000",
            "-t",
            "0.123",
            "-c:a",
            "pcm_s16le",
        ])
        .arg(&path)
        .kill_on_drop(true)
        .output()
        .await
        .unwrap();
    assert!(generated.status.success());
    let api = Ffmpeg::new(ProcessConfig {
        processes: 1,
        timeout: Duration::from_secs(2),
        ..Default::default()
    })
    .unwrap();
    let token = CancellationToken::new();
    let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
    let encoding = api.opus_stream(
        &path,
        opus_stream::Config {
            realtime: false,
            ..Default::default()
        },
        &sender,
        &token,
    );
    let collect = async {
        let mut count = 0;
        let mut samples = 0;
        while let Some(packet) = receiver.recv().await {
            count += 1;
            samples += packet.presentation_samples();
            if samples == 5904 {
                break;
            }
        }
        (count, samples)
    };
    let (result, (packets, samples)) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(encoding, collect)
    })
    .await
    .expect("Opus delivery deadline");
    let stats = result.unwrap();
    assert_eq!(stats.presentation_samples, 5904);
    assert_eq!(u64::from(samples), stats.presentation_samples);
    assert_eq!(packets, stats.packets);
    assert!(stats.coded_samples > stats.presentation_samples);
    drop(receiver);
    assert!(
        api.opus_stream(&path, opus_stream::Config::default(), &sender, &token)
            .await
            .is_err()
    );
    assert!(api.probe(&path, &token).await.is_ok());
    let (sender, _receiver) = tokio::sync::mpsc::channel(1);
    let cancel = CancellationToken::new();
    let encoding = api.opus_stream(
        &path,
        opus_stream::Config {
            realtime: false,
            ..Default::default()
        },
        &sender,
        &cancel,
    );
    let cancelling = async {
        tokio::time::sleep(Duration::from_millis(80)).await;
        cancel.cancel();
    };
    let (result, ()) = tokio::join!(encoding, cancelling);
    assert!(matches!(result, Err(Error::Cancelled)));
    assert!(api.probe(&path, &token).await.is_ok());
}

#[tokio::test]
async fn sequential_provider_pipe_is_incremental_and_rejects_seek() {
    use streamforge_rs::ffmpeg::{Config as ProcessConfig, Ffmpeg, opus_stream};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pipe-source.wav");
    let output = tokio::process::Command::new("ffmpeg")
        .args([
            "-v",
            "error",
            "-nostdin",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:sample_rate=48000",
            "-t",
            "0.123",
            "-c:a",
            "pcm_s16le",
        ])
        .arg(&path)
        .kill_on_drop(true)
        .output()
        .await
        .unwrap();
    assert!(output.status.success());
    let api = Ffmpeg::new(ProcessConfig {
        processes: 1,
        timeout: Duration::from_secs(2),
        ..Default::default()
    })
    .unwrap();
    let token = CancellationToken::new();
    let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
    let mut input = tokio::fs::File::open(&path).await.unwrap();
    assert!(matches!(
        api.opus_stream_reader(
            &mut input,
            opus_stream::Config {
                seek: Some(Duration::ZERO),
                ..Default::default()
            },
            &sender,
            &token
        )
        .await,
        Err(Error::Unsupported(_))
    ));
    let encoding = api.opus_stream_reader(
        &mut input,
        opus_stream::Config {
            realtime: false,
            ..Default::default()
        },
        &sender,
        &token,
    );
    let collect = async {
        let mut samples = 0;
        while let Some(packet) = receiver.recv().await {
            samples += packet.presentation_samples();
            if samples == 5904 {
                break;
            }
        }
        samples
    };
    let (result, samples) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(encoding, collect)
    })
    .await
    .unwrap();
    assert_eq!(result.unwrap().presentation_samples, 5904);
    assert_eq!(samples, 5904);
    assert!(api.probe(&path, &token).await.is_ok());
}

#[test]
fn deterministic_packet_duration_mutation_smoke() {
    let mut state = 0x1234_5678_u32;
    for length in 0..1024 {
        let mut bytes = vec![0u8; length];
        for byte in &mut bytes {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            *byte = state as u8;
        }
        if let Ok(samples) = packet_samples(&bytes) {
            assert!((120..=5760).contains(&samples));
            assert_eq!(samples % 120, 0);
        }
    }
}

#[tokio::test]
async fn live_gain_opus_stream_delivers_packets_and_reaps_children_on_cancel() {
    use std::sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    };
    use streamforge_rs::ffmpeg::{
        Config as MediaConfig, Ffmpeg,
        opus_stream::{Config as OpusConfig, FrameDuration},
    };

    let dir = tempfile::tempdir().unwrap();
    let wav = dir.path().join("tone.wav");
    // Generate 0.6s 48 kHz stereo PCM WAV fixture via real FFmpeg.
    let status = tokio::process::Command::new("ffmpeg")
        .args([
            "-hide_banner",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:sample_rate=48000:duration=0.6",
            "-ac",
            "2",
            "-y",
        ])
        .arg(&wav)
        .status()
        .await
        .expect("ffmpeg required");
    assert!(status.success());

    let api = Ffmpeg::new(MediaConfig {
        timeout: Duration::from_secs(10),
        processes: 2,
        ..Default::default()
    })
    .unwrap();
    let gain_bits = Arc::new(AtomicU32::new(0.5_f32.to_bits()));
    let gain_reader = Arc::clone(&gain_bits);
    let gain_fn = Arc::new(move || f32::from_bits(gain_reader.load(Ordering::Relaxed)));

    let token = CancellationToken::new();
    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    let enc_task = tokio::spawn({
        let api = api.clone();
        let wav = wav.clone();
        let token = token.clone();
        async move {
            api.opus_stream_live_gain(
                &wav,
                OpusConfig {
                    channels: 2,
                    bit_rate: 64_000,
                    frame_duration: FrameDuration::Ms20,
                    threads: 1,
                    realtime: false,
                    ..Default::default()
                },
                gain_fn,
                &tx,
                &token,
            )
            .await
        }
    });

    let mut received = 0usize;
    while let Some(pkt) = rx.recv().await {
        assert!(!pkt.data.is_empty());
        received += 1;
        if received == 5 {
            gain_bits.store(0.25_f32.to_bits(), Ordering::Relaxed);
        }
    }
    let stats = enc_task.await.unwrap().unwrap();
    assert!(received >= 20, "expected >= 20 20ms frames, got {received}");
    assert_eq!(stats.packets, received as u64);
    assert_eq!(api.resources().owned_child_handles, 0);

    // Verify cancellation mid-stream cleanly stops and reaps both FFmpeg children.
    let cancel = CancellationToken::new();
    let (tx2, mut rx2) = tokio::sync::mpsc::channel(4);
    let cancel_task = tokio::spawn({
        let api = api.clone();
        let cancel = cancel.clone();
        async move {
            api.opus_stream_live_gain(
                &wav,
                OpusConfig {
                    channels: 2,
                    bit_rate: 64_000,
                    frame_duration: FrameDuration::Ms20,
                    threads: 1,
                    realtime: false,
                    ..Default::default()
                },
                Arc::new(|| 1.0),
                &tx2,
                &cancel,
            )
            .await
        }
    });
    assert!(rx2.recv().await.is_some());
    cancel.cancel();
    drop(rx2);
    let res = tokio::time::timeout(Duration::from_secs(5), cancel_task)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(res, Err(Error::Cancelled)));
    assert_eq!(api.resources().owned_child_handles, 0);
    assert_eq!(api.resources().admitted_operation_permits, 0);
}

#[cfg(unix)]
#[tokio::test]
async fn live_gain_propagates_pcm_decoder_and_encoder_failures_after_partial_playback() {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::Arc;
    use streamforge_rs::ffmpeg::{
        Config as MediaConfig, Ffmpeg,
        opus_stream::{Config as OpusConfig, FrameDuration},
    };

    let dir = tempfile::tempdir().unwrap();
    let wav = dir.path().join("tone.wav");
    let status = tokio::process::Command::new("ffmpeg")
        .args([
            "-hide_banner",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:sample_rate=48000:duration=0.6",
            "-ac",
            "2",
            "-ar",
            "48000",
            "-c:a",
            "pcm_s16le",
            "-y",
        ])
        .arg(&wav)
        .status()
        .await
        .expect("ffmpeg required");
    assert!(status.success());

    // 1. Wrapper where the PCM decoder emits 15 valid 20ms stereo frames (3840 * 15 bytes)
    //    and then exits non-zero, while the Opus encoder runs real ffmpeg and exits 0.
    let failing_decoder = dir.path().join("fail_decoder.sh");
    tokio::fs::write(
        &failing_decoder,
        "#!/bin/sh\nfor arg in \"$@\"; do\n  if [ \"$arg\" = \"s16le\" ]; then\n    # Check whether s16le is output (decoder) or input (encoder)\n    :\n  fi\ndone\ncase \"$*\" in\n  *\"-c:a libopus\"*)\n    exec ffmpeg \"$@\"\n    ;;\n  *)\n    # Emit 15 stereo 48kHz 20ms PCM frames (57600 bytes) then fail\n    dd if=/dev/zero bs=3840 count=15 2>/dev/null\n    echo \"simulated decoder failure\" >&2\n    exit 1\n    ;;\nesac\n",
    )
    .await
    .unwrap();
    let mut perms = tokio::fs::metadata(&failing_decoder)
        .await
        .unwrap()
        .permissions();
    perms.set_mode(0o755);
    tokio::fs::set_permissions(&failing_decoder, perms)
        .await
        .unwrap();

    let dec_api = Ffmpeg::new(MediaConfig {
        ffmpeg: failing_decoder,
        processes: 2,
        timeout: Duration::from_secs(10),
        ..Default::default()
    })
    .unwrap();
    let cancel = CancellationToken::new();
    let (tx, mut rx) = tokio::sync::mpsc::channel(16);
    let task = tokio::spawn({
        let api = dec_api.clone();
        let wav = wav.clone();
        let cancel = cancel.clone();
        async move {
            api.opus_stream_live_gain(
                &wav,
                OpusConfig {
                    channels: 2,
                    bit_rate: 64_000,
                    frame_duration: FrameDuration::Ms20,
                    threads: 1,
                    realtime: false,
                    ..Default::default()
                },
                Arc::new(|| 1.0),
                &tx,
                &cancel,
            )
            .await
        }
    });
    let mut received = 0usize;
    while rx.recv().await.is_some() {
        received += 1;
    }
    let result = task.await.unwrap();
    assert!(
        received > 0,
        "must have delivered partial packets before decoder failed"
    );
    assert!(
        matches!(result, Err(Error::Provider(_))),
        "PCM decoder failure after partial playback must propagate as Error::Provider, got: {result:?}"
    );
    assert_eq!(dec_api.resources().admitted_operation_permits, 0);
    assert_eq!(dec_api.resources().owned_child_handles, 0);

    // 2. Wrapper where the Opus encoder emits partial Ogg/Opus packets then exits non-zero.
    let failing_encoder = dir.path().join("fail_encoder.sh");
    tokio::fs::write(
        &failing_encoder,
        "#!/bin/sh\ncase \"$*\" in\n  *\"-c:a libopus\"*)\n    ffmpeg \"$@\" | head -c 4096\n    echo \"simulated encoder failure\" >&2\n    exit 1\n    ;;\n  *)\n    exec ffmpeg \"$@\"\n    ;;\nesac\n",
    )
    .await
    .unwrap();
    let mut perms = tokio::fs::metadata(&failing_encoder)
        .await
        .unwrap()
        .permissions();
    perms.set_mode(0o755);
    tokio::fs::set_permissions(&failing_encoder, perms)
        .await
        .unwrap();

    let enc_api = Ffmpeg::new(MediaConfig {
        ffmpeg: failing_encoder,
        processes: 2,
        timeout: Duration::from_secs(10),
        ..Default::default()
    })
    .unwrap();
    let cancel2 = CancellationToken::new();
    let (tx2, mut rx2) = tokio::sync::mpsc::channel(16);
    let task2 = tokio::spawn({
        let api = enc_api.clone();
        let cancel = cancel2.clone();
        async move {
            api.opus_stream_live_gain(
                &wav,
                OpusConfig {
                    channels: 2,
                    bit_rate: 64_000,
                    frame_duration: FrameDuration::Ms20,
                    threads: 1,
                    realtime: false,
                    ..Default::default()
                },
                Arc::new(|| 1.0),
                &tx2,
                &cancel,
            )
            .await
        }
    });
    let mut received2 = 0usize;
    while rx2.recv().await.is_some() {
        received2 += 1;
    }
    let result2 = task2.await.unwrap();
    assert!(
        result2.is_err(),
        "Opus encoder failure after {received2} partial packets must not look like clean EOF"
    );
    assert!(!matches!(result2, Err(Error::Cancelled)));
    assert_eq!(enc_api.resources().admitted_operation_permits, 0);
    assert_eq!(enc_api.resources().owned_child_handles, 0);
}
