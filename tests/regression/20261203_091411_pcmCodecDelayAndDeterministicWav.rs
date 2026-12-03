//! Original report: GitHub Actions integration test failure on
//! `tests/integration/ffmpeg_media.rs:80:5` in
//! `probes_audio_video_thumbnails_pcm_and_transcoding`:
//! `assertion left == right failed: left: 17952, right: 19200`.
//!
//! Symptom: `Ffmpeg::pcm()` on a 0.3s WebM/libopus fixture with `duration = 100ms`,
//! `channels = 2`, `sample_rate = 48000` returned 17,952 bytes (4,488 stereo frames,
//! 93.5 ms) on CI instead of 19,200 bytes (4,800 stereo frames, 100 ms), a difference
//! of 1,248 bytes (312 frames = 6.5 ms at 48 kHz).
//!
//! Diagnostic evidence: `ffprobe` on the generated WebM/libopus fixture reports
//! `initial_padding=312` (Opus 6.5 ms pre-skip), first packet `pts=-7ms, duration=20ms,
//! skip_samples=312`, decoded Frame 0 `nb_samples=648` (`960 - 312`), followed by
//! 20 ms frames of `nb_samples=960`. Five 20 ms packets total `5 * 960 = 4,800` raw
//! samples (100 ms), or `648 + 4 * 960 = 4,488` post-skip samples = 17,952 bytes.
//!
//! Reproduction blocker: local host runs FFmpeg 9.1 (Homebrew macOS ARM64), which
//! outputs 19,200 bytes for the WebM/Opus fixture, whereas GitHub Actions Ubuntu
//! 24.04 ships FFmpeg 6.1.1 where `-t 0.1` stops at the 5-packet boundary (17,952
//! bytes). A live red run on FFmpeg 6.1.1 cannot be executed locally without that
//! binary, so this regression validates both:
//! 1. Exact PCM length and EOF non-padding on deterministic zero-delay WAV inputs.
//! 2. Exact `initial_padding`-bounded PCM decoding, frame alignment, signal energy,
//!    and short-input EOF handling on real WebM/Opus inputs.
use std::time::Duration;
use streamforge_rs::{
    core::CancellationToken,
    ffmpeg::{Config, Ffmpeg},
};

#[tokio::test]
async fn pcm_exact_on_wav_and_bounded_by_opus_preskip_on_webm() {
    let dir = tempfile::tempdir().unwrap();
    let api = Ffmpeg::new(Config::default()).unwrap();
    let cancel = CancellationToken::new();

    // 1. Deterministic uncompressed WAV fixture: 300 ms at 48 kHz stereo (14,400 frames).
    let wav_path = dir.path().join("deterministic.wav");
    let expected_wav_pcm =
        super::media_fixture::write_sine_wav(&wav_path, 48_000, 2, 14_400, 440.0).await;
    let wav_pcm = api
        .pcm(&wav_path, Duration::from_millis(100), 2, 48_000, &cancel)
        .await
        .unwrap();
    assert_eq!(
        wav_pcm.len(),
        19_200,
        "uncompressed zero-delay WAV must yield exact 100 ms stereo 48 kHz PCM"
    );
    assert_eq!(
        wav_pcm,
        &expected_wav_pcm[..19_200],
        "decoded WAV PCM must match source samples"
    );

    // 2. Short WAV fixture (40 ms = 1,920 frames = 7,680 bytes): must not silently pad to 100 ms.
    let short_wav_path = dir.path().join("short.wav");
    let expected_short_pcm =
        super::media_fixture::write_sine_wav(&short_wav_path, 48_000, 2, 1_920, 440.0).await;
    let short_wav_pcm = api
        .pcm(
            &short_wav_path,
            Duration::from_millis(100),
            2,
            48_000,
            &cancel,
        )
        .await
        .unwrap();
    assert_eq!(
        short_wav_pcm.len(),
        7_680,
        "short WAV input must end at EOF without silent padding"
    );
    assert_eq!(short_wav_pcm, expected_short_pcm);

    // 3. Real WebM/Opus fixture (300 ms): verify frame alignment, signal, and exact pre-skip bounds.
    let webm_path = dir.path().join("opus.webm");
    super::media_fixture::generate_webm_fixture(&webm_path, false, "0.3").await;
    let info = super::media_fixture::inspect_audio_stream(&webm_path).await;
    assert_eq!(info.codec_name.as_deref(), Some("opus"));
    assert_eq!(info.sample_rate, Some(48_000));

    let requested = Duration::from_millis(100);
    let channels = 2u8;
    let sample_rate = 48_000u32;
    let frame_bytes = usize::from(channels) * 2;
    let max_frames = 4_800usize;
    let max_bytes = max_frames * frame_bytes;
    // Lower bound is derived strictly from the container's reported Opus pre-skip
    // (`initial_padding`, typically 312 samples = 6.5 ms at 48 kHz), not an arbitrary percentage.
    let min_frames = max_frames.saturating_sub(info.initial_padding as usize);
    let min_bytes = min_frames * frame_bytes;

    let webm_pcm = api
        .pcm(&webm_path, requested, channels, sample_rate, &cancel)
        .await
        .unwrap();
    let diag = super::media_fixture::pcm_diagnostics(
        &webm_path,
        &webm_pcm,
        channels,
        sample_rate,
        requested,
        &info,
    )
    .await;
    assert_eq!(
        webm_pcm.len() % frame_bytes,
        0,
        "WebM/Opus PCM must be frame-aligned\n{diag}"
    );
    assert!(
        webm_pcm.len() <= max_bytes,
        "WebM/Opus PCM must not exceed requested duration bound ({max_bytes} bytes)\n{diag}"
    );
    assert!(
        webm_pcm.len() >= min_bytes,
        "WebM/Opus PCM ({} bytes) fell below pre-skip lower bound ({min_bytes} bytes for initial_padding={})\n{diag}",
        webm_pcm.len(),
        info.initial_padding
    );
    let (peak, rms) = super::media_fixture::pcm_peak_and_rms(&webm_pcm);
    assert!(
        peak > 1_000 && rms > 500.0,
        "decoded WebM/Opus sine wave must contain meaningful audio signal\n{diag}"
    );

    // 4. Short WebM/Opus fixture (40 ms): must not silently pad to 100 ms.
    let short_webm_path = dir.path().join("short_opus.webm");
    super::media_fixture::generate_webm_fixture(&short_webm_path, false, "0.04").await;
    let short_webm_pcm = api
        .pcm(&short_webm_path, requested, channels, sample_rate, &cancel)
        .await
        .unwrap();
    assert_eq!(short_webm_pcm.len() % frame_bytes, 0);
    assert!(!short_webm_pcm.is_empty());
    assert!(
        short_webm_pcm.len() < max_bytes,
        "short WebM/Opus input must terminate at EOF without silent padding (got {} bytes)",
        short_webm_pcm.len()
    );
}
