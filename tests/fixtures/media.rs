//! Deterministic media fixtures and diagnostic helpers for FFmpeg tests.
#![allow(dead_code)]
use std::{f64::consts::TAU, path::Path, time::Duration};

/// Metadata inspected from the primary audio stream via `ffprobe`.
#[derive(Debug, Clone)]
pub struct AudioStreamInfo {
    pub codec_name: Option<String>,
    pub sample_rate: Option<u32>,
    pub channels: Option<u16>,
    pub initial_padding: u32,
    pub start_time: Option<f64>,
    pub duration: Option<f64>,
    pub raw_json: String,
}

/// Write a deterministic uncompressed RIFF/WAVE `pcm_s16le` sine-wave fixture
/// directly in Rust without invoking any lossy encoder.
pub async fn write_sine_wav(
    path: &Path,
    sample_rate: u32,
    channels: u16,
    frames: u32,
    frequency_hz: f64,
) -> Vec<u8> {
    let bytes_per_sample = 2u16;
    let block_align = channels * bytes_per_sample;
    let byte_rate = sample_rate * u32::from(block_align);
    let data_bytes = frames * u32::from(block_align);
    let riff_size = 36u32 + data_bytes;

    let mut wav = Vec::with_capacity((44 + data_bytes) as usize);
    wav.extend_from_slice(b"RIFF");
    wav.extend_from_slice(&riff_size.to_le_bytes());
    wav.extend_from_slice(b"WAVE");
    wav.extend_from_slice(b"fmt ");
    wav.extend_from_slice(&16u32.to_le_bytes()); // PCM fmt chunk size
    wav.extend_from_slice(&1u16.to_le_bytes()); // PCM format = 1
    wav.extend_from_slice(&channels.to_le_bytes());
    wav.extend_from_slice(&sample_rate.to_le_bytes());
    wav.extend_from_slice(&byte_rate.to_le_bytes());
    wav.extend_from_slice(&block_align.to_le_bytes());
    wav.extend_from_slice(&(bytes_per_sample * 8).to_le_bytes());
    wav.extend_from_slice(b"data");
    wav.extend_from_slice(&data_bytes.to_le_bytes());

    let mut pcm = Vec::with_capacity(data_bytes as usize);
    let amplitude = 16000.0;
    for frame in 0..frames {
        let phase = TAU * frequency_hz * (f64::from(frame) / f64::from(sample_rate));
        let sample = (phase.sin() * amplitude).round() as i16;
        let bytes = sample.to_le_bytes();
        for _ in 0..channels {
            pcm.extend_from_slice(&bytes);
        }
    }
    wav.extend_from_slice(&pcm);
    tokio::fs::write(path, &wav).await.unwrap();
    pcm
}

/// Generate a local WebM/Opus (and optionally VP8) fixture with explicit
/// single-thread limits and actionable diagnostics on failure.
pub async fn generate_webm_fixture(path: &Path, video: bool, duration: &str) {
    let mut args = vec![
        "-v",
        "error",
        "-nostdin",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=440:sample_rate=48000",
    ];
    if video {
        args.extend([
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=64x48:rate=10",
            "-c:v",
            "libvpx",
        ]);
    }
    args.extend([
        "-threads", "1", "-t", duration, "-c:a", "libopus", "-f", "webm",
    ]);
    let output = tokio::process::Command::new("ffmpeg")
        .args(&args)
        .arg(path)
        .output()
        .await
        .expect("FFmpeg executable is required for media tests");
    assert!(
        output.status.success(),
        "FFmpeg fixture generation failed\nargs: {:?}\nexit: {}\nstderr: {}",
        args,
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Inspect the primary audio stream of a media file using `ffprobe`.
pub async fn inspect_audio_stream(path: &Path) -> AudioStreamInfo {
    let args = [
        "-v",
        "error",
        "-select_streams",
        "a:0",
        "-show_streams",
        "-show_format",
        "-of",
        "json",
    ];
    let output = tokio::process::Command::new("ffprobe")
        .args(args)
        .arg(path)
        .output()
        .await
        .expect("FFprobe executable is required for media diagnostics");
    assert!(
        output.status.success(),
        "FFprobe inspection failed\nargs: {:?}\nexit: {}\nstderr: {}",
        args,
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let raw_json = String::from_utf8_lossy(&output.stdout).into_owned();
    let parsed: serde_json::Value =
        serde_json::from_str(&raw_json).expect("valid ffprobe JSON output");
    let stream = parsed
        .get("streams")
        .and_then(|s| s.as_array())
        .and_then(|arr| arr.first())
        .cloned()
        .unwrap_or(serde_json::Value::Null);
    let format = parsed
        .get("format")
        .cloned()
        .unwrap_or(serde_json::Value::Null);
    let parse_f64 = |v: Option<&serde_json::Value>| -> Option<f64> {
        v.and_then(|x| x.as_str())
            .and_then(|s| s.parse::<f64>().ok())
    };
    AudioStreamInfo {
        codec_name: stream
            .get("codec_name")
            .and_then(|v| v.as_str())
            .map(str::to_owned),
        sample_rate: stream
            .get("sample_rate")
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse::<u32>().ok()),
        channels: stream
            .get("channels")
            .and_then(|v| v.as_u64())
            .and_then(|n| u16::try_from(n).ok()),
        initial_padding: stream
            .get("initial_padding")
            .and_then(|v| v.as_u64())
            .and_then(|n| u32::try_from(n).ok())
            .unwrap_or(0),
        start_time: parse_f64(stream.get("start_time"))
            .or_else(|| parse_f64(format.get("start_time"))),
        duration: parse_f64(stream.get("duration")).or_else(|| parse_f64(format.get("duration"))),
        raw_json,
    }
}

/// Compute `(peak_abs, rms)` over signed 16-bit little-endian PCM bytes.
pub fn pcm_peak_and_rms(pcm: &[u8]) -> (i32, f64) {
    let mut peak = 0i32;
    let mut sum_sq = 0.0f64;
    let mut count = 0usize;
    for &chunk in pcm.as_chunks::<2>().0 {
        let sample = i32::from(i16::from_le_bytes(chunk));
        peak = peak.max(sample.abs());
        sum_sq += f64::from(sample) * f64::from(sample);
        count += 1;
    }
    let rms = if count > 0 {
        (sum_sq / count as f64).sqrt()
    } else {
        0.0
    };
    (peak, rms)
}

/// Build an actionable diagnostic summary for PCM assertion failures.
pub async fn pcm_diagnostics(
    path: &Path,
    pcm: &[u8],
    channels: u8,
    sample_rate: u32,
    requested: Duration,
    info: &AudioStreamInfo,
) -> String {
    let version = tokio::process::Command::new("ffmpeg")
        .arg("-version")
        .output()
        .await
        .ok()
        .map(|o| {
            String::from_utf8_lossy(&o.stdout)
                .lines()
                .next()
                .unwrap_or("unknown")
                .to_owned()
        })
        .unwrap_or_else(|| "unavailable".to_owned());
    let frame_bytes = usize::from(channels) * 2;
    let actual_frames = pcm.len() / frame_bytes;
    let (peak, rms) = pcm_peak_and_rms(pcm);
    format!(
        "ffmpeg={version}\npath={}\nrequested_duration={requested:?}, channels={channels}, sample_rate={sample_rate}\nactual_bytes={}, actual_frames={actual_frames}, frame_bytes={frame_bytes}, peak={peak}, rms={rms:.1}\nffprobe_codec={:?}, ffprobe_initial_padding={}, ffprobe_start_time={:?}, ffprobe_duration={:?}\nffprobe_json={}",
        path.display(),
        pcm.len(),
        info.codec_name,
        info.initial_padding,
        info.start_time,
        info.duration,
        info.raw_json,
    )
}
