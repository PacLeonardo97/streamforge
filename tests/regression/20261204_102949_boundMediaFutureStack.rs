//! Integration finding: SoundBot Clippy rejects StreamForge media futures above
//! 16 KiB, propagated into HTTP handlers and playback orchestration. Two inline
//! pipe capture buffers inflate every parent future even before processes start.
//! Expected: process pipes remain bounded without embedding their buffers in the
//! consumer's task state. Reproduce with a configured probe/thumbnail future;
//! no executable, network or fixture is required to measure its retained state.

#[test]
fn media_futures_do_not_embed_pipe_capture_buffers() {
    use std::{path::Path, time::Duration};
    use streamforge_rs::{
        CancellationToken,
        ffmpeg::{Config, Ffmpeg},
    };
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _entered = runtime.enter();
    let api = Ffmpeg::new(Config::default()).unwrap();
    let token = CancellationToken::new();
    let probe = api.probe(Path::new("fixture.webm"), &token);
    let thumbnail = api.thumbnail(Path::new("fixture.webm"), Duration::ZERO, 32, &token);
    assert!(
        std::mem::size_of_val(&probe) <= 8192,
        "probe retains {} bytes",
        std::mem::size_of_val(&probe)
    );
    assert!(
        std::mem::size_of_val(&thumbnail) <= 8192,
        "thumbnail retains {} bytes",
        std::mem::size_of_val(&thumbnail)
    );
}
