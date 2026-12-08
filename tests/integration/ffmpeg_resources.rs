//! Resource observations use real local FFmpeg/FFprobe, never an OS-alive claim.
#[path = "../fixtures/media.rs"]
mod media;
use std::time::Duration;
use streamforge_rs::{
    CancellationToken, Error,
    ffmpeg::{Config, Ffmpeg, PcmStreamConfig},
};
async fn running(api: &Ffmpeg) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while api.resources().owned_child_handles == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn completed_children_and_failures_are_shared_and_reaped() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixture.webm");
    media::generate_webm_fixture(&path, true, "0.2").await;
    let api = Ffmpeg::new(Config::default()).unwrap();
    let clone = api.clone();
    let cancel = CancellationToken::new();
    clone.probe(&path, &cancel).await.unwrap();
    api.pcm_stream(
        &path,
        PcmStreamConfig::default(),
        &mut tokio::io::sink(),
        &cancel,
    )
    .await
    .unwrap();
    let invalid = dir.path().join("invalid.webm");
    tokio::fs::write(&invalid, b"invalid media").await.unwrap();
    assert!(clone.probe(&invalid, &cancel).await.is_err());
    let stats = api.resources();
    assert_eq!(stats, clone.resources());
    assert_eq!(stats.started, 3);
    assert_eq!(stats.reaped, stats.started);
    assert_eq!(stats.failed, 1);
    assert_eq!(stats.owned_child_handles, 0);
    assert_eq!(stats.admitted_operation_permits, 0);
    assert_eq!(stats.reaping_unconfirmed, 0);
}
#[tokio::test]
async fn blocked_sink_timeout_reaps_and_releases_admission() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixture.webm");
    media::generate_webm_fixture(&path, true, "0.2").await;
    let api = Ffmpeg::new(Config {
        timeout: Duration::from_secs(2),
        processes: 1,
        ..Default::default()
    })
    .unwrap();
    let (mut sink, _reader) = tokio::io::duplex(16);
    assert!(matches!(
        api.pcm_stream(
            &path,
            PcmStreamConfig::default(),
            &mut sink,
            &CancellationToken::new()
        )
        .await,
        Err(Error::Timeout)
    ));
    let stats = api.resources();
    assert_eq!(stats.timed_out, 1);
    assert_eq!(stats.started, stats.reaped);
    assert_eq!(stats.admitted_operation_permits, 0);
    api.pcm_stream(
        &path,
        PcmStreamConfig::default(),
        &mut tokio::io::sink(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();
}
#[tokio::test]
async fn cancellation_and_abandonment_have_distinct_reaping_evidence() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixture.webm");
    media::generate_webm_fixture(&path, true, "0.2").await;
    let api = Ffmpeg::new(Config {
        processes: 1,
        ..Default::default()
    })
    .unwrap();
    let cancel = CancellationToken::new();
    let clone = api.clone();
    let input = path.clone();
    let token = cancel.clone();
    let first = tokio::spawn(async move {
        let (mut sink, _reader) = tokio::io::duplex(16);
        clone
            .pcm_stream(&input, PcmStreamConfig::default(), &mut sink, &token)
            .await
    });
    running(&api).await;
    assert_eq!(api.resources().admitted_operation_permits, 1);
    let clone = api.clone();
    let input = path.clone();
    let waiting = tokio::spawn(async move { clone.probe(&input, &CancellationToken::new()).await });
    tokio::task::yield_now().await;
    assert_eq!(api.resources().started, 1);
    cancel.cancel();
    assert!(matches!(first.await.unwrap(), Err(Error::Cancelled)));
    waiting.await.unwrap().unwrap();
    assert_eq!(api.resources().cancelled, 1);
    assert_eq!(api.resources().reaped, 2);
    let clone = api.clone();
    let abandoned = tokio::spawn(async move {
        let (mut sink, _reader) = tokio::io::duplex(16);
        clone
            .pcm_stream(
                &path,
                PcmStreamConfig::default(),
                &mut sink,
                &CancellationToken::new(),
            )
            .await
    });
    running(&api).await;
    abandoned.abort();
    assert!(abandoned.await.unwrap_err().is_cancelled());
    let stats = api.resources();
    assert_eq!(stats.started, 3);
    assert_eq!(stats.reaped, 2);
    assert_eq!(stats.reaping_unconfirmed, 1);
    assert_eq!(stats.owned_child_handles, 0);
    assert_eq!(stats.admitted_operation_permits, 0);
}
