//! Regression: terminal event delivery must never deadlock under backpressure.
//!
//! Reported bug:
//! Linux x86_64 and Linux ARM64 CI jobs hung indefinitely in
//! `pcm_stream_with_events_emits_progress_and_protects_terminal_events_under_saturation`
//! because `pcm_stream_with_events` filled the bounded `Events` channel with
//! `Progress` events and then awaited `events.send(Event::Stopped, cancel)` with
//! no deadline while holding the FFmpeg process permit and before any consumer
//! drained the channel. The same unbounded terminal wait also existed in
//! `webrtc::pipeline::recover_with_events`.
//!
//! Expected behavior:
//! - Terminal event delivery respects both cancellation and an explicit bounded
//!   deadline so slow or absent consumers can never hang media operations.
//! - Non-terminal events continue to shed with `dropped_non_terminal()` accounting.
//! - Failed terminal deliveries are explicitly observable via `failed_terminal()`
//!   and never silently discarded.
//! - Original media errors are never masked by secondary notification failures.
//! - Subprocesses and concurrency permits are released before terminal event waits.

use std::time::Duration;

use streamforge_rs::core::{
    CancellationToken, Error, Event, Events, FailureCategory, FailureEvent,
};
use streamforge_rs::ffmpeg::{Config, Ffmpeg, PcmStreamConfig};

use super::media_fixture;

#[tokio::test]
async fn absent_consumer_with_saturated_channel_does_not_deadlock_and_releases_permit() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("absent-consumer.wav");
    media_fixture::write_sine_wav(&input, 48_000, 2, 24_000, 440.0).await;

    let api = Ffmpeg::new(Config {
        processes: 1,
        timeout: Duration::from_millis(400),
        ..Config::default()
    })
    .unwrap();
    let cancel = CancellationToken::new();

    // Capacity=1 channel never drained: terminal `Stopped` times out cleanly after
    // `event_timeout`, increments `failed_terminal()`, and releases the process permit.
    let (events, _rx) = Events::channel(1).unwrap();
    let mut sink = Vec::new();
    let stats = tokio::time::timeout(
        Duration::from_secs(5),
        api.pcm_stream_with_events(
            &input,
            PcmStreamConfig::default(),
            &mut sink,
            &events,
            &cancel,
        ),
    )
    .await
    .expect("pcm_stream_with_events must not deadlock when event consumer is absent")
    .unwrap();

    assert!(stats.bytes > 0);
    assert!(events.dropped_non_terminal() > 0);
    assert_eq!(
        events.failed_terminal(),
        1,
        "timed-out terminal Stopped must be explicitly accounted"
    );

    // Process permit must have been released so a subsequent operation succeeds immediately.
    let mut sink2 = Vec::new();
    let stats2 = tokio::time::timeout(
        Duration::from_secs(5),
        api.pcm_stream(&input, PcmStreamConfig::default(), &mut sink2, &cancel),
    )
    .await
    .expect("process permit must be released after terminal event timeout")
    .unwrap();
    assert_eq!(stats2, stats);
}

#[tokio::test]
async fn disconnected_consumer_completes_without_deadlock_and_preserves_original_error() {
    let dir = tempfile::tempdir().unwrap();
    let valid = dir.path().join("valid.wav");
    media_fixture::write_sine_wav(&valid, 48_000, 2, 12_000, 440.0).await;
    let invalid = dir.path().join("corrupt.wav");
    tokio::fs::write(&invalid, b"not a valid wav")
        .await
        .unwrap();

    let api = Ffmpeg::new(Config {
        processes: 1,
        timeout: Duration::from_millis(400),
        ..Config::default()
    })
    .unwrap();
    let cancel = CancellationToken::new();

    // Disconnected consumer on successful stream: completes cleanly and records failed_terminal.
    let (events_ok, rx_ok) = Events::channel(1).unwrap();
    drop(rx_ok);
    let mut sink = Vec::new();
    let stats = tokio::time::timeout(
        Duration::from_secs(5),
        api.pcm_stream_with_events(
            &valid,
            PcmStreamConfig::default(),
            &mut sink,
            &events_ok,
            &cancel,
        ),
    )
    .await
    .expect("disconnected consumer must not block")
    .unwrap();
    assert!(stats.bytes > 0);
    assert_eq!(events_ok.failed_terminal(), 1);

    // Saturated absent consumer on failing stream must preserve original Provider error
    // and release the process permit.
    let (events_err, _rx_err) = Events::channel(1).unwrap();
    assert!(events_err.try_send(Event::Started).unwrap());
    let mut sink_err = Vec::new();
    let err = tokio::time::timeout(
        Duration::from_secs(5),
        api.pcm_stream_with_events(
            &invalid,
            PcmStreamConfig::default(),
            &mut sink_err,
            &events_err,
            &cancel,
        ),
    )
    .await
    .expect("failing stream with saturated queue must not deadlock")
    .unwrap_err();
    assert_eq!(
        FailureCategory::from_error(&err),
        FailureCategory::Provider,
        "original FFmpeg provider error must not be masked, got: {err:?}"
    );
    assert_eq!(events_err.failed_terminal(), 1);

    // Permit must be reusable after failure + terminal event timeout.
    let mut sink_after = Vec::new();
    let after = tokio::time::timeout(
        Duration::from_secs(5),
        api.pcm_stream(&valid, PcmStreamConfig::default(), &mut sink_after, &cancel),
    )
    .await
    .expect("permit must be released after failure")
    .unwrap();
    assert_eq!(after, stats);
}

#[tokio::test]
async fn normal_and_slow_consumers_receive_stopped_and_failed_terminal_events() {
    let dir = tempfile::tempdir().unwrap();
    let valid = dir.path().join("slow-valid.wav");
    media_fixture::write_sine_wav(&valid, 48_000, 2, 24_000, 440.0).await;
    let invalid = dir.path().join("slow-invalid.wav");
    tokio::fs::write(&invalid, b"not media").await.unwrap();

    let api = Ffmpeg::new(Config {
        processes: 1,
        timeout: Duration::from_secs(5),
        ..Config::default()
    })
    .unwrap();
    let cancel = CancellationToken::new();

    // Slow consumer on capacity=1 channel must still receive terminal Stopped.
    let (events, mut rx) = Events::channel(1).unwrap();
    let consumer = tokio::spawn(async move {
        let mut received = Vec::new();
        while let Some(ev) = rx.recv().await {
            received.push(ev);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        received
    });

    let mut sink = Vec::new();
    tokio::time::timeout(
        Duration::from_secs(10),
        api.pcm_stream_with_events(
            &valid,
            PcmStreamConfig::default(),
            &mut sink,
            &events,
            &cancel,
        ),
    )
    .await
    .expect("slow consumer must complete")
    .unwrap();
    assert_eq!(events.failed_terminal(), 0);
    drop(events);
    let received = consumer.await.unwrap();
    assert!(
        received.iter().any(|e| matches!(e, Event::Stopped)),
        "slow consumer must receive terminal Stopped, got: {received:?}"
    );

    // Normal consumer on failing stream receives terminal Failed.
    let (events_fail, mut rx_fail) = Events::channel(4).unwrap();
    let fail_consumer = tokio::spawn(async move {
        let mut received = Vec::new();
        while let Some(ev) = rx_fail.recv().await {
            received.push(ev);
        }
        received
    });
    let mut sink_fail = Vec::new();
    let err = tokio::time::timeout(
        Duration::from_secs(10),
        api.pcm_stream_with_events(
            &invalid,
            PcmStreamConfig::default(),
            &mut sink_fail,
            &events_fail,
            &cancel,
        ),
    )
    .await
    .expect("failing stream must complete")
    .unwrap_err();
    assert!(matches!(err, Error::Provider(_)));
    assert_eq!(events_fail.failed_terminal(), 0);
    drop(events_fail);
    let fail_received = fail_consumer.await.unwrap();
    assert!(
        fail_received.iter().any(|e| matches!(
            e,
            Event::Failed(f) if f.terminal && f.category == FailureCategory::Provider
        )),
        "consumer must receive terminal Failed event, got: {fail_received:?}"
    );
}

#[tokio::test]
async fn terminal_event_delivery_respects_cancellation_and_deadline_directly() {
    let (events, _rx) = Events::channel(1).unwrap();
    assert!(events.try_send(Event::Started).unwrap());

    // 1. Explicit deadline expiration on full channel returns Error::Timeout and increments failed_terminal.
    let cancel = CancellationToken::new();
    let timeout_res = tokio::time::timeout(
        Duration::from_secs(2),
        events.send_with_timeout(Event::Stopped, Duration::from_millis(50), &cancel),
    )
    .await
    .expect("send_with_timeout must terminate at deadline");
    assert!(matches!(timeout_res, Err(Error::Timeout)));
    assert_eq!(events.failed_terminal(), 1);

    // 2. Cancellation during terminal send unblocks immediately with Error::Cancelled.
    let cancel_mid = CancellationToken::new();
    let trigger = cancel_mid.clone();
    let canceller = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        trigger.cancel();
    });
    let started = std::time::Instant::now();
    let cancel_res = events
        .send_terminal(
            Event::Failed(FailureEvent {
                category: FailureCategory::Provider,
                message: "boom".into(),
                terminal: true,
            }),
            Duration::from_secs(10),
            &cancel_mid,
        )
        .await;
    canceller.await.unwrap();
    assert!(matches!(cancel_res, Err(Error::Cancelled)));
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "cancellation must interrupt terminal wait promptly"
    );
    assert_eq!(events.failed_terminal(), 2);

    // 3. Already-cancelled token still delivers terminal event non-blockingly if capacity exists.
    let (events_free, mut rx_free) = Events::channel(2).unwrap();
    let already_cancelled = CancellationToken::new();
    already_cancelled.cancel();
    events_free
        .send_terminal(
            Event::Failed(FailureEvent {
                category: FailureCategory::Cancelled,
                message: "cancelled".into(),
                terminal: true,
            }),
            Duration::from_millis(50),
            &already_cancelled,
        )
        .await
        .unwrap();
    assert_eq!(events_free.failed_terminal(), 0);
    assert!(matches!(
        rx_free.try_recv(),
        Ok(Event::Failed(FailureEvent {
            category: FailureCategory::Cancelled,
            terminal: true,
            ..
        }))
    ));
}

#[cfg(feature = "webrtc")]
#[tokio::test]
async fn webrtc_recover_with_events_does_not_deadlock_when_event_queue_is_saturated() {
    use streamforge_rs::webrtc::pipeline::{RecoveryPolicy, recover_with_events};

    let (events, _rx) = Events::channel(1).unwrap();
    assert!(events.try_send(Event::Started).unwrap());
    let cancel = CancellationToken::new();

    let policy = RecoveryPolicy {
        max_attempts: 2,
        initial_delay: Duration::from_millis(5),
        max_delay: Duration::from_millis(10),
    };
    let err = tokio::time::timeout(
        Duration::from_secs(5),
        recover_with_events(policy, &events, &cancel, |_attempt, _tok| async {
            Err::<(), Error>(Error::Provider("upstream failed".into()))
        }),
    )
    .await
    .expect("recover_with_events must not deadlock on saturated queue")
    .unwrap_err();
    assert!(matches!(err, Error::Provider(_)));
    assert_eq!(events.failed_terminal(), 1);
}
