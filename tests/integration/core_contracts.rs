//! Core contract integration tests.
use std::{sync::Arc, time::Duration};
use streamforge_rs::core::*;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

#[test]
fn reservations_bound_concurrent_admission_and_release_on_drop() {
    let budget = Budget::new("test", 32);
    let barrier = Arc::new(std::sync::Barrier::new(9));
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let budget = budget.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                let permit = budget.reserve(4).unwrap();
                barrier.wait();
                barrier.wait();
                drop(permit);
            })
        })
        .collect();
    barrier.wait();
    assert_eq!(budget.used(), 32);
    assert!(budget.reserve(1).is_err());
    barrier.wait();
    for thread in threads {
        thread.join().unwrap();
    }
    assert_eq!(budget.used(), 0);
    assert!(budget.reserve(u64::MAX).is_err());
}
#[tokio::test(start_paused = true)]
async fn event_backpressure_is_cancelled() {
    assert!(Events::channel(0).is_err());
    assert!(Events::channel(usize::MAX).is_err());
    let (events, mut rx) = Events::channel(1).unwrap();
    let cancel = CancellationToken::new();
    events.send(Event::Started, &cancel).await.unwrap();
    assert!(
        tokio::time::timeout(
            Duration::from_millis(10),
            events.send(Event::Stopped, &cancel)
        )
        .await
        .is_err()
    );
    cancel.cancel();
    assert!(matches!(
        events.send(Event::Stopped, &cancel).await,
        Err(Error::Cancelled)
    ));
    assert_eq!(rx.recv().await, Some(Event::Started));
}
#[tokio::test]
async fn shutdown_joins_workers_and_surfaces_errors() {
    let budget = Budget::new("workers", 1);
    let permit = budget.reserve(1).unwrap();
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let mut session = Session::new(1);
    session
        .spawn(move |cancel| async move {
            let _permit = permit;
            let _ = started_tx.send(());
            cancel.cancelled().await;
            Ok(())
        })
        .unwrap();
    started_rx.await.unwrap();
    assert!(session.spawn(|_| async { Ok(()) }).is_err());
    session.shutdown(Duration::from_secs(5)).await.unwrap();
    assert_eq!(budget.used(), 0);
    let mut session = Session::new(1);
    session
        .spawn(|_| async { Err(Error::Invalid("failure".into())) })
        .unwrap();
    assert!(matches!(
        session.shutdown(Duration::from_secs(5)).await,
        Err(Error::Invalid(_))
    ));
}
#[tokio::test(start_paused = true)]
async fn deadlines_abort_unresponsive_work() {
    let mut session = Session::new(1);
    session
        .spawn(|_| async { std::future::pending().await })
        .unwrap();
    assert!(matches!(
        session.shutdown(Duration::from_millis(10)).await,
        Err(Error::Timeout)
    ));
    let cancel = CancellationToken::new();
    assert!(matches!(
        bounded::<()>(&cancel, Duration::from_millis(10), std::future::pending()).await,
        Err(Error::Timeout)
    ));
}
#[tokio::test]
async fn local_file_reader_seeks_and_preserves_user_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixture");
    tokio::fs::write(&path, b"streamforge").await.unwrap();
    let source = Source::Local(path.clone());
    let cancel = CancellationToken::new();
    let opened = LocalProvider.open(&source, &cancel).await.unwrap();
    assert_eq!(opened.capabilities.length, Some(11));
    let Reader::Seekable(mut reader) = opened.reader else {
        panic!("seekable file")
    };
    reader.seek(std::io::SeekFrom::Start(6)).await.unwrap();
    let mut bytes = Vec::new();
    reader.read_to_end(&mut bytes).await.unwrap();
    assert_eq!(bytes, b"forge");
    drop(reader);
    assert!(path.exists());
    cancel.cancel();
    assert!(matches!(
        LocalProvider.open(&source, &cancel).await,
        Err(Error::Cancelled)
    ));
}

#[tokio::test]
async fn oversized_deadlines_return_errors_without_panicking() {
    let cancel = CancellationToken::new();
    assert!(matches!(
        bounded(&cancel, Duration::MAX, async { Ok(()) }).await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        Session::new(0).shutdown(Duration::MAX).await,
        Err(Error::Invalid(_))
    ));
}

#[tokio::test]
async fn session_reaps_completed_tasks_and_reuses_active_slots() {
    let mut session = Session::new(2);
    for iteration in 0..8 {
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        session
            .spawn(move |_| async move {
                let _ = done_tx.send(iteration);
                Ok(())
            })
            .unwrap();
        assert_eq!(done_rx.await.unwrap(), iteration);
        tokio::task::yield_now().await;
        // Wait until the spawned task has finished so reap can reclaim its slot.
        for _ in 0..64 {
            if session.active_tasks() == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(session.active_tasks(), 0);
    }
    session.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test]
async fn session_preserves_reaped_errors_and_panics_with_bounded_history() {
    let mut session = Session::new(1);
    for i in 0..80u32 {
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        session
            .spawn(move |_| async move {
                let _ = done_tx.send(());
                if i == 0 {
                    panic!("intentional test panic");
                }
                Err(Error::Invalid(format!("err-{i}")))
            })
            .unwrap();
        let _ = done_rx.await;
        for _ in 0..128 {
            if session.active_tasks() == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
    }
    let errors = session.take_errors();
    assert_eq!(errors.len(), 64);
    assert!(matches!(errors[0], Error::Task));
    assert_eq!(session.dropped_errors(), 16);
    session.shutdown(Duration::from_secs(2)).await.unwrap();
}

#[tokio::test]
async fn cancelled_session_shutdown_leaves_no_detached_tasks() {
    let budget = Budget::new("detached-check", 2);
    let mut session = Session::new(2);
    let (tx1, rx1) = tokio::sync::oneshot::channel();
    let (tx2, rx2) = tokio::sync::oneshot::channel();
    let p1 = budget.reserve(1).unwrap();
    let p2 = budget.reserve(1).unwrap();
    session
        .spawn(move |_| async move {
            let _permit = p1;
            let _ = tx1.send(());
            std::future::pending::<()>().await;
            Ok(())
        })
        .unwrap();
    session
        .spawn(move |_| async move {
            let _permit = p2;
            let _ = tx2.send(());
            std::future::pending::<()>().await;
            Ok(())
        })
        .unwrap();
    rx1.await.unwrap();
    rx2.await.unwrap();
    assert_eq!(budget.used(), 2);

    // Cancel the shutdown future itself before its timeout elapses.
    let shutdown_fut = session.shutdown(Duration::from_secs(30));
    let _ = tokio::time::timeout(Duration::from_millis(20), shutdown_fut).await;

    // Both tasks must have been aborted when the shutdown future dropped.
    for _ in 0..100 {
        if budget.used() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(budget.used(), 0);
}

#[tokio::test]
async fn expanded_events_shed_only_non_terminal_and_protect_terminal() {
    let (events, mut rx) = Events::channel(1).unwrap();
    let cancel = CancellationToken::new();

    // Fill the single slot with a buffering event.
    assert!(
        events
            .try_send(Event::Buffering(BufferingEvent {
                buffered_bytes: 1024,
                target_bytes: Some(4096),
                ready: false,
            }))
            .unwrap()
    );
    // Additional non-terminal progress event is shed, not silently ignored.
    assert!(
        !events
            .try_send(Event::Progress(ProgressEvent {
                position: Some(Duration::from_millis(500)),
                duration: Some(Duration::from_secs(10)),
                bytes_processed: 2048,
            }))
            .unwrap()
    );
    assert_eq!(events.dropped_non_terminal(), 1);

    // Terminal events must NEVER be silently dropped by try_send.
    assert!(matches!(
        events.try_send(Event::Stopped),
        Err(Error::Exhausted(_))
    ));
    assert!(matches!(
        events.try_send(Event::Failed(FailureEvent {
            category: FailureCategory::Timeout,
            message: "timed out".into(),
            terminal: true,
        })),
        Err(Error::Exhausted(_))
    ));
    assert_eq!(events.dropped_non_terminal(), 1);

    // Drain slot and verify lossless terminal send succeeds.
    assert!(matches!(rx.recv().await, Some(Event::Buffering(_))));
    events
        .send(
            Event::QualityChanged(QualityChangeEvent {
                previous_bitrate_bps: Some(2_000_000),
                bitrate_bps: Some(1_200_000),
                width: Some(1280),
                height: Some(720),
                reason: "congestion".into(),
            }),
            &cancel,
        )
        .await
        .unwrap();
    assert!(matches!(rx.recv().await, Some(Event::QualityChanged(_))));
    events.send(Event::Stopped, &cancel).await.unwrap();
    assert_eq!(rx.recv().await, Some(Event::Stopped));
}
