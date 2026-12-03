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
