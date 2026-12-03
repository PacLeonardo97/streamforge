//! Original report: "avoid unbounded active session maps/tasks."
//! Symptom: admission without limits can retain unlimited session state and workers.
//! Expected: session/task limits reject excess work and shutdown releases admission.
//! Conditions: generated legal torrent, one engine slot, one owned task slot.
//! Reproduction blocker: StreamForge had no previous implementation at report time;
//! no red baseline is claimed. Reference application code was not copied/executed.
use std::time::Duration;
use streamforge_rs::{
    CancellationToken, Session,
    torrent::{Config, Engine},
};
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sessions_and_tasks_require_admission_and_release_on_shutdown() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("generated.bin");
    tokio::fs::write(&path, vec![17; 65536]).await.unwrap();
    let bytes = super::fixture::metadata(&path).await;
    let token = CancellationToken::new();
    let engine = Engine::new(Config {
        sessions: 1,
        ..Config::default()
    })
    .unwrap();
    let first = engine
        .open_bytes(bytes.clone(), vec![], &token)
        .await
        .unwrap();
    assert!(
        engine
            .open_bytes(bytes.clone(), vec![], &token)
            .await
            .is_err()
    );
    first.shutdown().await;
    assert_eq!(engine.reserved_bytes(), 0);
    engine
        .open_bytes(bytes, vec![], &token)
        .await
        .unwrap()
        .shutdown()
        .await;
    let mut owner = Session::new(1);
    owner
        .spawn(|cancel| async move {
            cancel.cancelled().await;
            Ok(())
        })
        .unwrap();
    assert!(owner.spawn(|_| async { Ok(()) }).is_err());
    owner.shutdown(Duration::from_secs(1)).await.unwrap();
}
