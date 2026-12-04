//! Original report: GitHub Actions ffmpeg_media::probes_audio_video_thumbnails_pcm_and_transcoding
//! returned Ok(()) on its second conversion to an existing output (reported line 127).
//! Expected: reject existing destinations without changing bytes; simultaneous
//! conversions must publish at most one complete file. Keep FFmpeg -n, propagate
//! filesystem errors, and preserve unrelated files on failure/cancellation.
//! Conditions: generated legal local media and controlled subprocess fault injection.
//! The portable controlled encoder models an encoder that refuses existing output but exits
//! successfully, making the old status-only implementation fail deterministically.
use streamforge_rs::{
    CancellationToken, Error,
    ffmpeg::{AudioCodec, Config, Container, Encode, Ffmpeg, VideoCodec},
};

fn options() -> Encode {
    Encode {
        video: VideoCodec::Copy,
        audio: AudioCodec::Copy,
        container: Container::Matroska,
        seek: None,
        duration: None,
        threads: Some(1),
        video_bitrate: None,
        volume: None,
    }
}
fn assert_exists(result: streamforge_rs::Result<()>) {
    assert!(
        matches!(result,Err(Error::Io(ref error)) if error.kind()==std::io::ErrorKind::AlreadyExists),
        "expected AlreadyExists, got {result:?}"
    );
}

#[tokio::test]
async fn existing_output_rejected_even_when_encoder_exits_successfully() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("input");
    let output = dir.path().join("output.mkv");
    tokio::fs::write(&input, b"regular local input")
        .await
        .unwrap();
    tokio::fs::write(&output, b"consumer-owned bytes")
        .await
        .unwrap();
    let api = Ffmpeg::new(Config {
        ffmpeg: controlled_encoder(dir.path(), "refuse-success").await,
        ..Config::default()
    })
    .unwrap();
    assert_exists(
        api.convert(&input, &output, &options(), &CancellationToken::new())
            .await,
    );
    assert_eq!(
        tokio::fs::read(&output).await.unwrap(),
        b"consumer-owned bytes"
    );
}

#[tokio::test]
async fn sequential_real_conversions_reject_existing_output_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("source.webm");
    super::media_fixture::generate_webm_fixture(&input, true, "0.3").await;
    let output = dir.path().join("output.mkv");
    let api = Ffmpeg::new(Config::default()).unwrap();
    let cancel = CancellationToken::new();
    api.convert(&input, &output, &options(), &cancel)
        .await
        .unwrap();
    let before = tokio::fs::read(&output).await.unwrap();
    assert_exists(api.convert(&input, &output, &options(), &cancel).await);
    assert_eq!(tokio::fs::read(&output).await.unwrap(), before);
}

#[tokio::test]
async fn concurrent_independent_encoders_publish_exactly_one_complete_output() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("source.webm");
    super::media_fixture::generate_webm_fixture(&input, true, "0.3").await;
    let output = dir.path().join("output.mkv");
    let a = Ffmpeg::new(Config::default()).unwrap();
    let b = Ffmpeg::new(Config::default()).unwrap();
    let cancel = CancellationToken::new();
    let policy = options();
    let (first, second) = tokio::join!(
        a.convert(&input, &output, &policy, &cancel),
        b.convert(&input, &output, &policy, &cancel)
    );
    assert_eq!(
        usize::from(first.is_ok()) + usize::from(second.is_ok()),
        1,
        "only one commit may succeed: {first:?}, {second:?}"
    );
    assert_exists(if first.is_err() { first } else { second });
    assert!(!a.probe(&output, &cancel).await.unwrap().tracks.is_empty());
    let before = tokio::fs::read(&output).await.unwrap();
    assert_exists(a.convert(&input, &output, &policy, &cancel).await);
    assert_eq!(tokio::fs::read(&output).await.unwrap(), before);
    let mut entries = tokio::fs::read_dir(dir.path()).await.unwrap();
    while let Some(entry) = entries.next_entry().await.unwrap() {
        assert!(
            !entry
                .file_name()
                .to_string_lossy()
                .starts_with(".streamforge-rs-convert-")
        );
    }
}

#[tokio::test]
async fn invalid_parent_is_an_io_error_and_existing_directory_is_not_replaced() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("input");
    tokio::fs::write(&input, b"regular input").await.unwrap();
    let api = Ffmpeg::new(Config::default()).unwrap();
    let cancel = CancellationToken::new();
    assert_exists(api.convert(&input, dir.path(), &options(), &cancel).await);
    let result = api
        .convert(&input, &input.join("output.mkv"), &options(), &cancel)
        .await;
    assert!(
        matches!(result, Err(Error::Io(_))),
        "filesystem errors must propagate: {result:?}"
    );
    assert_eq!(tokio::fs::read(&input).await.unwrap(), b"regular input");
}

async fn controlled_encoder(directory: &std::path::Path, mode: &str) -> std::path::PathBuf {
    let source = directory.join("encoder.rs");
    let encoder = directory.join(if cfg!(windows) {
        "encoder.exe"
    } else {
        "encoder"
    });
    tokio::fs::write(&source, include_str!("../fixtures/output_encoder.rs"))
        .await
        .unwrap();
    tokio::fs::write(directory.join("mode"), mode)
        .await
        .unwrap();
    let compiled = tokio::process::Command::new("rustc")
        .arg("--edition=2024")
        .arg(&source)
        .arg("-o")
        .arg(&encoder)
        .output()
        .await
        .expect("pinned Rust compiler is required for the controlled encoder");
    assert!(
        compiled.status.success(),
        "controlled encoder compilation: {}",
        String::from_utf8_lossy(&compiled.stderr)
    );
    encoder
}

async fn wait_for_encoder(directory: &std::path::Path) {
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while !tokio::fs::try_exists(directory.join("ready"))
            .await
            .unwrap()
        {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("controlled encoder startup");
}

async fn assert_no_staging(directory: &std::path::Path) {
    let mut entries = tokio::fs::read_dir(directory).await.unwrap();
    while let Some(entry) = entries.next_entry().await.unwrap() {
        assert!(
            !entry
                .file_name()
                .to_string_lossy()
                .starts_with(".streamforge-rs-convert-"),
            "owned staging should be cleaned before returning"
        );
    }
}

#[tokio::test]
async fn an_external_creator_between_preflight_and_commit_keeps_its_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("input");
    let output = dir.path().join("output.mkv");
    tokio::fs::write(&input, b"regular input").await.unwrap();
    let api = Ffmpeg::new(Config {
        ffmpeg: controlled_encoder(dir.path(), "race").await,
        ..Config::default()
    })
    .unwrap();
    let worker_input = input.clone();
    let worker_output = output.clone();
    let worker = tokio::spawn(async move {
        api.convert(
            &worker_input,
            &worker_output,
            &options(),
            &CancellationToken::new(),
        )
        .await
    });
    wait_for_encoder(dir.path()).await;
    assert!(!tokio::fs::try_exists(&output).await.unwrap());
    let mut external = tokio::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&output)
        .await
        .unwrap();
    tokio::io::AsyncWriteExt::write_all(&mut external, b"external owner bytes")
        .await
        .unwrap();
    drop(external);
    tokio::fs::write(dir.path().join("release"), b"continue")
        .await
        .unwrap();
    assert_exists(worker.await.unwrap());
    assert_eq!(
        tokio::fs::read(&output).await.unwrap(),
        b"external owner bytes"
    );
    assert_no_staging(dir.path()).await;
}

#[tokio::test]
async fn cancellation_cleans_owned_staging_without_deleting_a_competing_file() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("input");
    let output = dir.path().join("output.mkv");
    tokio::fs::write(&input, b"regular input").await.unwrap();
    let api = Ffmpeg::new(Config {
        ffmpeg: controlled_encoder(dir.path(), "cancel").await,
        ..Config::default()
    })
    .unwrap();
    let cancel = CancellationToken::new();
    let worker_token = cancel.clone();
    let worker_input = input.clone();
    let worker_output = output.clone();
    let worker = tokio::spawn(async move {
        api.convert(&worker_input, &worker_output, &options(), &worker_token)
            .await
    });
    wait_for_encoder(dir.path()).await;
    assert!(!tokio::fs::try_exists(&output).await.unwrap());
    tokio::fs::write(&output, b"external owner bytes")
        .await
        .unwrap();
    cancel.cancel();
    assert!(matches!(worker.await.unwrap(), Err(Error::Cancelled)));
    assert_eq!(
        tokio::fs::read(&output).await.unwrap(),
        b"external owner bytes"
    );
    assert_no_staging(dir.path()).await;
}

#[tokio::test]
async fn failed_or_missing_encoder_never_creates_the_destination() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("invalid");
    let output = dir.path().join("output.mkv");
    let unrelated = dir.path().join("user-owned");
    tokio::fs::write(&input, b"not media").await.unwrap();
    tokio::fs::write(&unrelated, b"preserve").await.unwrap();
    let api = Ffmpeg::new(Config::default()).unwrap();
    assert!(
        api.convert(&input, &output, &options(), &CancellationToken::new())
            .await
            .is_err()
    );
    assert!(!tokio::fs::try_exists(&output).await.unwrap());
    assert_no_staging(dir.path()).await;
    let api = Ffmpeg::new(Config {
        ffmpeg: dir.path().join("missing-encoder"),
        ..Config::default()
    })
    .unwrap();
    assert!(matches!(
        api.convert(&input, &output, &options(), &CancellationToken::new())
            .await,
        Err(Error::Io(_))
    ));
    assert!(!tokio::fs::try_exists(&output).await.unwrap());
    assert_eq!(tokio::fs::read(&unrelated).await.unwrap(), b"preserve");
    assert_no_staging(dir.path()).await;
}

#[tokio::test]
async fn existing_entries_and_permission_errors_are_not_treated_as_absence() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("source");
    tokio::fs::write(&source, b"preserve").await.unwrap();
    let api = Ffmpeg::new(Config::default()).unwrap();
    assert_exists(
        api.convert(&source, &source, &options(), &CancellationToken::new())
            .await,
    );
    assert_eq!(tokio::fs::read(&source).await.unwrap(), b"preserve");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("input");
        tokio::fs::write(&input, b"regular input").await.unwrap();
        let output = dir.path().join("dangling.mkv");
        tokio::fs::symlink("missing-target", &output).await.unwrap();
        let api = Ffmpeg::new(Config::default()).unwrap();
        assert_exists(
            api.convert(&input, &output, &options(), &CancellationToken::new())
                .await,
        );
        assert_eq!(
            tokio::fs::read_link(&output).await.unwrap(),
            std::path::PathBuf::from("missing-target")
        );
        let blocked = dir.path().join("blocked");
        tokio::fs::create_dir(&blocked).await.unwrap();
        let existing = blocked.join("existing");
        tokio::fs::write(&existing, b"preserve").await.unwrap();
        tokio::fs::set_permissions(&blocked, std::fs::Permissions::from_mode(0o000))
            .await
            .unwrap();
        let observed = tokio::fs::symlink_metadata(&existing).await;
        let result = api
            .convert(&input, &existing, &options(), &CancellationToken::new())
            .await;
        tokio::fs::set_permissions(&blocked, std::fs::Permissions::from_mode(0o700))
            .await
            .unwrap();
        match observed {
            Err(error) => {
                assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
                assert!(
                    matches!(result,Err(Error::Io(ref actual)) if actual.kind()==error.kind()),
                    "filesystem error must propagate: {result:?}"
                );
            }
            Ok(_) => assert_exists(result),
        }
        assert_eq!(tokio::fs::read(&existing).await.unwrap(), b"preserve");
    }
}

#[tokio::test]
async fn a_shared_single_process_pool_releases_admission_before_rejection() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("source.webm");
    super::media_fixture::generate_webm_fixture(&input, true, "0.3").await;
    let output = dir.path().join("output.mkv");
    let api = Ffmpeg::new(Config {
        processes: 1,
        ..Config::default()
    })
    .unwrap();
    let cancel = CancellationToken::new();
    let policy = options();
    let (first, second) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(
            api.convert(&input, &output, &policy, &cancel),
            api.convert(&input, &output, &policy, &cancel)
        )
    })
    .await
    .expect("shared process admission must not deadlock");
    assert_eq!(usize::from(first.is_ok()) + usize::from(second.is_ok()), 1);
    assert_exists(if first.is_err() { first } else { second });
    assert_no_staging(dir.path()).await;
}

#[tokio::test]
async fn relative_destination_paths_keep_no_replace_protection() {
    let dir = tokio::task::spawn_blocking(|| {
        tempfile::Builder::new()
            .prefix(".streamforge-rs-test-")
            .tempdir_in(".")
    })
    .await
    .unwrap()
    .unwrap();
    let input = dir.path().join("source.webm");
    super::media_fixture::generate_webm_fixture(&input, true, "0.3").await;
    let output = std::path::PathBuf::from(".")
        .join(dir.path().file_name().unwrap())
        .join("output.mkv");
    assert!(output.is_relative());
    let api = Ffmpeg::new(Config::default()).unwrap();
    let cancel = CancellationToken::new();
    api.convert(&input, &output, &options(), &cancel)
        .await
        .unwrap();
    let before = tokio::fs::read(&output).await.unwrap();
    assert_exists(api.convert(&input, &output, &options(), &cancel).await);
    assert_eq!(tokio::fs::read(&output).await.unwrap(), before);
    assert_no_staging(dir.path()).await;
}
