use std::{io::SeekFrom, num::NonZeroUsize, time::Duration};

use tokio::{
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
    time::{sleep, timeout},
};

use crate::{
    AddTorrent, AddTorrentOptions, ConnectionOptions, CreateTorrentOptions, ListenerMode, Session,
    SessionOptions, create_torrent, listen::ListenerOptions, spawn_utils::BlockingSpawner,
    tests::test_util::wait_until_i_am_the_last_task,
};

const MIB: u64 = 1024 * 1024;
const TOTAL: u64 = 128 * MIB;
const PIECE: u64 = 256 * 1024;
const WINDOW: u64 = MIB;
const READ_SIZE: usize = 64 * 1024;

fn expected_byte(offset: u64) -> u8 {
    ((offset ^ (offset >> 8) ^ (offset >> 16) ^ (offset >> 24)) % 251) as u8
}

async fn create_payload(path: &std::path::Path) {
    let mut file = tokio::fs::File::create(path).await.unwrap();

    let mut buffer = vec![0u8; MIB as usize];

    for start in (0..TOTAL).step_by(MIB as usize) {
        for (index, byte) in buffer.iter_mut().enumerate() {
            *byte = expected_byte(start + index as u64);
        }

        file.write_all(&buffer).await.unwrap();
    }

    file.flush().await.unwrap();
}

async fn run_progressive_transfer(mode: ListenerMode, inject_failure: bool) {
    let seed_dir = tempfile::tempdir().unwrap();
    let client_dir = tempfile::tempdir().unwrap();

    let injection = inject_failure.then(|| {
        crate::storage::filesystem::progressive_failure::Injection::new(client_dir.path())
    });

    let path = seed_dir.path().join("generated.bin");

    create_payload(&path).await;

    let torrent = create_torrent(
        &path,
        CreateTorrentOptions {
            piece_length: Some(PIECE as u32),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await
    .unwrap();

    let bytes = torrent.as_bytes().unwrap();

    let seed = Session::new_with_opts(
        seed_dir.path().to_owned(),
        SessionOptions {
            dht: None,
            disable_trackers: true,
            disable_local_service_discovery: true,
            listen: Some(ListenerOptions {
                mode,
                listen_addr: ([127, 0, 0, 1], 0).into(),
                ipv4_only: true,
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let seed_handle = seed
        .add_torrent(
            AddTorrent::from_bytes(bytes.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();

    seed_handle.wait_until_initialized().await.unwrap();

    assert_eq!(seed_handle.stats().progress_bytes, TOTAL);

    let address = seed.listen_addr().unwrap();

    let client = Session::new_with_opts(
        client_dir.path().to_owned(),
        SessionOptions {
            dht: None,
            disable_trackers: true,
            disable_local_service_discovery: true,
            listen: if mode.utp_enabled() {
                Some(ListenerOptions {
                    mode: ListenerMode::UtpOnly,
                    listen_addr: ([127, 0, 0, 1], 0).into(),
                    ipv4_only: true,
                    ..Default::default()
                })
            } else {
                None
            },
            connect: Some(ConnectionOptions {
                enable_tcp: mode.tcp_enabled(),
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let handle = client
        .add_torrent(
            AddTorrent::from_bytes(bytes),
            Some(AddTorrentOptions {
                initial_peers: Some(vec![address]),
                progressive_max_inflight_pieces: NonZeroUsize::new(4),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();

    handle.wait_until_initialized().await.unwrap();

    println!("Transport: {mode:?}");
    println!("Torrent bytes: {TOTAL}");
    println!("Piece bytes: {PIECE}");
    println!("Read-ahead bytes: {WINDOW}");

    // No active consumer: no background download.
    sleep(Duration::from_secs(3)).await;

    assert_eq!(
        handle.stats().progress_bytes,
        0,
        "download started without an active stream"
    );

    println!("Idle download: 0 bytes");

    let mut stream = handle
        .clone()
        .stream_with_read_ahead(0, WINDOW)
        .await
        .unwrap();

    let offsets = [0, 64 * MIB, TOTAL - READ_SIZE as u64];

    let mut actual = vec![0u8; READ_SIZE];

    for (index, offset) in offsets.into_iter().enumerate() {
        timeout(Duration::from_secs(30), async {
            stream.seek(SeekFrom::Start(offset)).await.unwrap();

            stream.read_exact(&mut actual).await.unwrap();
        })
        .await
        .expect("progressive range read timed out");

        for (position, byte) in actual.iter().enumerate() {
            assert_eq!(
                *byte,
                expected_byte(offset + position as u64),
                "invalid byte at offset {}",
                offset + position as u64
            );
        }

        let downloaded = handle.stats().progress_bytes;

        // Allow overlapping pieces and outstanding requests
        // from the previous window.
        let upper_bound = (index as u64 + 1) * (WINDOW + 2 * PIECE);

        println!(
            "Range {}: offset={}, read={}, downloaded={}, bound={}",
            index + 1,
            offset,
            READ_SIZE,
            downloaded,
            upper_bound,
        );

        assert!(
            downloaded <= upper_bound,
            "download exceeded progressive window budget"
        );

        assert!(downloaded < TOTAL);
    }

    let eof = stream.read(&mut actual[..1]).await.unwrap();

    assert_eq!(eof, 0);

    drop(stream);

    // Allow already requested pieces to finish.
    sleep(Duration::from_secs(2)).await;

    let downloaded = handle.stats().progress_bytes;

    assert!(
        downloaded <= 3 * (WINDOW + 2 * PIECE),
        "unexpected background download"
    );

    assert!(!handle.stats().finished);

    if let Some(injection) = &injection {
        let state = injection.snapshot();

        println!("Storage attempts: {:?}", state.attempts);
        println!("Storage failures: {:?}", state.failed);
        println!("Storage completions: {:?}", state.completed);

        assert_eq!(state.failed.len(), 1);

        let failed_piece = state.failed[0];

        assert!(
            state.completed.contains(&failed_piece),
            "failed piece was never successfully finalized"
        );

        assert!(
            state
                .attempts
                .iter()
                .filter(|&&piece| piece == failed_piece)
                .count()
                >= 2,
            "failed piece was never retried"
        );

        println!("Storage failure recovered: true");
    }

    println!("Final verified bytes: {downloaded}");
    println!("Full download avoided: true");

    client.delete(handle.id().into(), true).await.unwrap();

    drop(handle);
    drop(seed_handle);

    client.stop().await;
    seed.stop().await;

    drop(client);
    drop(seed);

    println!("Sessions stopped");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn progressive_ranges_tcp() {
    timeout(
        Duration::from_secs(120),
        run_progressive_transfer(ListenerMode::TcpOnly, false),
    )
    .await
    .expect("TCP progressive transfer timed out");

    wait_until_i_am_the_last_task().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn progressive_ranges_utp() {
    timeout(
        Duration::from_secs(120),
        run_progressive_transfer(ListenerMode::UtpOnly, false),
    )
    .await
    .expect("uTP progressive transfer timed out");

    wait_until_i_am_the_last_task().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn progressive_storage_recovery_tcp() {
    timeout(
        Duration::from_secs(120),
        run_progressive_transfer(ListenerMode::TcpOnly, true),
    )
    .await
    .expect("TCP storage recovery timed out");

    wait_until_i_am_the_last_task().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn progressive_storage_recovery_utp() {
    timeout(
        Duration::from_secs(120),
        run_progressive_transfer(ListenerMode::UtpOnly, true),
    )
    .await
    .expect("uTP storage recovery timed out");

    wait_until_i_am_the_last_task().await.unwrap();
}
