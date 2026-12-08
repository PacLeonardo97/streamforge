//! Actual sequential-provider FFmpeg RTP, failures and supervised child cleanup.
#[path = "../fixtures/media.rs"]
mod media;
use std::{
    io,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};
use streamforge_rs::{
    CancellationToken, Error,
    ffmpeg::{
        Config, Ffmpeg,
        rtp_output::{Config as OutputConfig, RtpOutput},
    },
    rtp::Packet,
};
use tokio::io::{AsyncRead, ReadBuf};

struct ReadFailure(Arc<AtomicUsize>, io::ErrorKind);
impl AsyncRead for ReadFailure {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Poll::Ready(Err(io::Error::new(
            self.1,
            "controlled provider read failure",
        )))
    }
}
fn clean(api: &Ffmpeg) {
    let resources = api.resources();
    assert_eq!(resources.owned_child_handles, 0);
    assert_eq!(resources.admitted_operation_permits, 0);
    assert_eq!(resources.started, resources.reaped);
    assert_eq!(resources.reaping_unconfirmed, 0);
}

#[tokio::test]
async fn sequential_webm_emits_real_vp8_and_opus_without_materialization() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("legal.webm");
    media::generate_webm_fixture(&path, true, "0.4").await;
    let mut reader = tokio::fs::File::open(&path).await.unwrap();
    let output = RtpOutput::bind(OutputConfig {
        realtime: false,
        ..Default::default()
    })
    .await
    .unwrap();
    let api = Ffmpeg::new(Config::default()).unwrap();
    let cancel = CancellationToken::new();
    let receive = async {
        let mut video = [0; 2048];
        let mut audio = [0; 2048];
        let (video_count, audio_count) = tokio::try_join!(
            output.video().unwrap().rtp().recv(&mut video),
            output.audio().unwrap().rtp().recv(&mut audio)
        )
        .unwrap();
        let video = Packet::parse(&video[..video_count]).unwrap();
        let audio = Packet::parse(&audio[..audio_count]).unwrap();
        assert_eq!(video.payload_type(), 96);
        assert_eq!(audio.payload_type(), 111);
        assert!(!video.payload().is_empty());
        assert!(!audio.payload().is_empty());
    };
    let (encoded, received) = tokio::join!(
        api.rtp_reader(&mut reader, output.options(), &cancel),
        tokio::time::timeout(Duration::from_secs(10), receive)
    );
    encoded.unwrap();
    received.expect("local RTP packet delivery");
    clean(&api);
    assert_eq!(api.resources().started, 1);
    let mut files = tokio::fs::read_dir(directory.path()).await.unwrap();
    assert_eq!(
        files.next_entry().await.unwrap().unwrap().file_name(),
        "legal.webm"
    );
    assert!(files.next_entry().await.unwrap().is_none());
}

#[tokio::test]
async fn seek_and_invalid_options_reject_before_read_or_process_admission() {
    let output = RtpOutput::bind(OutputConfig {
        video: false,
        seek: Some(Duration::from_secs(1)),
        ..Default::default()
    })
    .await
    .unwrap();
    let api = Ffmpeg::new(Config::default()).unwrap();
    let reads = Arc::new(AtomicUsize::new(0));
    let mut reader = ReadFailure(reads.clone(), io::ErrorKind::InvalidData);
    assert!(matches!(
        api.rtp_reader(&mut reader, output.options(), &CancellationToken::new())
            .await,
        Err(Error::Unsupported(_))
    ));
    let output = RtpOutput::bind(OutputConfig {
        video: false,
        threads: 0,
        ..Default::default()
    })
    .await
    .unwrap();
    assert!(matches!(
        api.rtp_reader(&mut reader, output.options(), &CancellationToken::new())
            .await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(reads.load(Ordering::Relaxed), 0);
    assert_eq!(api.resources().started, 0);
    clean(&api);
}

#[tokio::test]
async fn provider_error_propagates_and_process_permission_is_reusable() {
    let output = RtpOutput::bind(OutputConfig {
        video: false,
        ..Default::default()
    })
    .await
    .unwrap();
    let api = Ffmpeg::new(Config {
        processes: 1,
        ..Default::default()
    })
    .unwrap();
    let reads = Arc::new(AtomicUsize::new(0));
    let mut reader = ReadFailure(reads.clone(), io::ErrorKind::InvalidData);
    for kind in [io::ErrorKind::InvalidData, io::ErrorKind::BrokenPipe] {
        reader.1 = kind;
        let result = api
            .rtp_reader(&mut reader, output.options(), &CancellationToken::new())
            .await;
        assert!(matches!(result, Err(Error::Io(ref error)) if error.kind() == kind));
        clean(&api);
    }
    assert_eq!(reads.load(Ordering::Relaxed), 2);
    assert_eq!(api.resources().started, 2);
}

#[tokio::test]
async fn stalled_provider_times_out_and_cancellation_reaps_before_return() {
    let output = RtpOutput::bind(OutputConfig {
        video: false,
        ..Default::default()
    })
    .await
    .unwrap();
    let api = Ffmpeg::new(Config {
        timeout: Duration::from_millis(500),
        processes: 1,
        ..Default::default()
    })
    .unwrap();
    let (_writer, mut reader) = tokio::io::duplex(64);
    assert!(matches!(
        api.rtp_reader(&mut reader, output.options(), &CancellationToken::new())
            .await,
        Err(Error::Timeout)
    ));
    clean(&api);
    let cancel = CancellationToken::new();
    let stop = cancel.clone();
    let cancel_after_spawn = async {
        tokio::time::timeout(Duration::from_secs(5), async {
            while api.resources().started < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        stop.cancel();
    };
    let (result, ()) = tokio::join!(
        api.rtp_reader(&mut reader, output.options(), &cancel),
        cancel_after_spawn
    );
    assert!(matches!(result, Err(Error::Cancelled)));
    clean(&api);
    assert_eq!(api.resources().timed_out, 1);
    assert_eq!(api.resources().cancelled, 1);
}

#[tokio::test]
async fn invalid_continuous_input_handles_closed_encoder_pipe_and_reaps() {
    let output = RtpOutput::bind(OutputConfig {
        video: false,
        ..Default::default()
    })
    .await
    .unwrap();
    let api = Ffmpeg::new(Config {
        timeout: Duration::from_secs(5),
        ..Default::default()
    })
    .unwrap();
    // Real FFmpeg rejects this non-media provider and closes its input pipe. It
    // may report a nonzero exit before the feeding future observes BrokenPipe.
    let result = api
        .rtp_reader(
            &mut tokio::io::repeat(0),
            output.options(),
            &CancellationToken::new(),
        )
        .await;
    assert!(matches!(
        result,
        Err(Error::Io(_)) | Err(Error::Provider(_))
    ));
    clean(&api);
}

#[tokio::test]
async fn shared_opus_reader_preserves_provider_error_kinds_and_reaps() {
    use streamforge_rs::ffmpeg::opus_stream;
    let api = Ffmpeg::new(Config {
        processes: 1,
        ..Default::default()
    })
    .unwrap();
    for kind in [io::ErrorKind::InvalidData, io::ErrorKind::BrokenPipe] {
        let reads = Arc::new(AtomicUsize::new(0));
        let mut reader = ReadFailure(reads.clone(), kind);
        let (sender, _receiver) = tokio::sync::mpsc::channel(1);
        let result = api
            .opus_stream_reader(
                &mut reader,
                opus_stream::Config {
                    realtime: false,
                    ..Default::default()
                },
                &sender,
                &CancellationToken::new(),
            )
            .await;
        assert!(matches!(result, Err(Error::Io(ref error)) if error.kind() == kind));
        assert_eq!(reads.load(Ordering::Relaxed), 1);
        clean(&api);
    }
}
