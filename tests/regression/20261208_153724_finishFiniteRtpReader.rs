//! Report: a finite RTP encoding duration waits for the sequential provider to
//! reach EOF even after FFmpeg finishes, returning Timeout or BrokenPipe instead
//! of success. A legal WAV prefix followed by Pending models an open provider.
//! Expected: successful finite output stops feeding and reaps the child; genuine
//! source errors, nonzero encoder exits and cancellation must remain failures.
use super::media_fixture as media;
use std::{
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use streamforge_rs::{
    CancellationToken,
    ffmpeg::{
        Config, Ffmpeg,
        rtp_output::{Config as OutputConfig, RtpOutput},
    },
};
use tokio::io::{AsyncRead, ReadBuf};
struct OpenProvider {
    prefix: Vec<u8>,
    position: usize,
}
impl AsyncRead for OpenProvider {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.position == self.prefix.len() {
            return Poll::Pending;
        }
        let count = buffer.remaining().min(self.prefix.len() - self.position);
        buffer.put_slice(&self.prefix[self.position..self.position + count]);
        self.position += count;
        Poll::Ready(Ok(()))
    }
}
#[tokio::test]
async fn finite_rtp_duration_finishes_without_waiting_for_provider_eof() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("legal.wav");
    // Supply five seconds to satisfy FFmpeg's ordinary WAV stream analysis,
    // while declaring six seconds and keeping the provider open. A one-second
    // prefix stalls probing itself and would not reproduce finite-output EOF.
    media::write_sine_wav(&path, 48000, 1, 288000, 440.0).await;
    let mut reader = OpenProvider {
        prefix: tokio::fs::read(path).await.unwrap()[..480_044].to_vec(),
        position: 0,
    };
    let output = RtpOutput::bind(OutputConfig {
        video: false,
        duration: Some(Duration::from_millis(100)),
        realtime: false,
        ..Default::default()
    })
    .await
    .unwrap();
    let api = Ffmpeg::new(Config {
        timeout: Duration::from_secs(2),
        processes: 1,
        ..Default::default()
    })
    .unwrap();
    let token = CancellationToken::new();
    let mut datagram = [0; 2048];
    let (result, received) = tokio::join!(
        api.rtp_reader(&mut reader, output.options(), &token),
        tokio::time::timeout(
            Duration::from_secs(2),
            output.audio().unwrap().rtp().recv(&mut datagram)
        ),
    );
    let received = received
        .expect("finite FFmpeg segment emits real RTP")
        .unwrap();
    assert_eq!(
        streamforge_rs::rtp::Packet::parse(&datagram[..received])
            .unwrap()
            .payload_type(),
        111
    );

    assert!(
        result.is_ok(),
        "finite encoder output must not require provider EOF: {result:?}"
    );
    assert!(reader.position > 0);
    assert_eq!(api.resources().owned_child_handles, 0);
    assert_eq!(api.resources().admitted_operation_permits, 0);
    assert_eq!(api.resources().started, api.resources().reaped);
    assert_eq!(api.resources().reaping_unconfirmed, 0);
}
