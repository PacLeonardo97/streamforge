//! Raw loopback RTCP clock mapping; no WebRTC SSRC rewriting or rendering claim.
use std::time::{Duration, Instant};
use streamforge_rs::rtp::{
    sync::{Config, Mapping, SenderReport},
    transport::SocketPair,
};
use tokio::net::UdpSocket;

fn config(ssrc: u32, clock_rate: u32) -> Config {
    Config {
        ssrc,
        clock_rate,
        clock_domain: 7,
        epoch: 1,
        max_age: Duration::from_secs(10),
        min_drift_interval: Duration::from_secs(1),
        max_drift_ppm: 1000,
    }
}
fn sr(ssrc: u32, seconds: u32, timestamp: u32) -> Vec<u8> {
    let mut bytes = vec![0x80, 200, 0, 6];
    for word in [ssrc, seconds, 0, timestamp, 1, 100] {
        bytes.extend_from_slice(&word.to_be_bytes());
    }
    bytes
}
#[tokio::test]
async fn raw_audio_video_reports_share_only_explicit_sender_clock() {
    let audio = SocketPair::bind().await.unwrap();
    let video = SocketPair::bind().await.unwrap();
    let sender = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let now = Instant::now();
    let mut a = Mapping::new(config(1, 48000)).unwrap();
    let mut v = Mapping::new(config(2, 90000)).unwrap();
    let mut bytes = [0; 256];
    for (pair, mapping, ssrc, rate) in [(&audio, &mut a, 1, 48000), (&video, &mut v, 2, 90000)] {
        for second in 0..2 {
            sender
                .send_to(
                    &sr(ssrc, 100 + second, rate * second),
                    pair.rtcp_addr().unwrap(),
                )
                .await
                .unwrap();
            let (count, peer) =
                tokio::time::timeout(Duration::from_secs(2), pair.rtcp().recv_from(&mut bytes))
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(peer, sender.local_addr().unwrap());
            let reports = SenderReport::parse_compound(&bytes[..count]).unwrap();
            assert_eq!(reports.len(), 1);
            mapping
                .observe(reports[0], now + Duration::from_secs(u64::from(second)))
                .unwrap();
        }
    }
    let a = a.map(72000, now + Duration::from_secs(2)).unwrap();
    let v = v.map(135000, now + Duration::from_secs(2)).unwrap();
    assert_eq!(a.offset(v).unwrap(), 0);
}

#[cfg(feature = "ffmpeg")]
#[tokio::test]
async fn real_ffmpeg_sender_report_maps_its_raw_rtp_and_cleans_up() {
    use std::sync::Arc;
    use streamforge_rs::{
        CancellationToken, Error,
        ffmpeg::{
            Ffmpeg,
            rtp_output::{Config as OutputConfig, RtpOutput},
        },
        rtp::Packet,
    };
    #[path = "../fixtures/media.rs"]
    mod media;
    let directory = tempfile::tempdir().unwrap();
    let input = directory.path().join("clock.wav");
    media::write_sine_wav(&input, 48000, 1, 96000, 440.0).await;
    let output = Arc::new(
        RtpOutput::bind(OutputConfig {
            video: false,
            realtime: false,
            ..Default::default()
        })
        .await
        .unwrap(),
    );
    let resources = output.resources();
    let api = Ffmpeg::new(Default::default()).unwrap();
    let status = api.clone();
    let token = CancellationToken::new();
    let stop = token.clone();
    let worker_output = output.clone();
    let task = tokio::spawn(async move { worker_output.encode(&api, &input, &stop).await });
    let pair = output.audio().unwrap();
    let collected = tokio::time::timeout(Duration::from_secs(10), async {
        let mut media = [0; 4096]; let mut control = [0; 4096]; let mut packet = None; let mut report = None;
        loop {
            tokio::select! {
                count = pair.rtp().recv(&mut media) => {
                    let count = count?; let parsed = Packet::parse(&media[..count])?;
                    packet.get_or_insert((parsed.ssrc(), parsed.timestamp()));
                }
                count = pair.rtcp().recv(&mut control) => {
                    let count = count?;
                    for value in SenderReport::parse_compound(&control[..count])? { report.get_or_insert(value); }
                }
            }
            if let (Some(packet), Some(report)) = (packet, report) { break streamforge_rs::Result::Ok((packet, report)); }
        }
    }).await;
    token.cancel();
    let encoded = tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap();
    assert!(encoded.is_ok() || matches!(encoded, Err(Error::Cancelled)));
    let ((ssrc, timestamp), report) = collected
        .expect("FFmpeg RTP and RTCP Sender Report deadline")
        .expect("valid raw FFmpeg RTP/RTCP");
    assert_eq!(ssrc, report.ssrc);
    let mut mapping = Mapping::new(config(ssrc, 48000)).unwrap();
    let now = Instant::now();
    mapping.observe(report, now).unwrap();
    let mapped = mapping.map(timestamp, now).unwrap();
    assert_eq!(mapped.clock_domain, 7);
    assert!(
        mapping.drift_ppm().is_none(),
        "one SR cannot establish clock drift"
    );
    drop(output);
    assert_eq!(resources.snapshot().owned_socket_handles, 0);
    assert_eq!(status.resources().owned_child_handles, 0);
}
