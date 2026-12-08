//! Real loopback RTP delivery with deterministic receive reordering and gap time.
use std::time::{Duration, Instant};
use streamforge_rs::{
    CancellationToken, Error,
    rtp::{
        Packet,
        jitter::{Admission, Buffer, Config},
        transport::SocketPair,
    },
};
use tokio::net::UdpSocket;

fn datagram(sequence: u16) -> Vec<u8> {
    let mut packet = vec![0x80, 111, 0, 0, 0, 0, 0, 0, 0, 0, 0, 42, 0xf8, 0xff, 0xfe];
    packet[2..4].copy_from_slice(&sequence.to_be_bytes());
    packet[4..8].copy_from_slice(&(u32::from(sequence).wrapping_mul(960)).to_be_bytes());
    packet
}

#[tokio::test]
async fn raw_udp_reorders_wrap_duplicates_gap_expiry_and_cancellation() {
    let pair = SocketPair::bind().await.unwrap();
    let resources = pair.resources();
    let sender = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let config = Config {
        max_packets: 8,
        max_payload_bytes: 64,
        max_packet_bytes: 128,
        max_delay: Duration::from_millis(20),
    };
    let delay = config.max_delay;
    let mut buffer = Buffer::new(config).unwrap();
    let cancel = CancellationToken::new();
    let now = Instant::now();
    let mut received = [0; 128];
    for (index, sequence) in [65534, 0, 0, 65535, 3].into_iter().enumerate() {
        let bytes = datagram(sequence);
        assert_eq!(
            sender
                .send_to(&bytes, pair.rtp_addr().unwrap())
                .await
                .unwrap(),
            bytes.len()
        );
        let (length, peer) =
            tokio::time::timeout(Duration::from_secs(2), pair.rtp().recv_from(&mut received))
                .await
                .unwrap()
                .unwrap();
        assert_eq!(peer, sender.local_addr().unwrap());
        assert_eq!(received[..length], bytes);
        let expected = if index == 2 {
            Admission::Duplicate
        } else {
            Admission::Queued
        };
        assert_eq!(
            buffer.push(&received[..length], now, &cancel).unwrap(),
            expected
        );
    }
    for sequence in [65534, 65535, 0] {
        let bytes = buffer.pop(now, &cancel).unwrap().unwrap();
        assert_eq!(Packet::parse(&bytes).unwrap().sequence(), sequence);
        assert_eq!(bytes, datagram(sequence));
    }
    assert!(
        buffer
            .pop(now + delay - Duration::from_nanos(1), &cancel)
            .unwrap()
            .is_none()
    );
    assert_eq!(buffer.pop(now + delay, &cancel).unwrap(), Some(datagram(3)));
    assert_eq!(buffer.snapshot().skipped, 2);
    assert_eq!(buffer.snapshot().duplicates, 1);
    assert_eq!(buffer.snapshot().delivered, 4);
    assert_eq!(
        buffer.push(&datagram(1), now + delay, &cancel).unwrap(),
        Admission::Late
    );
    buffer.push(&datagram(4), now + delay, &cancel).unwrap();
    cancel.cancel();
    assert!(matches!(
        buffer.pop(now + delay, &cancel),
        Err(Error::Cancelled)
    ));
    assert_eq!(buffer.snapshot().queued_packets, 0);
    assert_eq!(buffer.snapshot().datagram_bytes, 0);
    assert_eq!(resources.snapshot().owned_socket_handles, 2);
    drop(pair);
    let snapshot = resources.snapshot();
    assert_eq!(snapshot.owned_socket_handles, 0);
    assert_eq!(snapshot.released, snapshot.bound);
}

#[tokio::test]
async fn receive_budgets_reject_new_packet_without_losing_queued_media() {
    let pair = SocketPair::bind().await.unwrap();
    let sender = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut buffer = Buffer::new(Config {
        max_packets: 1,
        max_payload_bytes: 3,
        max_packet_bytes: 15,
        ..Config::default()
    })
    .unwrap();
    let cancel = CancellationToken::new();
    let now = Instant::now();
    let mut received = [0; 64];
    for (sequence, admission) in [(8, Admission::Queued), (9, Admission::Full)] {
        sender
            .send_to(&datagram(sequence), pair.rtp_addr().unwrap())
            .await
            .unwrap();
        let length = tokio::time::timeout(Duration::from_secs(2), pair.rtp().recv(&mut received))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            buffer.push(&received[..length], now, &cancel).unwrap(),
            admission
        );
    }
    assert_eq!(buffer.snapshot().payload_bytes, 3);
    assert_eq!(buffer.snapshot().datagram_bytes, 15);
    assert_eq!(buffer.pop(now, &cancel).unwrap(), Some(datagram(8)));
    assert_eq!(buffer.snapshot().full, 1);
    assert_eq!(buffer.snapshot().datagram_bytes, 0);
}
