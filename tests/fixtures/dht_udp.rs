//! Shared real UDP DHT bootstrap fixture; no public-network discovery.
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use streamforge_rs::CancellationToken;
use tokio::{net::UdpSocket, sync::mpsc};

fn string<'a>(bytes: &'a [u8], at: &mut usize) -> Option<&'a [u8]> {
    let start = *at;
    while bytes.get(*at)?.is_ascii_digit() {
        *at += 1;
    }
    if *at == start || bytes.get(*at) != Some(&b':') {
        return None;
    }
    let length: usize = std::str::from_utf8(&bytes[start..*at]).ok()?.parse().ok()?;
    *at += 1;
    let end = at.checked_add(length)?;
    let value = bytes.get(*at..end)?;
    *at = end;
    Some(value)
}
fn skip(bytes: &[u8], at: &mut usize, depth: usize) -> Option<()> {
    if depth > 16 {
        return None;
    }
    match *bytes.get(*at)? {
        b'd' | b'l' => {
            *at += 1;
            while *bytes.get(*at)? != b'e' {
                skip(bytes, at, depth + 1)?;
            }
            *at += 1;
        }
        b'i' => {
            *at += 1;
            while *bytes.get(*at)? != b'e' {
                *at += 1;
            }
            *at += 1;
        }
        b'0'..=b'9' => {
            string(bytes, at)?;
        }
        _ => return None,
    }
    Some(())
}
fn transaction_id(bytes: &[u8]) -> Option<&[u8]> {
    if bytes.first() != Some(&b'd') {
        return None;
    }
    let mut at = 1;
    while bytes.get(at) != Some(&b'e') {
        let key = string(bytes, &mut at)?;
        if key == b"t" {
            return string(bytes, &mut at);
        }
        skip(bytes, &mut at, 0)?;
    }
    None
}
/// Handle at most 64 advisory UDP peer-unreachable errors per fixture lifetime.
/// Windows can report an ICMP reply to an earlier send on a later receive. This
/// is not evidence that the listening socket failed. Other errors are fatal.
fn peer_unreachable(error: io::Error, advisory: &AtomicUsize) -> io::Result<()> {
    if !matches!(
        error.kind(),
        io::ErrorKind::ConnectionReset | io::ErrorKind::ConnectionRefused
    ) {
        return Err(error);
    }
    advisory
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |count| {
            (count < 64).then_some(count + 1)
        })
        .map(|_| ())
        .map_err(|_| io::Error::other("DHT fixture exceeded peer-unreachable event limit"))
}

pub async fn serve(
    socket: UdpSocket,
    count: Arc<AtomicUsize>,
    advisory: Arc<AtomicUsize>,
    stop: CancellationToken,
    mut injected: mpsc::Receiver<io::Error>,
) -> io::Result<()> {
    let address = socket.local_addr()?;
    let mut bytes = [0u8; 2048];
    loop {
        let packet = tokio::select! { biased;
            () = stop.cancelled() => return Ok(()),
            Some(error) = injected.recv() => Err(error),
            packet = socket.recv_from(&mut bytes) => packet,
        };
        let (length, peer) = match packet {
            Ok(packet) => packet,
            Err(error) => {
                peer_unreachable(error, &advisory)?;
                continue;
            }
        };
        assert!(peer.ip().is_loopback());
        let tid = transaction_id(&bytes[..length]).expect("valid librqbit DHT query");
        count.fetch_add(1, Ordering::Relaxed);
        let mut reply = b"d1:rd2:id20:".to_vec();
        reply.extend_from_slice(&[0x33; 20]);
        // Return our own compact contact so the backend can populate its table.
        reply.extend_from_slice(b"5:nodes26:");
        reply.extend_from_slice(&[0x33; 20]);
        reply.extend_from_slice(&[127, 0, 0, 1]);
        reply.extend_from_slice(&address.port().to_be_bytes());
        reply.extend_from_slice(b"6:nodes60:5:token4:teste1:t");
        reply.extend_from_slice(format!("{}:", tid.len()).as_bytes());
        reply.extend_from_slice(tid);
        reply.extend_from_slice(b"1:y1:re");
        let sent = tokio::select! { biased;
            () = stop.cancelled() => return Ok(()),
            sent = socket.send_to(&reply, peer) => sent,
        };
        match sent {
            Ok(length) if length == reply.len() => {}
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "partial DHT fixture datagram",
                ));
            }
            Err(error) => peer_unreachable(error, &advisory)?,
        }
    }
}
