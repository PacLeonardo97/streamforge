//! Allocate non-overlapping RTP and RTCP socket pairs.

use std::io;
use tokio::net::UdpSocket;

pub async fn bind_rtp_pair() -> io::Result<(UdpSocket, UdpSocket)> {
    for _ in 0..128 {
        let rtp = UdpSocket::bind("127.0.0.1:0").await?;
        let port = rtp.local_addr()?.port();

        if port % 2 != 0 {
            continue;
        }

        let Some(rtcp_port) = port.checked_add(1) else {
            continue;
        };

        match UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, rtcp_port)).await {
            Ok(rtcp) => return Ok((rtp, rtcp)),
            Err(error) if error.kind() == io::ErrorKind::AddrInUse => {
                continue;
            }
            Err(error) => return Err(error),
        }
    }

    Err(io::Error::new(
        io::ErrorKind::AddrNotAvailable,
        "unable to reserve RTP and RTCP ports",
    ))
}
