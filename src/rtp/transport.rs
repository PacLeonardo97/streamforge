//! Owned UDP transport with adjacent RTP and RTCP ports.

use crate::core::{Error, Result};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use tokio::net::UdpSocket;

/// An exclusively owned loopback RTP/RTCP socket pair.
///
/// Both sockets remain bound for the lifetime of this value.
/// Dropping the pair releases both ports.
#[derive(Debug)]
pub struct SocketPair {
    rtp: UdpSocket,
    rtcp: UdpSocket,
}

impl SocketPair {
    /// Bind an even RTP port and reserve the adjacent odd RTCP port.
    ///
    /// Returns an I/O error or resource exhaustion when a pair cannot
    /// be allocated within the bounded number of attempts.
    pub async fn bind() -> Result<Self> {
        const ATTEMPTS: usize = 128;

        for _ in 0..ATTEMPTS {
            let rtp = UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)).await?;

            let port = rtp.local_addr()?.port();

            if port % 2 != 0 {
                continue;
            }

            let Some(rtcp_port) = port.checked_add(1) else {
                continue;
            };

            let rtcp =
                match UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, rtcp_port)).await {
                    Ok(socket) => socket,
                    Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {
                        continue;
                    }
                    Err(error) => return Err(error.into()),
                };

            return Ok(Self { rtp, rtcp });
        }

        Err(Error::Exhausted("RTP socket pairs"))
    }

    /// Return the bound RTP destination.
    pub fn rtp_addr(&self) -> Result<SocketAddr> {
        Ok(self.rtp.local_addr()?)
    }

    /// Return the bound RTCP destination.
    pub fn rtcp_addr(&self) -> Result<SocketAddr> {
        Ok(self.rtcp.local_addr()?)
    }

    /// Borrow the owned RTP socket.
    pub fn rtp(&self) -> &UdpSocket {
        &self.rtp
    }

    /// Borrow the owned RTCP socket.
    pub fn rtcp(&self) -> &UdpSocket {
        &self.rtcp
    }

    /// Transfer ownership of both sockets to the consumer.
    pub fn into_sockets(self) -> (UdpSocket, UdpSocket) {
        (self.rtp, self.rtcp)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{collections::HashSet, time::Duration};

    #[tokio::test]
    async fn reserves_adjacent_loopback_ports() {
        let pair = SocketPair::bind().await.unwrap();

        let rtp = pair.rtp_addr().unwrap();
        let rtcp = pair.rtcp_addr().unwrap();

        assert!(rtp.ip().is_loopback());
        assert!(rtcp.ip().is_loopback());
        assert_eq!(rtcp.port(), rtp.port() + 1);
        assert_eq!(rtp.port() % 2, 0);
        assert_eq!(rtcp.port() % 2, 1);

        assert!(UdpSocket::bind(rtp).await.is_err());
        assert!(UdpSocket::bind(rtcp).await.is_err());
    }

    #[tokio::test]
    async fn simultaneous_pairs_do_not_overlap() {
        let mut pairs = Vec::new();
        let mut addresses = HashSet::new();

        for _ in 0..16 {
            let pair = SocketPair::bind().await.unwrap();

            assert_eq!(pair.rtp_addr().unwrap().port() % 2, 0);
            assert_eq!(pair.rtcp_addr().unwrap().port() % 2, 1);
            assert!(addresses.insert(pair.rtp_addr().unwrap()));
            assert!(addresses.insert(pair.rtcp_addr().unwrap()));

            pairs.push(pair);
        }

        assert_eq!(addresses.len(), 32);
        assert_eq!(pairs.len(), 16);
    }

    #[tokio::test]
    async fn receives_rtp_and_rtcp_independently() {
        let pair = SocketPair::bind().await.unwrap();

        let sender = UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();

        sender
            .send_to(b"rtp", pair.rtp_addr().unwrap())
            .await
            .unwrap();

        sender
            .send_to(b"rtcp", pair.rtcp_addr().unwrap())
            .await
            .unwrap();

        let mut buffer = [0u8; 16];

        let count = tokio::time::timeout(Duration::from_secs(2), pair.rtp().recv(&mut buffer))
            .await
            .unwrap()
            .unwrap();

        assert_eq!(&buffer[..count], b"rtp");

        let count = tokio::time::timeout(Duration::from_secs(2), pair.rtcp().recv(&mut buffer))
            .await
            .unwrap()
            .unwrap();

        assert_eq!(&buffer[..count], b"rtcp");
    }

    #[tokio::test]
    async fn dropping_pair_releases_both_ports() {
        let pair = SocketPair::bind().await.unwrap();

        let rtp = pair.rtp_addr().unwrap();
        let rtcp = pair.rtcp_addr().unwrap();

        drop(pair);

        let first = UdpSocket::bind(rtp).await.unwrap();
        let second = UdpSocket::bind(rtcp).await.unwrap();

        assert_eq!(first.local_addr().unwrap(), rtp);
        assert_eq!(second.local_addr().unwrap(), rtcp);
    }

    #[tokio::test]
    async fn ownership_transfer_preserves_reservations() {
        let pair = SocketPair::bind().await.unwrap();

        let rtp_addr = pair.rtp_addr().unwrap();
        let rtcp_addr = pair.rtcp_addr().unwrap();

        let (rtp, rtcp) = pair.into_sockets();

        assert_eq!(rtp.local_addr().unwrap(), rtp_addr);
        assert_eq!(rtcp.local_addr().unwrap(), rtcp_addr);

        assert!(UdpSocket::bind(rtp_addr).await.is_err());
        assert!(UdpSocket::bind(rtcp_addr).await.is_err());
    }
}
