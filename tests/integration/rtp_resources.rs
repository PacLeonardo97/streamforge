//! Real UDP ownership observations distinguish release from consumer transfer.
use std::time::Duration;
use streamforge_rs::rtp::transport::{ResourceObserver, SocketPair};
use tokio::net::UdpSocket;

#[tokio::test]
async fn actual_bound_handles_are_released_after_receive_timeout() {
    let resources = ResourceObserver::new();
    let pair = SocketPair::bind_observed(resources.clone()).await.unwrap();
    let addresses = [pair.rtp_addr().unwrap(), pair.rtcp_addr().unwrap()];
    let snapshot = pair.resources().snapshot();
    assert_eq!(snapshot.owned_socket_handles, 2);
    assert_eq!(snapshot.bound, snapshot.released + 2);
    assert_eq!(snapshot.transferred, 0);
    for address in addresses {
        assert!(UdpSocket::bind(address).await.is_err());
    }
    let mut packet = [0; 32];
    assert!(
        tokio::time::timeout(Duration::from_millis(10), pair.rtp().recv(&mut packet))
            .await
            .is_err()
    );
    assert_eq!(resources.snapshot().owned_socket_handles, 2);
    drop(pair);
    let snapshot = resources.snapshot();
    assert_eq!(snapshot.owned_socket_handles, 0);
    assert_eq!(snapshot.bound, snapshot.released);
    assert_eq!(snapshot.transferred, 0);
    for address in addresses {
        let socket = UdpSocket::bind(address).await.unwrap();
        assert_eq!(socket.local_addr().unwrap(), address);
    }
}

#[tokio::test]
async fn native_transfer_does_not_claim_ports_closed() {
    let resources = ResourceObserver::new();
    let pair = SocketPair::bind_observed(resources.clone()).await.unwrap();
    let addresses = [pair.rtp_addr().unwrap(), pair.rtcp_addr().unwrap()];
    let sockets = pair.into_sockets();
    let snapshot = resources.snapshot();
    assert_eq!(snapshot.owned_socket_handles, 0);
    assert_eq!(snapshot.transferred, 2);
    assert_eq!(snapshot.bound, snapshot.released + snapshot.transferred);
    for address in addresses {
        assert!(UdpSocket::bind(address).await.is_err());
    }
    drop(sockets);
    assert_eq!(resources.snapshot(), snapshot);
    for address in addresses {
        assert!(UdpSocket::bind(address).await.is_ok());
    }
}

#[tokio::test]
async fn concurrent_pairs_share_one_bounded_scalar_scope() {
    let resources = ResourceObserver::new();
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..16 {
        let observer = resources.clone();
        tasks.spawn(async move { SocketPair::bind_observed(observer).await.unwrap() });
    }
    let mut pairs = Vec::new();
    while let Some(pair) = tasks.join_next().await {
        pairs.push(pair.unwrap());
    }
    assert_eq!(resources.snapshot().owned_socket_handles, 32);
    let isolated = SocketPair::bind().await.unwrap();
    assert_eq!(isolated.resources().snapshot().owned_socket_handles, 2);
    assert_eq!(resources.snapshot().owned_socket_handles, 32);
    drop(pairs);
    let snapshot = resources.snapshot();
    assert_eq!(snapshot.owned_socket_handles, 0);
    assert_eq!(snapshot.bound, snapshot.released);
    assert_eq!(snapshot.transferred, 0);
    assert_eq!(isolated.resources().snapshot().owned_socket_handles, 2);
}

#[cfg(feature = "ffmpeg")]
#[tokio::test]
async fn ffmpeg_tracks_share_scope_and_rejected_configuration_binds_nothing() {
    use streamforge_rs::ffmpeg::rtp_output::{Config, RtpOutput};
    let resources = ResourceObserver::new();
    assert!(
        RtpOutput::bind_observed(
            Config {
                video: false,
                audio: false,
                ..Config::default()
            },
            resources.clone()
        )
        .await
        .is_err()
    );
    assert_eq!(resources.snapshot().bound, 0);
    let output = RtpOutput::bind_observed(Config::default(), resources.clone())
        .await
        .unwrap();
    assert_eq!(output.resources().snapshot().owned_socket_handles, 4);
    assert_eq!(
        output
            .video()
            .unwrap()
            .resources()
            .snapshot()
            .owned_socket_handles,
        4
    );
    assert_eq!(
        output
            .audio()
            .unwrap()
            .resources()
            .snapshot()
            .owned_socket_handles,
        4
    );
    drop(output);
    let snapshot = resources.snapshot();
    assert_eq!(snapshot.owned_socket_handles, 0);
    assert_eq!(snapshot.bound, snapshot.released);
}
