//! Optional bounded bootstrap-contact checkpoints for the existing librqbit DHT.
//!
//! These checkpoints rebuild discovery after restart; they do not restore node
//! identity, routing buckets, peer announcements or private torrent information.
//! Contact admission is not transport-wide destination filtering: see ADR 0006.
use super::dht_store::{Snapshot, Store};
use crate::{CancellationToken, Error, Result};
use std::{
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::Duration,
};
use tokio::sync::Mutex;

/// Which numeric endpoints may enter a bootstrap checkpoint.
#[derive(Clone)]
pub enum NodePolicy {
    /// Conservative public unicast; rejects special-purpose/transition ranges.
    PublicUnicast,
    /// Explicit finite endpoints, including constrained local test networks.
    /// This is caller consent, not permission inferred from persisted data.
    Pinned(Vec<SocketAddr>),
}
impl NodePolicy {
    fn permits(&self, address: SocketAddr) -> bool {
        if !usable(address) {
            return false;
        }
        match self {
            Self::Pinned(allowed) => allowed.contains(&address),
            Self::PublicUnicast => public_unicast(address.ip()),
        }
    }
}
/// Bootstrap and checkpoint budgets; enabling this requires public discovery.
#[derive(Clone)]
pub struct Config {
    /// Explicit numeric initial contacts. No hidden DNS/bootstrap fallback occurs.
    /// At least one configured or restored contact is required on each open.
    pub bootstrap_nodes: Vec<SocketAddr>,
    /// Maximum contacts admitted/collected/retained, from 1 to 4096.
    pub max_nodes: usize,
    /// Deadline for shared checkpoint admission. Stores supply their own I/O
    /// deadlines and cooperative cleanup may outlast a stalled filesystem.
    pub timeout: Duration,
    /// Admission policy for configured, restored and newly observed contacts.
    pub policy: NodePolicy,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            bootstrap_nodes: Vec::new(),
            max_nodes: 512,
            timeout: Duration::from_secs(2),
            policy: NodePolicy::PublicUnicast,
        }
    }
}
/// Actual checkpoint counts. Configured/restored seeds may be retained even
/// before the current DHT has received a response from them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Checkpoint {
    /// Distinct admitted contacts observed in the current routing tables.
    pub observed_nodes: usize,
    /// Distinct contacts successfully saved, including retained/configured seeds.
    pub saved_nodes: usize,
}
/// Shared checkpoint owner. All sessions using this handle serialize store updates.
/// No background task or global session map is started. Store implementations
/// retain their own byte/allocation limits in addition to this contact limit.
pub struct Contacts {
    store: Arc<dyn Store>,
    config: Config,
    operation: Mutex<()>,
}
impl Contacts {
    /// Validate configuration without network or filesystem I/O.
    pub fn new(store: Arc<dyn Store>, config: Config) -> Result<Self> {
        if config.max_nodes == 0
            || config.max_nodes > 4096
            || config.bootstrap_nodes.len() > config.max_nodes
            || config.timeout.is_zero()
            || tokio::time::Instant::now()
                .checked_add(config.timeout)
                .is_none()
        {
            return Err(Error::Invalid("invalid DHT contact limits".into()));
        }
        if let NodePolicy::Pinned(nodes) = &config.policy
            && (nodes.is_empty()
                || nodes.len() > config.max_nodes
                || nodes.iter().any(|node| !usable(*node)))
        {
            return Err(Error::Invalid("invalid pinned DHT contacts".into()));
        }
        let result = Self {
            store,
            config,
            operation: Mutex::new(()),
        };
        result.validate(&result.config.bootstrap_nodes)?;
        Ok(result)
    }
    fn validate(&self, nodes: &[SocketAddr]) -> Result<()> {
        if nodes.len() > self.config.max_nodes {
            return Err(Error::Exhausted("DHT contact count"));
        }
        if nodes.iter().any(|node| !self.config.policy.permits(*node)) {
            return Err(Error::Invalid(
                "DHT contact rejected by endpoint policy".into(),
            ));
        }
        Ok(())
    }
    pub(super) async fn bootstrap(&self, cancel: &CancellationToken) -> Result<Vec<String>> {
        let _operation = crate::core::bounded(cancel, self.config.timeout, async {
            Ok(self.operation.lock().await)
        })
        .await?;
        let stored = self.store.load(cancel).await?;
        let mut nodes = stored.map_or_else(Vec::new, |snapshot| snapshot.nodes);
        self.validate(&nodes)?;
        for node in &self.config.bootstrap_nodes {
            if !nodes.contains(node) && nodes.len() < self.config.max_nodes {
                nodes.push(*node);
            }
        }
        if nodes.is_empty() {
            return Err(Error::Invalid(
                "DHT contact persistence needs explicit or restored bootstrap nodes".into(),
            ));
        }
        Ok(nodes.iter().map(ToString::to_string).collect())
    }
    pub(super) async fn checkpoint(
        &self,
        session: &librqbit::Session,
        cancel: &CancellationToken,
    ) -> Result<Checkpoint> {
        let _operation = crate::core::bounded(cancel, self.config.timeout, async {
            Ok(self.operation.lock().await)
        })
        .await?;
        let dht = session
            .get_dht()
            .ok_or(Error::Unsupported("DHT is disabled"))?;
        let mut nodes = dht.with_routing_tables(|v4, v6| {
            let mut nodes = Vec::new();
            // Bound traversal as well as retained data. Endpoint validation does
            // not retroactively authorize upstream packets used to learn nodes.
            for node in v4.iter().chain(v6.iter()).take(self.config.max_nodes * 2) {
                let address = node.addr();
                if self.config.policy.permits(address)
                    && !nodes.contains(&address)
                    && nodes.len() < self.config.max_nodes
                {
                    nodes.push(address);
                }
            }
            nodes
        });
        let observed_nodes = nodes.len();
        if let Some(previous) = self.store.load(cancel).await? {
            self.validate(&previous.nodes)?;
            for node in previous.nodes {
                if nodes.len() == self.config.max_nodes {
                    break;
                }
                if !nodes.contains(&node) {
                    nodes.push(node);
                }
            }
        }
        for node in &self.config.bootstrap_nodes {
            if nodes.len() == self.config.max_nodes {
                break;
            }
            if !nodes.contains(node) {
                nodes.push(*node);
            }
        }
        let snapshot = Snapshot { nodes };
        self.store.save(&snapshot, cancel).await?;
        Ok(Checkpoint {
            observed_nodes,
            saved_nodes: snapshot.nodes.len(),
        })
    }
}
fn usable(address: SocketAddr) -> bool {
    address.port() != 0
        && !address.ip().is_unspecified()
        && !address.ip().is_multicast()
        && match address {
            SocketAddr::V4(address) => !address.ip().is_broadcast(),
            SocketAddr::V6(address) => {
                address.scope_id() == 0
                    && address.flowinfo() == 0
                    && address.ip().to_ipv4_mapped().is_none()
            }
        }
}
// Conservative contact admission, based on IANA special-purpose registries.
// Intentionally rejects globally reachable special-purpose exceptions too.
fn public_unicast(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            let [a, b, c, _] = ip.octets();
            a > 0
                && a < 224
                && a != 10
                && a != 127
                && !(a == 100 && (64..=127).contains(&b))
                && !(a == 169 && b == 254)
                && !(a == 172 && (16..=31).contains(&b))
                && !(a == 192
                    && (b == 168
                        || (b == 0 && (c == 0 || c == 2))
                        || (b == 31 && c == 196)
                        || (b == 52 && c == 193)
                        || (b == 88 && c == 99)
                        || (b == 175 && c == 48)))
                && !(a == 198 && (b == 18 || b == 19 || (b == 51 && c == 100)))
                && !(a == 203 && b == 0 && c == 113)
        }
        IpAddr::V6(ip) => {
            let s = ip.segments();
            s[0] & 0xe000 == 0x2000
                && !(s[0] == 0x2001 && (s[1] < 0x0200 || s[1] == 0x0db8))
                && s[0] != 0x2002
                && !(s[0] == 0x2620 && s[1] == 0x004f && s[2] == 0x8000)
                && !(s[0] == 0x3fff && s[1] & 0xf000 == 0)
        }
    }
}
#[cfg(test)]
mod tests {
    use super::super::dht_store::{Limits, MemoryStore};
    use super::*;
    #[test]
    fn public_contact_policy_rejects_special_and_transition_ranges() {
        let policy = NodePolicy::PublicUnicast;
        for ip in [
            "0.0.0.1",
            "10.0.0.1",
            "100.64.0.1",
            "127.0.0.1",
            "169.254.169.254",
            "172.31.1.1",
            "192.0.0.9",
            "192.0.2.1",
            "192.31.196.1",
            "192.52.193.1",
            "192.88.99.1",
            "192.168.0.1",
            "192.175.48.1",
            "198.18.0.1",
            "198.51.100.1",
            "203.0.113.1",
            "224.0.0.1",
            "240.1.1.1",
            "::1",
            "::ffff:8.8.8.8",
            "64:ff9b::808:808",
            "fc00::1",
            "fe80::1",
            "ff02::1",
            "2001::1",
            "2001:db8::1",
            "2002::1",
            "2620:4f:8000::1",
            "3fff::1",
        ] {
            assert!(
                !policy.permits(SocketAddr::new(ip.parse().unwrap(), 6881)),
                "unexpected public admission {ip}"
            );
        }
        for ip in ["8.8.8.8", "1.1.1.1", "2606:4700:4700::1111"] {
            assert!(policy.permits(SocketAddr::new(ip.parse().unwrap(), 6881)));
        }
    }
    #[tokio::test]
    async fn bootstrap_has_no_implicit_public_fallback_and_revalidates_store() {
        let store = Arc::new(MemoryStore::new(Limits::default()).unwrap());
        let contacts = Contacts::new(store.clone(), Config::default()).unwrap();
        let cancel = CancellationToken::new();
        assert!(contacts.bootstrap(&cancel).await.is_err());
        store
            .save(
                &Snapshot {
                    nodes: vec!["127.0.0.1:6881".parse().unwrap()],
                },
                &cancel,
            )
            .await
            .unwrap();
        assert!(contacts.bootstrap(&cancel).await.is_err());
        let node = "127.0.0.1:6881".parse().unwrap();
        let contacts = Contacts::new(
            store,
            Config {
                bootstrap_nodes: vec![node],
                policy: NodePolicy::Pinned(vec![node]),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            contacts.bootstrap(&cancel).await.unwrap(),
            [node.to_string()]
        );
        cancel.cancel();
        assert!(matches!(
            contacts.bootstrap(&cancel).await,
            Err(Error::Cancelled)
        ));
    }
}
