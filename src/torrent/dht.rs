//! Optional bounded bootstrap-contact checkpoints and discovery observability
//! for the librqbit DHT.
//!
//! These checkpoints rebuild discovery after restart; they do not restore node
//! identity, routing buckets, peer announcements or private torrent information.
//! Contact admission is not transport-wide destination filtering: see ADR 0006.
//!
//! When public discovery is explicitly enabled under `NodePolicy::PublicUnicast`,
//! the four standard public BitTorrent DHT routers (`DEFAULT_BOOTSTRAP_ROUTERS`)
//! are always combined with caller-supplied additional contacts and validated
//! persisted contacts so stale or empty stores never starve public bootstrap.
use super::dht_store::{Snapshot, Store};
use crate::{CancellationToken, Error, Result};
use std::{
    collections::HashSet,
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Mutex;

/// The four standard public BitTorrent mainline DHT routers.
///
/// Always included when public discovery is explicitly enabled under
/// [`NodePolicy::PublicUnicast`]; never included for private torrents or
/// [`NodePolicy::Pinned`] test networks.
pub const DEFAULT_BOOTSTRAP_ROUTERS: [&str; 4] = [
    "router.bittorrent.com:6881",
    "router.utorrent.com:6881",
    "dht.transmissionbt.com:6881",
    "dht.aelitis.com:6881",
];

/// Maximum number of additional DHT contacts accepted per configuration.
pub const MAX_ADDITIONAL_CONTACTS: usize = 64;

/// A validated DHT bootstrap contact (distinct from BitTorrent payload peers).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum DhtContact {
    /// Numeric IPv4/IPv6 UDP DHT endpoint.
    Socket(SocketAddr),
    /// Hostname and UDP port resolved through the engine's destination policy.
    HostPort {
        /// Validated DNS hostname (no scheme, path, whitespace, or credentials).
        host: String,
        /// Non-zero UDP port.
        port: u16,
    },
}

impl DhtContact {
    /// Create a numeric DHT contact after validating port and address usability.
    pub fn socket(address: SocketAddr) -> Result<Self> {
        if !usable(address) {
            return Err(Error::Invalid("unusable DHT contact socket address".into()));
        }
        Ok(Self::Socket(address))
    }

    /// Create a hostname:port DHT contact after strict host/port validation.
    pub fn host_port(host: impl Into<String>, port: u16) -> Result<Self> {
        if port == 0 {
            return Err(Error::Invalid("DHT contact port must be non-zero".into()));
        }
        let raw = host.into();
        let trimmed = raw.trim().trim_end_matches('.');
        if let Ok(ip) = trimmed.parse::<IpAddr>() {
            return Self::socket(SocketAddr::new(ip, port));
        }
        if !is_valid_hostname(trimmed) {
            return Err(Error::Invalid("invalid DHT contact hostname".into()));
        }
        Ok(Self::HostPort {
            host: trimmed.to_ascii_lowercase(),
            port,
        })
    }

    /// Parse either `"ip:port"`, `"[ipv6]:port"`, or `"host:port"` into a [`DhtContact`].
    pub fn parse(raw: &str) -> Result<Self> {
        let trimmed = raw.trim();
        if trimmed.is_empty() || trimmed.contains("://") {
            return Err(Error::Invalid("invalid DHT contact format".into()));
        }
        if let Ok(addr) = trimmed.parse::<SocketAddr>() {
            return Self::socket(addr);
        }
        let (host, port_str) = trimmed
            .rsplit_once(':')
            .ok_or_else(|| Error::Invalid("DHT contact must include :port".into()))?;
        let port = port_str
            .parse::<u16>()
            .map_err(|_| Error::Invalid("invalid DHT contact port".into()))?;
        Self::host_port(host, port)
    }

    /// Canonical `"host:port"` or `"[ipv6]:port"` representation for librqbit.
    pub fn to_bootstrap_string(&self) -> String {
        match self {
            Self::Socket(addr) => addr.to_string(),
            Self::HostPort { host, port } => format!("{host}:{port}"),
        }
    }

    fn canonical_key(&self) -> String {
        self.to_bootstrap_string().to_ascii_lowercase()
    }
}

fn is_valid_hostname(host: &str) -> bool {
    if host.is_empty() || host.len() > 253 {
        return false;
    }
    if host.eq_ignore_ascii_case("localhost") || host.to_ascii_lowercase().ends_with(".localhost") {
        return false;
    }
    host.split('.').all(|label| {
        !label.is_empty()
            && label.len() <= 63
            && !label.starts_with('-')
            && !label.ends_with('-')
            && label
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    })
}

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
    /// Check whether a numeric UDP endpoint is permitted by this contact policy.
    pub fn permits(&self, address: SocketAddr) -> bool {
        if !usable(address) {
            return false;
        }
        match self {
            Self::Pinned(allowed) => allowed.contains(&address),
            Self::PublicUnicast => public_unicast(address.ip()),
        }
    }

    fn permits_contact(&self, contact: &DhtContact) -> bool {
        match (self, contact) {
            (_, DhtContact::Socket(addr)) => self.permits(*addr),
            (Self::PublicUnicast, DhtContact::HostPort { host, port }) => {
                *port != 0 && is_valid_hostname(host)
            }
            // Pinned networks only admit explicit numeric endpoints.
            (Self::Pinned(_), DhtContact::HostPort { .. }) => false,
        }
    }
}

/// Bootstrap and checkpoint budgets; enabling this requires public discovery.
#[derive(Clone)]
pub struct Config {
    /// Explicit numeric initial contacts.
    pub bootstrap_nodes: Vec<SocketAddr>,
    /// Additional DHT contacts (host:port or numeric), deduplicated with
    /// default routers (in public mode) and restored store contacts.
    pub additional_contacts: Vec<DhtContact>,
    /// Maximum restored/retained contacts admitted, from 1 to 4096.
    /// Standard public routers are never evicted by this cap.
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
            additional_contacts: Vec::new(),
            max_nodes: 512,
            timeout: Duration::from_secs(2),
            policy: NodePolicy::PublicUnicast,
        }
    }
}

/// Resolved bootstrap plan combining default routers, caller contacts, and
/// validated persisted contacts.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BootstrapPlan {
    /// Deduplicated bootstrap addresses (`host:port` or numeric `ip:port`).
    pub addrs: Vec<String>,
    /// Count of standard public DHT routers included (4 in public mode, 0 in pinned/private).
    pub configured_routers: usize,
    /// Count of caller-provided additional/configured DHT contacts admitted.
    pub additional_contacts: usize,
    /// Count of persisted store contacts restored and admitted.
    pub restored_contacts: usize,
    /// Count of invalid, duplicate, or policy-rejected contacts discarded.
    pub discarded_contacts: usize,
}

/// Actual checkpoint counts distinguishing observed vs genuinely responsive nodes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Checkpoint {
    /// Distinct admitted contacts currently present in the routing tables.
    pub observed_nodes: usize,
    /// Distinct admitted contacts confirmed responsive (`NodeStatus::Good`).
    pub responsive_nodes: usize,
    /// Distinct contacts successfully persisted to the store.
    pub saved_nodes: usize,
    /// Contacts discarded as unresponsive (`Bad`), unverified, or policy-rejected.
    pub discarded_nodes: usize,
}

/// Real-time DHT discovery observability snapshot.
///
/// Differentiates configured/restored contacts from routing-table nodes that
/// have actually responded to DHT queries.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DhtDiscoverySnapshot {
    /// Standard public routers included in the active bootstrap plan.
    pub configured_routers: usize,
    /// Additional caller-supplied DHT contacts admitted into bootstrap.
    pub additional_contacts: usize,
    /// Persisted contacts restored from the store into bootstrap.
    pub restored_contacts: usize,
    /// Contacts discarded during bootstrap or checkpoint validation.
    pub discarded_contacts: usize,
    /// Current IPv4 routing table size reported by librqbit DHT.
    pub routing_table_v4: usize,
    /// Current IPv6 routing table size reported by librqbit DHT.
    pub routing_table_v6: usize,
    /// Routing table nodes currently classified as responsive (`Good`).
    pub responsive_nodes: usize,
    /// Routing table nodes classified as `Questionable` or `Unknown`.
    pub questionable_nodes: usize,
    /// Routing table nodes classified as `Bad` (repeated failures).
    pub bad_nodes: usize,
    /// In-flight DHT queries awaiting response.
    pub outstanding_requests: usize,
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
            || config.additional_contacts.len() > MAX_ADDITIONAL_CONTACTS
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
        for contact in &result.config.additional_contacts {
            if !result.config.policy.permits_contact(contact) {
                return Err(Error::Invalid(
                    "additional DHT contact rejected by endpoint policy".into(),
                ));
            }
        }
        Ok(result)
    }

    /// Active contact admission policy.
    pub fn policy(&self) -> &NodePolicy {
        &self.config.policy
    }

    /// Maximum retained contact count.
    pub fn max_nodes(&self) -> usize {
        self.config.max_nodes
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

    /// Build a deduplicated, policy-validated [`BootstrapPlan`].
    ///
    /// - Under [`NodePolicy::PublicUnicast`] with `public_discovery == true`,
    ///   the four [`DEFAULT_BOOTSTRAP_ROUTERS`] are **always** included first,
    ///   followed by validated additional contacts, configured numeric contacts,
    ///   and bounded valid persisted contacts. Invalid or stale store entries
    ///   are discarded and counted instead of blocking public bootstrap.
    /// - Under [`NodePolicy::Pinned`], no public routers are ever added and
    ///   at least one explicitly permitted numeric contact is required.
    pub async fn resolve_bootstrap(
        &self,
        public_discovery: bool,
        extra_contacts: &[DhtContact],
        cancel: &CancellationToken,
    ) -> Result<BootstrapPlan> {
        if !public_discovery {
            return Err(Error::Invalid(
                "DHT bootstrap requires explicit public discovery".into(),
            ));
        }
        let _operation = crate::core::bounded(cancel, self.config.timeout, async {
            Ok(self.operation.lock().await)
        })
        .await?;

        let mut plan = BootstrapPlan::default();
        let mut seen = HashSet::new();
        let is_public = matches!(self.config.policy, NodePolicy::PublicUnicast);

        if is_public {
            for router in DEFAULT_BOOTSTRAP_ROUTERS {
                let key = router.to_ascii_lowercase();
                if seen.insert(key) {
                    plan.addrs.push(router.to_owned());
                    plan.configured_routers += 1;
                }
            }
        }

        let extra_limit = self.config.max_nodes;
        let mut non_router_added = 0usize;

        for contact in self
            .config
            .additional_contacts
            .iter()
            .chain(extra_contacts.iter())
        {
            if !self.config.policy.permits_contact(contact) {
                if !is_public {
                    return Err(Error::Invalid(
                        "DHT contact rejected by endpoint policy".into(),
                    ));
                }
                plan.discarded_contacts += 1;
                continue;
            }
            let key = contact.canonical_key();
            if !seen.insert(key) {
                continue;
            }
            if non_router_added < extra_limit {
                plan.addrs.push(contact.to_bootstrap_string());
                plan.additional_contacts += 1;
                non_router_added += 1;
            } else {
                plan.discarded_contacts += 1;
            }
        }

        for node in &self.config.bootstrap_nodes {
            let formatted = node.to_string();
            let key = formatted.to_ascii_lowercase();
            if !seen.insert(key) {
                continue;
            }
            if non_router_added < extra_limit {
                plan.addrs.push(formatted);
                plan.additional_contacts += 1;
                non_router_added += 1;
            } else {
                plan.discarded_contacts += 1;
            }
        }

        let stored = self.store.load(cancel).await?;
        let stored_nodes = stored.map_or_else(Vec::new, |snapshot| snapshot.nodes);
        if !is_public {
            self.validate(&stored_nodes)?;
        }
        for node in stored_nodes {
            if !self.config.policy.permits(node) {
                plan.discarded_contacts += 1;
                continue;
            }
            let formatted = node.to_string();
            let key = formatted.to_ascii_lowercase();
            if !seen.insert(key) {
                continue;
            }
            if non_router_added < extra_limit {
                plan.addrs.push(formatted);
                plan.restored_contacts += 1;
                non_router_added += 1;
            } else {
                plan.discarded_contacts += 1;
            }
        }

        if plan.addrs.is_empty() {
            return Err(Error::Invalid(
                "DHT contact persistence needs explicit or restored bootstrap nodes".into(),
            ));
        }
        Ok(plan)
    }

    /// Persist responsive DHT contacts observed in `session` without artificially
    /// renewing dead or unresponsive contacts.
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
        let now = Instant::now();
        let (responsive, fallback_observed, observed_nodes, bad_nodes) =
            dht.with_routing_tables(|v4, v6| {
                let mut responsive = Vec::new();
                let mut fallback_observed = Vec::new();
                let mut seen = HashSet::new();
                let mut bad_count = 0usize;
                for node in v4.iter().chain(v6.iter()).take(self.config.max_nodes * 2) {
                    let address = node.addr();
                    if !self.config.policy.permits(address) || !seen.insert(address) {
                        continue;
                    }
                    match classify_node_status(&node.status(now)) {
                        ObservedNodeHealth::Responsive => {
                            if responsive.len() < self.config.max_nodes {
                                responsive.push(address);
                            }
                        }
                        ObservedNodeHealth::Bad => {
                            bad_count += 1;
                        }
                        ObservedNodeHealth::Questionable => {
                            if fallback_observed.len() < self.config.max_nodes {
                                fallback_observed.push(address);
                            }
                        }
                    }
                }
                let total_observed = responsive.len() + fallback_observed.len();
                (responsive, fallback_observed, total_observed, bad_count)
            });

        let responsive_nodes = responsive.len();
        let is_pinned = matches!(self.config.policy, NodePolicy::Pinned(_));
        let mut nodes = responsive;
        // In pinned local fixtures, accept non-Bad observed nodes if Good hasn't settled yet.
        if is_pinned && nodes.is_empty() {
            nodes.extend(
                fallback_observed
                    .into_iter()
                    .take(self.config.max_nodes.saturating_sub(nodes.len())),
            );
        }

        // Never overwrite an existing store with an empty snapshot if no live
        // responsive nodes were observed yet — preserve existing store data
        // without artificially refreshing timestamps on dead entries.
        if nodes.is_empty() {
            return Ok(Checkpoint {
                observed_nodes,
                responsive_nodes,
                saved_nodes: 0,
                discarded_nodes: bad_nodes,
            });
        }

        let snapshot = Snapshot { nodes };
        self.store.save(&snapshot, cancel).await?;
        Ok(Checkpoint {
            observed_nodes,
            responsive_nodes,
            saved_nodes: snapshot.nodes.len(),
            discarded_nodes: bad_nodes,
        })
    }
}

/// Build a public-only [`BootstrapPlan`] when no [`Contacts`] store is attached.
pub(super) fn public_bootstrap_plan(extra_contacts: &[DhtContact]) -> BootstrapPlan {
    let mut plan = BootstrapPlan::default();
    let mut seen = HashSet::new();
    let policy = NodePolicy::PublicUnicast;

    for router in DEFAULT_BOOTSTRAP_ROUTERS {
        let key = router.to_ascii_lowercase();
        if seen.insert(key) {
            plan.addrs.push(router.to_owned());
            plan.configured_routers += 1;
        }
    }

    for contact in extra_contacts.iter().take(MAX_ADDITIONAL_CONTACTS) {
        if !policy.permits_contact(contact) {
            plan.discarded_contacts += 1;
            continue;
        }
        let key = contact.canonical_key();
        if seen.insert(key) {
            plan.addrs.push(contact.to_bootstrap_string());
            plan.additional_contacts += 1;
        }
    }

    plan
}

/// Inspect live DHT routing tables and stats from a running librqbit session.
pub(super) fn inspect_session_dht(
    session: &librqbit::Session,
    policy: &NodePolicy,
    max_nodes: usize,
    plan: &BootstrapPlan,
) -> DhtDiscoverySnapshot {
    let mut snapshot = DhtDiscoverySnapshot {
        configured_routers: plan.configured_routers,
        additional_contacts: plan.additional_contacts,
        restored_contacts: plan.restored_contacts,
        discarded_contacts: plan.discarded_contacts,
        ..DhtDiscoverySnapshot::default()
    };
    let Some(dht) = session.get_dht() else {
        return snapshot;
    };
    let stats = dht.stats();
    snapshot.routing_table_v4 = stats.routing_table_size;
    snapshot.routing_table_v6 = stats.routing_table_size_v6;
    snapshot.outstanding_requests = stats.outstanding_requests;

    let now = Instant::now();
    dht.with_routing_tables(|v4, v6| {
        for node in v4.iter().chain(v6.iter()).take(max_nodes.saturating_mul(2)) {
            if !policy.permits(node.addr()) {
                continue;
            }
            match classify_node_status(&node.status(now)) {
                ObservedNodeHealth::Responsive => snapshot.responsive_nodes += 1,
                ObservedNodeHealth::Bad => snapshot.bad_nodes += 1,
                ObservedNodeHealth::Questionable => {
                    snapshot.questionable_nodes += 1;
                }
            }
        }
    });
    snapshot
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ObservedNodeHealth {
    Responsive,
    Questionable,
    Bad,
}

fn classify_node_status(status: &impl std::fmt::Debug) -> ObservedNodeHealth {
    match format!("{status:?}").as_str() {
        "Good" => ObservedNodeHealth::Responsive,
        "Bad" => ObservedNodeHealth::Bad,
        _ => ObservedNodeHealth::Questionable,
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
    streamforge_librqbit_core::network_policy::public_unicast(ip)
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

    #[test]
    fn dht_contact_parses_valid_and_rejects_invalid_inputs() {
        assert!(DhtContact::parse("router.bittorrent.com:6881").is_ok());
        assert!(DhtContact::parse("8.8.8.8:6881").is_ok());
        assert!(DhtContact::parse("[2606:4700:4700::1111]:6881").is_ok());
        assert!(DhtContact::parse("http://router.bittorrent.com:6881").is_err());
        assert!(DhtContact::parse("localhost:6881").is_err());
        assert!(DhtContact::parse("router.bittorrent.com:0").is_err());
        assert!(DhtContact::parse("missing-port").is_err());
    }

    #[tokio::test]
    async fn public_bootstrap_always_combines_four_default_routers_and_filters_invalid_store() {
        let store = Arc::new(MemoryStore::new(Limits::default()).unwrap());
        let contacts = Contacts::new(store.clone(), Config::default()).unwrap();
        let cancel = CancellationToken::new();

        // Private / disabled public discovery is always rejected.
        assert!(
            contacts
                .resolve_bootstrap(false, &[], &cancel)
                .await
                .is_err()
        );

        // Empty store in public mode still returns all 4 standard public routers.
        let plan = contacts
            .resolve_bootstrap(true, &[], &cancel)
            .await
            .unwrap();
        assert_eq!(plan.configured_routers, 4);
        assert_eq!(plan.addrs.len(), 4);
        for router in DEFAULT_BOOTSTRAP_ROUTERS {
            assert!(plan.addrs.contains(&router.to_owned()));
        }

        // Poisoned store with private IP + valid public IP: discards private, keeps 4 defaults + valid public.
        store
            .save(
                &Snapshot {
                    nodes: vec![
                        "127.0.0.1:6881".parse().unwrap(),
                        "8.8.8.8:6881".parse().unwrap(),
                    ],
                },
                &cancel,
            )
            .await
            .unwrap();
        let extra = vec![
            DhtContact::parse("dht.libtorrent.org:25401").unwrap(),
            DhtContact::parse("router.bittorrent.com:6881").unwrap(), // duplicate of default
        ];
        let plan = contacts
            .resolve_bootstrap(true, &extra, &cancel)
            .await
            .unwrap();
        assert_eq!(plan.configured_routers, 4);
        assert_eq!(plan.additional_contacts, 1);
        assert_eq!(plan.restored_contacts, 1);
        assert_eq!(plan.discarded_contacts, 1);
        assert!(plan.addrs.contains(&"dht.libtorrent.org:25401".to_owned()));
        assert!(plan.addrs.contains(&"8.8.8.8:6881".to_owned()));
        assert!(!plan.addrs.contains(&"127.0.0.1:6881".to_owned()));

        // Pinned mode never adds public routers and rejects unauthorized store entries.
        let node: SocketAddr = "127.0.0.1:6881".parse().unwrap();
        let pinned_store = Arc::new(MemoryStore::new(Limits::default()).unwrap());
        let pinned = Contacts::new(
            pinned_store.clone(),
            Config {
                bootstrap_nodes: Vec::new(),
                policy: NodePolicy::Pinned(vec![node]),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(pinned.resolve_bootstrap(true, &[], &cancel).await.is_err());

        let pinned_with_seed = Contacts::new(
            pinned_store,
            Config {
                bootstrap_nodes: vec![node],
                policy: NodePolicy::Pinned(vec![node]),
                ..Default::default()
            },
        )
        .unwrap();
        let pinned_plan = pinned_with_seed
            .resolve_bootstrap(true, &[], &cancel)
            .await
            .unwrap();
        assert_eq!(pinned_plan.configured_routers, 0);
        assert_eq!(pinned_plan.addrs, [node.to_string()]);

        cancel.cancel();
        assert!(matches!(
            pinned_with_seed.resolve_bootstrap(true, &[], &cancel).await,
            Err(Error::Cancelled)
        ));
    }
}
