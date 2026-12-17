//! Guarded tracker requests, with a single authorized resolution per HTTP hop.
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use std::{io, net::SocketAddr, sync::Arc, time::Duration};
use streamforge_librqbit_core::network_policy::{NetworkPolicy, Traffic};
use tokio_util::sync::CancellationToken;
use url::Url;

/// Preserve engine TLS/user-agent/interface configuration while installing the
/// pinned resolver, disabling proxy inheritance and owning redirect processing.
pub type ClientFactory = Arc<dyn Fn() -> reqwest::ClientBuilder + Send + Sync>;
#[derive(Clone)]
pub struct TrackerNetwork {
    pub policy: Arc<NetworkPolicy>,
    pub cancel: CancellationToken,
    factory: ClientFactory,
}
struct PinnedResolver {
    host: String,
    addresses: Vec<SocketAddr>,
}
impl Resolve for PinnedResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let valid = name.as_str().eq_ignore_ascii_case(&self.host);
        let addresses = self.addresses.clone();
        Box::pin(async move {
            if !valid {
                return Err(Box::new(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "unapproved tracker DNS name",
                ))
                    as Box<dyn std::error::Error + Send + Sync>);
            }
            Ok(Box::new(addresses.into_iter()) as Addrs)
        })
    }
}
impl TrackerNetwork {
    pub fn new(
        policy: Arc<NetworkPolicy>,
        cancel: CancellationToken,
        factory: ClientFactory,
    ) -> Self {
        Self {
            policy,
            cancel,
            factory,
        }
    }
    pub async fn get(&self, mut url: Url) -> anyhow::Result<Vec<u8>> {
        let request = async {
            for hop in 0..=5 {
                let traffic = match url.scheme() {
                    "http" => Traffic::TrackerHttp,
                    "https" => Traffic::TrackerHttps,
                    _ => anyhow::bail!("tracker scheme rejected"),
                };
                if !url.username().is_empty()
                    || url.password().is_some()
                    || url.fragment().is_some()
                {
                    anyhow::bail!("tracker URL credentials or fragment rejected");
                }
                let host = url
                    .host_str()
                    .ok_or_else(|| anyhow::anyhow!("tracker host missing"))?;
                let port = url
                    .port_or_known_default()
                    .ok_or_else(|| anyhow::anyhow!("tracker port missing"))?;
                let addresses = self
                    .policy
                    .resolve(host, port, traffic, &self.cancel)
                    .await?;
                // No fallback resolver, environment proxy, hidden redirect or
                // pooled connection can substitute a different approved target.
                let client = (self.factory)()
                    .no_proxy()
                    .redirect(reqwest::redirect::Policy::none())
                    .pool_max_idle_per_host(0)
                    .timeout(Duration::from_secs(30))
                    .dns_resolver(Arc::new(PinnedResolver {
                        host: host.to_owned(),
                        addresses,
                    }))
                    .build()
                    .map_err(|_| anyhow::anyhow!("tracker HTTP client configuration failed"))?;
                let mut response = client
                    .get(url.clone())
                    .send()
                    .await
                    .map_err(|_| anyhow::anyhow!("tracker HTTP request failed"))?;
                if response.status().is_redirection() {
                    if hop == 5 {
                        anyhow::bail!("tracker redirect limit exceeded");
                    }
                    let location = response
                        .headers()
                        .get(reqwest::header::LOCATION)
                        .and_then(|v| v.to_str().ok())
                        .ok_or_else(|| anyhow::anyhow!("tracker redirect location rejected"))?;
                    let next = url
                        .join(location)
                        .map_err(|_| anyhow::anyhow!("tracker redirect URL rejected"))?;
                    if url.scheme() == "https" && next.scheme() != "https" {
                        anyhow::bail!("tracker TLS downgrade rejected");
                    }
                    url = next;
                    continue;
                }
                if !response.status().is_success() {
                    anyhow::bail!("tracker HTTP status {}", response.status().as_u16());
                }
                const MAX: usize = 8 * 1024 * 1024;
                if response.content_length().is_some_and(|n| n > MAX as u64) {
                    anyhow::bail!("tracker response byte limit exceeded");
                }
                let mut bytes = Vec::new();
                while let Some(chunk) = response
                    .chunk()
                    .await
                    .map_err(|_| anyhow::anyhow!("tracker response read failed"))?
                {
                    if chunk.len() > MAX.saturating_sub(bytes.len()) {
                        anyhow::bail!("tracker response byte limit exceeded");
                    }
                    bytes.extend_from_slice(&chunk);
                }
                return Ok(bytes);
            }
            anyhow::bail!("tracker redirect limit exceeded")
        };
        tokio::select! { biased;
            _=self.cancel.cancelled()=>Err(anyhow::anyhow!("tracker request cancelled")),
            result=tokio::time::timeout(Duration::from_secs(30),request)=>result.map_err(|_|anyhow::anyhow!("tracker request deadline exceeded"))?
        }
    }
}
