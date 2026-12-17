# ADR 0006: Torrent destination policy requires upstream transport hooks

Status: accepted (owner-authorized local patches); validated locally on macOS ARM64; Linux/Windows CI and crates.io distribution remain pending separate authorization.
Date: 2026-12-05. No public API, version or release is changed by this proposal.

## Evidence

The Soundbar ownership audit requires one generic torrent implementation while
preserving protection against private/loopback/link-local destinations learned
through trackers, DHT and PEX. Inspecting published librqbit 9.1.0 shows:

- `session.rs::SessionOptions` exposes peer blocklist/allowlist URLs, interface
  binding and tracker/discovery switches. It does not accept a resolver,
  destination predicate or externally configured HTTP client.
- `session.rs::Session::new_with_opts` constructs its own HTTP client and
  `DhtConfig`. Those choices are private to the backend.
- `librqbit-dht::dht::DhtConfig` has bootstrap/routing/socket configuration but
  no destination policy; its transport sends UDP directly with `send_to`.
- `librqbit-tracker-comms::tracker_comms` resolves tracker hostnames internally.
  A peer-only blocklist is not proof of tracker/DHT filtering or DNS pinning.

These are source-level capability findings, not an executed exploit or packet
capture. No claim is made that application database filtering secures packets
already sent by the backend. The existing consumer also lacks such an enforced
hook. Moving its existing calls to a new library wrapper would not fix that gap.

## Required generic contract

A future Streamforge torrent policy must classify and authorize each resolved
socket destination before I/O, including bootstrap retries, DHT response-derived
nodes, tracker DNS/redirects, PEX peers and incoming/outgoing peer transports.
Resolution and connection must use the same approved addresses. Default policy
must reject private, loopback, link-local, mapped, multicast and reserved ranges;
local deterministic tests must use explicit constrained test-network consent.
Private torrent metadata must disable DHT/PEX and respect tracker policy before
peer discovery. No TeamSpeak, SQLite or application authentication enters this
contract. Provide typed rejection/cancellation events without leaking credentials.

Tests must inject local resolver answers, redirections, DHT replies and PEX peers,
observe attempted destinations, cover IPv4/IPv6 and rebinding, and verify cleanup
under cancellation. Packet-level and platform-specific validation remain required.

## Decision needed

The safe implementation requires hooks below the currently public Streamforge
API, inside librqbit, librqbit-dht and tracker transport. The recommended route is
an upstream-compatible change to those crates, consumed through reviewed immutable
revisions until suitable upstream versions are published. That introduces a third
source project/dependency maintenance decision beyond editing the two repositories.

The owner must choose whether to authorize that upstream work / maintained patch,
or wait for upstream support. OS egress isolation is another possible architecture
but would introduce a deployment dependency and would need separate authorization
and platform validation. Silently retaining an unsecured fallback, disabling public
discovery, or claiming post-hoc node validation enforces the boundary is rejected.

The existing whole-torrent RAM backend additionally needs bounded progressive
storage, routing snapshots, richer telemetry and session lifecycle contracts.
Those missing generic capabilities remain library work, not permanent consumer
ownership. No new version may be published without explicit authorization.


## Revalidation on 2026-12-17: approval boundary confirmed

Reference: `10e970ca9d4f9f048ef9e7c2e42ae8c7e12c0e4b`, freshly fetched
`origin/main`; isolated branch `feat/torrent-destination-policy`. The effective
locked graph uses `streamforge-librqbit 9.1.0`, `librqbit-dht 9.1.0`,
`librqbit-tracker-comms 9.1.0`, `streamforge-librqbit-utp 0.7.0` and
`librqbit-dualstack-sockets 0.7.0`. These findings concern those resolved sources,
not an assertion that every possible upstream version lacks the capability.

| Traffic path | Effective I/O and available seam | Remaining gap |
| --- | --- | --- |
| HTTP/HTTPS trackers and redirects | Engine `session.rs:720-738` creates its own reqwest client; tracker `tracker_comms.rs:293` calls `get(url).send()` | `SessionOptions` cannot inject a pinned resolver, authorized client or redirect policy; engine client construction does not install destination validation |
| UDP trackers | `tracker_comms.rs:105-137` resolves hostnames internally; `tracker_comms_udp.rs:356-365` sends to the resulting numeric address | No authorization callback before send or resolution policy exposed through the engine |
| DHT bootstrap, retries and dynamically learned nodes | `dht.rs:997-1017` resolves bootstrap hosts; worker at `dht.rs:1166-1195` serializes and calls `send_to`; `DhtConfig:1300-1309` has no policy/transport factory | The send boundary is private; validating bootstrap inputs cannot govern recursively learned destinations or replies |
| Magnet metadata peers | Engine `session.rs:1664-1672` calls `dht_utils::read_metainfo_from_peer_receiver`; `dht_utils.rs:44-60` invokes the private peer reader/connector | Peer filtering in the later live-torrent loop does not cover this earlier metadata connection path |
| Established torrent peers and PEX | `live/mod.rs:643-664` applies IP allow/block lists; `on_pex_message:2307` adds discovered peers to the same live peer machinery | This useful live-peer seam is not a whole-engine policy; no port-aware authorization object can be injected at every connection boundary |
| TCP, SOCKS and micro-TP | Private `StreamConnector` calls numeric TCP/SOCKS/micro-TP connect paths; `ConnectionOptions` exposes proxy/TCP/peer settings, not a connector factory | A connector cannot be supplied through the public session API. Proxying is not equivalent to authorization and does not solve DHT/UDP tracker paths |
| micro-TP datagrams | The existing micro-TP crate exposes a generic `Transport` trait with send/receive methods | This is a real lower-level extension point, but the engine stores/constructs its concrete UDP socket type; exploiting it still requires changing the engine integration, and does not fix DHT/trackers alone |
| Persisted DHT contacts | Streamforge `Contacts::bootstrap` validates restored/configured contacts before passing them to the backend; `checkpoint` filters observed contacts after discovery | Correct checkpoint admission is already present, but cannot retroactively authorize packets sent to learn contacts |

Streamforge currently disables LSD, listener configuration and proxy configuration
on this public engine path. They must not silently become alternative routes if
transport configuration is extended. Backend incoming-peer filtering occurs after
socket acceptance; a future contract must distinguish application handshake/data
authorization from packets processed by an OS TCP stack. This review does not
claim a packet-level exploit was executed.

Known private metainfo is checked before public discovery in `Engine::open_bytes`.
Magnet privacy is unknown until metadata arrives; the existing explicit public
consent requirement must remain. Do not replace that limitation with an assertion
that BEP27 is already guaranteed for every unresolved magnet. Revalidate the
metadata path, PEX and cancellation together after a transport change.

### Required owner decision

No runtime policy or partial protection was introduced in this revalidation.
Current public dependency APIs cannot enforce the requested complete policy while
preserving public tracker/DHT/PEX discovery. Per the task's autonomy limits,
implementation must stop before modifying third-party code, creating/maintaining
additional forks or introducing egress infrastructure.

| Alternative | Benefit | Maintenance/security cost | Portability and approval |
| --- | --- | --- | --- |
| Extend the existing backend integration with reviewed third-party patches | Native Rust enforcement at real connect/send boundaries; preserves the current engine and progressive contracts | At minimum engine, DHT and tracker transport integration need changes; one shared policy/resolution contract must propagate through metadata and live paths; dependency audits and permanent regressions required | Best fit for portable library semantics; requires explicit approval to modify/maintain those dependency sources |
| Contribute equivalent hooks upstream and wait for consumable releases | Reduces long-term private patch ownership | Same technical work and review, plus upstream delivery/release timing; no complete protection until adoption | Native/portable in principle; approval still needed for external source work and later dependency updates |
| Enforce OS/process egress isolation | Can constrain traffic below unchanged dependencies | New deployment infrastructure; DNS/IPv6/UDP/redirect and fail-closed rules require platform-specific lifecycle and security validation | Linux/macOS/Windows solutions differ; outside a standalone library contract; explicit infrastructure approval required |

Filtering only initial inputs, validating contacts after use, routing only TCP
through a proxy, disabling supported discovery features, or adding a policy type
that the actual transports do not call are not acceptable substitutes. Replacing
the entire mature torrent backend is not a bounded compatibility-preserving fix.

Recommendation: authorize narrowly scoped local patches for the existing engine,
DHT and tracker dependencies and a shared authorization contract. First settle the
policy ownership location and micro-TP adapter exposure; do not assume a new crate
or a micro-TP fork is required. Keep exceptions finite and explicit (numeric
IP/port/protocol), deny unauthorized resolved endpoints before traffic, and pin
DNS decisions through connection/redirect/retry lifetimes. No source changes to
those dependencies have been made yet.

Local Cargo patches do not automatically propagate to consumers. Even after local
validation, distribution requires approved compatible versions of affected crates
or separately authorized consumer overrides. No publication or Soundbar change
is authorized by this decision proposal.

Validation result: locked offline Cargo metadata and source-level I/O tracing;
functional baseline results are recorded in the execution checkpoint. There are
no new runtime contracts, security regression tests or claim of complete SSRF
protection before owner authorization. All implementation/attack-path tests remain
required after the selected approach is authorized.


## Owner-authorized local implementation

The owner approved local patches to existing dependency sources and requested
resumption after relocation to Desktop/worktrees/streamforge/feat-torrent-destination-policy.
This approval does not authorize publishing crates or changing consumers. Shared
policy lives in the patched existing core crate; engine, DHT, trackers and micro-TP
receive the same immutable decision. Guarded transports disable uncontrolled proxy,
LSD and UPnP paths. Numeric send/connect boundaries recheck every endpoint, including
retries, learned contacts and replies. HTTP uses one authorized resolution per hop,
a pinned resolver, explicit bounded redirects and no environment proxies.

Implementation is validated locally on macOS ARM64 (`cargo fmt`, `cargo check`,
`cargo clippy -D warnings`, `cargo test --all-targets --all-features --locked`,
`cargo test --doc`, `RUSTDOCFLAGS="-D warnings" cargo doc`, `check-regressions.py`
69/69 across 23 files, `check-feature-isolation.py` 32/32 subsets, `cargo audit`
0 vulnerabilities, and `cargo deny --all-features check` all ok). Linux x86_64,
Linux ARM64 and Windows x86_64 CI runs and independent crate distribution remain
pending explicit commit/push/publication authorization. Local `[patch.crates-io]`
entries are not automatically inherited by downstream consumers.
