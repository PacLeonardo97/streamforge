# ADR 0006: Torrent destination policy requires upstream transport hooks

Status: proposed; blocked on an owner decision about upstream dependency scope.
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
