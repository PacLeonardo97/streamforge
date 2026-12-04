# Dependency audit investigation — 2026-12-04

## Outcome

The compatible WebRTC backend upgrade from 0.14.0 to 0.17.3 removes
RUSTSEC-2026-0387: the lockfile now resolves crypto-bigint 0.7.11, above the
patched minimum 0.7.6. No public source API changes were required. Two advisories
remain unresolved; audit and deny still fail, and release remains blocked.

The [reported CI job](https://github.com/PacLeonardo97/streamforge/actions/runs/47241697177/job/144743379598)
was inspected in full. It reported three vulnerabilities and four maintenance
warnings. This investigation does not suppress any advisory or alter CI policy.

## Exact dependency paths

Paths below were verified with `cargo tree --all-features --locked -i NAME`.
All originate at streamforge-rs 0.1.0. Core and unrelated optional features do not
need these backends, but cargo audit scans the complete lockfile.

Before the update:

```text
streamforge-rs -> webrtc 0.14.0 -> dtls 0.13.0
  -> p256 0.13.2 / p384 0.13.1
    -> elliptic-curve 0.13.8 -> crypto-bigint 0.5.5
    -> ecdsa 0.16.9 -> elliptic-curve 0.13.8 -> crypto-bigint 0.5.5
    -> primeorder 0.13.6 -> elliptic-curve 0.13.8 -> crypto-bigint 0.5.5
streamforge-rs -> webrtc 0.14.0 -> dtls 0.13.0
  -> x25519-dalek 2.0.1 -> curve25519-dalek 4.1.3
streamforge-rs -> librqbit 9.1.0 -> librqbit-utp 0.7.0 -> ringbuf 0.4.8
```

After the update:

```text
streamforge-rs -> webrtc 0.17.3 -> dtls 0.17.3
  -> p256 0.14.0 / p384 0.14.0
    -> elliptic-curve 0.14.3 -> crypto-bigint 0.7.11
    -> ecdsa 0.17.0 -> elliptic-curve 0.14.3 -> crypto-bigint 0.7.11
    -> ecdsa 0.17.0 -> rfc6979 0.6.0 -> crypto-bigint 0.7.11
    -> primefield 0.14.0 -> crypto-bigint 0.7.11
    -> primeorder 0.14.0 -> elliptic-curve 0.14.3 -> crypto-bigint 0.7.11
    -> primeorder 0.14.0 -> primefield 0.14.0 -> crypto-bigint 0.7.11
    -> primeorder 0.14.0 -> wnaf 0.14.1 -> primefield 0.14.0 -> crypto-bigint 0.7.11
streamforge-rs -> webrtc 0.17.3 -> dtls 0.17.3
  -> x25519-dalek 2.0.1 -> curve25519-dalek 4.1.3
streamforge-rs -> librqbit 9.1.0 -> librqbit-utp 0.7.0 -> ringbuf 0.4.8
```

The versions in these trees are resolved versions, not forced patches. No direct
cryptographic dependency, Cargo patch, Git dependency, advisory ignore, new
license exception, or feature removal was introduced. The backend stays optional.

## Upstream choices and blockers

Registry metadata was queried for webrtc, dtls, librqbit, librqbit-utp,
elliptic-curve, and x25519-dalek. Source manifests of downloaded releases were
inspected, rather than assuming that a newer top-level version fixes everything.

- **crypto-bigint:** [RUSTSEC-2026-0387](https://rustsec.org/advisories/RUSTSEC-2026-0387.html)
  requires at least 0.7.6. WebRTC 0.17.3 uses DTLS 0.17.3 with p256/p384 0.14;
  this compatible internal upgrade resolves 0.7.11. The previous elliptic-curve
  0.13 requirement could not accept crypto-bigint 0.7. The new stack also removes
  the previous bincode maintenance warning.
- **curve25519-dalek:** [RUSTSEC-2026-0620](https://rustsec.org/advisories/RUSTSEC-2026-0620.html)
  requires at least 5.1.0. The maintained legacy [DTLS 0.17.3 manifest](https://github.com/webrtc-rs/webrtc/blob/v0.17.3/dtls/Cargo.toml)
  still requires x25519-dalek `2`, whose manifest requires curve25519-dalek `4`.
  x25519-dalek 3.0.0 is published, but cannot satisfy that requirement. Forcing
  curve25519-dalek 5 into a dependency expecting 4 is not a valid fix. The advisory
  concerns AVX-512 Edwards/Ristretto operations and explicitly says x-only X25519
  multiplication is unaffected; this contextualizes exposure but does not remove
  the lockfile finding or justify an ignore.
- **ringbuf:** [RUSTSEC-2026-0293](https://rustsec.org/advisories/RUSTSEC-2026-0293.html)
  requires at least 0.5.2. The latest published librqbit remains 9.1.0 and its
  mandatory librqbit-utp remains 0.7.0. The published uTP manifest requires
  ringbuf `0.4.7`, which cannot resolve 0.5.2. Disabling upload or runtime uTP
  does not remove this dependency. Upstream [uTP master](https://github.com/ikatson/librqbit-utp/blob/master/Cargo.toml)
  already requests 0.5.2, but that change is not in a published release as of this
  review. librqbit-utp calls Consumer::skip in stream_tx::truncate_front. The
  advisory requires an element destructor panic; current byte-buffer usage does
  not itself reproduce that exploit. This is not evidence of a patched graph.

## Recommended migration

Prefer released fixes in the existing implementations: an upstream DTLS release
migrating to x25519-dalek 3 and a published uTP release incorporating its existing
ringbuf update. A compatible uTP 0.7.x release can satisfy librqbit's `^0.7.0`
requirement without changing this library; otherwise librqbit needs a release
updating its dependency. Re-resolve the graph and repeat audit and all gates.
Do not vendor the vulnerable implementation or change deny policy to accept Git
dependencies merely to obtain a green build.

WebRTC 0.21.2 is the latest overall release, but is a separate, substantially
changed API based on rtc: PeerConnectionBuilder/PeerConnectionEventHandler replace
the existing APIBuilder/RTCPeerConnection callback interface, track modules move,
and crypto providers become per-peer. Its source was inspected; it is not a
drop-in manifest update. If the legacy backend does not receive a patched DTLS
release, migrate the private publisher implementation to that maintained API,
preserving public SDP/ICE methods, bounded queues, feedback, viewer admission,
cancellation and cleanup. Validate its entire resolved graph before adopting it;
this investigation does not claim that unintegrated backend is audit-clean.
Re-run local receiver/RTCP/slow-consumer/E2E tests and provider-policy validation
across native CI before release. No unsupported major-version patch is appropriate.

## Validation

Host: macOS ARM64, Apple M2 Pro, Rust 1.100.1, FFmpeg/FFprobe 9.1.
The new permanent registered regression was created before the manifest upgrade.
`cargo test --test regression --locked crypto_bigint_resolves_to_a_patched_release`
failed on crypto-bigint 0.5.5 as expected. It passes after the upgrade. It covers
the compatible fix, explicitly documents the full original report, and does not
claim to replace audit coverage of the unresolved packages. Existing tests and
assertions are retained.

Commands and final outcomes are recorded in
[the validation record](../validation/20261204-dependency-audit.md).
No commit, push, publication, workflow dispatch or public release was performed.
