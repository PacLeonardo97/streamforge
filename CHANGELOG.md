# Changelog

## Unreleased

## 0.4.0 - 2026-12-19

- Always combine the four standard public BitTorrent DHT routers (`DEFAULT_BOOTSTRAP_ROUTERS`)
  with caller-supplied additional DHT contacts (`DhtContact`) and validated persisted store
  contacts when `public_discovery` is explicitly enabled under `NodePolicy::PublicUnicast`,
  preventing empty or stale stores from starving public DHT bootstrap while keeping private
  and `NodePolicy::Pinned` sessions isolated.
- Add typed `OpenOptions` (`initial_peers`, `trackers`, `metadata_timeout`) and per-stage
  timeout overrides (`bootstrap_timeout`, `metadata_timeout`, `read_timeout`) on `torrent::Config`,
  merging additional trackers into magnet resolution as well as `AddTorrentOptions`.
- Share a single warm public `librqbit::Session` per `Engine` (strictly isolated per
  `NetworkPolicy` and disabled for private engines), add automatic bounded recovery to the
  four standard routers, persist responsive (`Good`) DHT nodes without artificially renewing
  unresponsive contacts, and expose `Engine::dht_metrics()`, `Engine::checkpoint_dht()`,
  `Engine::shutdown()`, and `Torrent::discovery_metrics()`.
- Add permanent regression test `20261219_212827_restoreTorrentPeerDiscoveryAndDhtBootstrap.rs`
  covering public bootstrap preservation, private isolation, local HTTP tracker + explicit peer
  concurrent discovery, progressive HTTP Range streaming, dead-contact non-renewal, and explicit
  store error propagation.

## 0.2.0 - 2026-12-08

- Switch the `torrent` backend dependency to published `streamforge-librqbit = "=9.1.0"`
  (which depends on `streamforge-librqbit-utp = "=0.7.0"` with `ringbuf >= 0.5.2`),
  removing all root `[patch.crates-io]` overrides and making `streamforge-rs`
  self-contained for registry consumers without manual patches.
- Add bounded raw Opus to PCM decoder and typed raw PCM conversion in `ffmpeg`.
- Drop the torrent HTTP bridge listener immediately on shutdown cancellation.
- Require patched serde_json1.0.157 and align the separate fuzz backend graph;
  retain maintenance and license-policy findings without exceptions.
- Correct UDP release tests to distinguish owned-handle cleanup from global port
  reservation, and handle bounded advisory peer-unreachable DHT fixture events.
- Add bounded raw RTCP Sender Report parsing and explicit sender-clock mapping,
  wrap/freshness validation and measured report-baseline drift.
- Add opt-in bounded raw RTP receive reordering with explicit gap expiry, retention
  statistics, half-cycle handling and cancellation cleanup.
- Add the permanent completion checkpoint and review-only backend candidate
  preparation with provenance, preserved licenses and independent verification.

- Add explicit bounded DHT bootstrap-contact checkpoints with memory/file stores,
  version/corruption validation and atomic owned-file publication; preserve public
  discovery consent and document remaining transport/privacy boundaries.
- Expose bounded attributed RTCP feedback and an explicitly connected shared-video
  adaptation policy with controlled keyframe/bitrate encoder replacement; add the
  `local-adaptive-webrtc` signaling example.
- Add component-scoped FFmpeg, torrent, RTP and WebRTC resource snapshots that
  distinguish logical admission and local ownership from OS resource liveness or
  remote delivery, including unconfirmed reaping after abandoned operations.

- Add configuration-specific hardware evidence, bounded runtime probes/cache and
  controlled encoder selection while preserving atomic conversion output ownership.
- Add persistent-session delivery checkpoints and serialized WebRTC playback controls
  with explicit resume semantics, bounded replacement admission and joined shutdown.
- Add bounded incremental Ogg/Opus framing, presentation timing and supervised live
  Opus output to bounded consumer queues.
- Record the reproduced vendor-dependent archive verification blocker; publication
  remains blocked until indispensable engine/UTP changes have a registry strategy.

- Add JPEG thumbnails, owned-bridge probing and configurable WebRTC media ordering
  and stream IDs for local consumer integration; preserve reusable peer cleanup.
- Move bounded media pipe buffers off async future state and retain a dedicated
  regression for consumer stack-size lint failures.

- Upgrade the private WebRTC backend from 0.14.0 to 0.17.3, resolving
  RUSTSEC-2026-0387 through crypto-bigint 0.7.11 without changing public APIs.
  RUSTSEC-2026-0620 and RUSTSEC-2026-0293 remain upstream release blockers;
  see docs/security/20261204-dependency-audit.md.
- Fix conversion output protection independently of FFmpeg exit-status differences;
  reject existing entries and propagate filesystem errors, retain `-n`, and atomically
  publish staged output without replacement under concurrent creation.
- Preserve user-owned output on failure/cancellation and add permanent sequential,
  concurrent, external-creator, filesystem-error and cleanup regressions.


- Consolidate the original six-package layout into one MIT-licensed `streamforge-rs`
  package, imported as `streamforge_rs`, with independent optional modules and `full`.
- Preserve existing runtime behavior, tests, regressions, examples and fuzz targets.
- Make archives self-contained and add fail-closed manual tagged releases using the
  existing prod environment and CARGO_REGISTRY_TOKEN secret.
- Preserve dependency attribution and review MPL-2.0/CDLA-Permissive-2.0 obligations.

### Historical initial implementation

- Add six independent crates with feature-gated facade configuration.
- Add local and allowlisted sequential HTTP source contracts and resource owners.
- Add librqbit-backed whole-payload RAM storage, seekable readers and HTTP ranges.
- Add real FFmpeg probing, conversion, thumbnails, PCM excerpts and RTP encoding.
- Add validated RTP parsing, VP8 continuity and timestamp pacing.
- Add bounded VP8/Opus WebRTC publishing and local receiver tests.
- Add six compiling examples, deterministic cross-module E2E, mutation smoke,
  regression discovery enforcement, CI definitions and security gate reports.

The implementation brief is not complete; see docs/implementation-status.md.
