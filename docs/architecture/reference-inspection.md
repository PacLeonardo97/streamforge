# Reference inspection

Historical inspection date: 2026-12-03, before implementation started. This document
records observations, not completed StreamForge capabilities.

## Source and authorization

Reference: https://github.com/PacLeonardo97/pentelho-soundbar

Files were read through the connected GitHub integration. The backend manifest
declares `license = "UNLICENSED"` and `publish = false`. Source reuse under
MIT OR Apache-2.0 requires an explicit owner authorization. That authorization
has been requested and has not yet been received. No reference source was
copied into this workspace. The proposed StreamForge license is not approved.

The following are the blob hashes returned by the integration on inspection;
they identify individual files, not a verified atomic repository snapshot.

| Backend path | Blob SHA |
| --- | --- |
| `Cargo.toml` | `70a53bf194839b78552ead9743131d2d66a421a4` |
| `src/domain/torrent/engine.rs` | `ac02fa68e15a2cb7041a82cbe2811bc5c7fad49c` |
| `src/domain/torrent/magnet.rs` | `6d499bd700c3e4a776684ba759e2fb05a17ff04b` |
| `src/domain/torrent/chunk_store.rs` | `43d0fb48ce205eef686f87e913a33efff78b063f` |
| `src/domain/video/pipeline.rs` | `2332029e808ece73bd4dfea7fa34f2c2bcd4bbf7` |
| `src/domain/video/player.rs` | `fbf4317ab1ccf7b3d0adfc16d2266b0eb0a3c60a` |
| `src/domain/video/rtp_continuity.rs` | `31d9072cf452b886fe2705251bf1cad2a1920a0f` |
| `src/infrastructure/video_probe.rs` | `e81494d3f44b0e7b0f753cabe0b5a92a06047f12` |
| `src/infrastructure/hardware/capabilities.rs` | `fe55f0875e56b55da5f1e29fa8554f0be2e307c4` |
| `src/infrastructure/teamspeak/webrtc_publisher.rs` | `68fb19aed6736783c268835f55f2d81879062cd4` |
| `tests/torrent_streaming.rs` | `79ea6618c3f6aecc57dbf082ca300cd97b11ecb1` |

Also fetched: `src/infrastructure/audio_probe.rs`,
`src/infrastructure/hardware/mod.rs`, and `src/domain/prefetch.rs`.
Reference tests include third-party commercial media magnets. None are retained
here or authorized as StreamForge fixtures.

## Dependency evidence

The reference manifest specifies Rust edition 2024, rust-version 1.100,
librqbit 9.1 with default features disabled and `default-tls` enabled,
webrtc 0.14, Tokio 1.45 with `full`, and rustls 0.23 with ring/std/tls12.
These are manifest constraints, not an inspected reference lockfile resolution.

`cargo info librqbit@9.1.0` reports Apache-2.0.
`cargo info webrtc@0.14.0 --offline` reports MIT OR Apache-2.0.
These two package declarations are not a transitive dependency license audit.

The installed librqbit 9.1.0 source was inspected at `src/session.rs` and
`src/storage/mod.rs`. Findings:

- `SessionOptions` supports cancellation, peer limits, rate limits, optional
  DHT, optional persistence, and a custom default storage factory.
- `AddTorrentOptions` supports file selection, initial peers, per-torrent peer
  limits, rate limits, paused state, and a custom storage factory.
- `StorageFactory` constructs a `TorrentStorage`; its read/write operations
  are synchronous. Integration must verify the actual execution context before
  claiming no blocking work on async executor threads.
- `TorrentStorage` exposes positioned reads/writes, file length changes,
  removal, ownership transfer, and verified-piece callbacks. A quota policy
  must cover all mutation paths, including vectored writes and length changes.
- A standalone in-memory chunk store does not prove that librqbit's active
  storage uses it. No bounded disk or RAM-only torrent claim is established.

## Reference behaviors requiring different contracts

These are inspection findings, not user-reported StreamForge bugs or fixes.

- The chunk store accepts an entry larger than its entire budget after evicting
  other entries. Admission must reject oversize entries before mutation and
  account separately for payload capacity and bookkeeping.
- Torrent metrics assign total downloaded file bytes to buffer bytes. Playback
  readiness requires a contiguous verified interval at the reader position.
- Torrent resolution can return declared metadata after network failures.
  StreamForge must return explicit unresolved/timeout/error outcomes.
- Active torrent and resolution maps have no visible admission bounds in the
  inspected engine. Resource permits must accompany every admitted session.
- A periodic DHT synchronization task has an infinite loop without a visible
  shutdown signal. Every spawned task needs an owner and an awaited exit.
- The WebRTC publisher accepts an unbounded candidate sender and initializes
  a global TLS provider. StreamForge requires bounded signaling and explicit
  consumer-controlled provider selection.
- Player, prefetch, pipeline and publisher code depend on application state,
  databases, queues or TeamSpeak behavior. Those dependencies cannot cross the
  toolkit boundary.
- Probe helpers collect subprocess output with `output()`. StreamForge needs
  concurrently drained, bounded pipes, explicit timeouts and child reaping.

## Available local environment

The workspace initially contained only AGENTS.md and an empty Git repository.
There were no existing ADRs, Cargo manifests, tests or implementation to retain.

- Platform: macOS ARM64, inferred from installed Rust toolchain and FFmpeg build.
- `mise x rust@1.100.1 -- rustc --version`: Rust 1.100.1.
- Default `rustc --version`: failed because mise has no selected project version.
- FFmpeg and FFprobe: 9.1, installed through Homebrew, GPL-enabled build with
  libvpx, libopus, libx264 and VideoToolbox compiled in. Compiled support does
  not establish working hardware acceleration or codec execution.
- Sandbox crates.io access failed DNS resolution. The approved escalated
  librqbit inspection succeeded.
- No tests, benchmarks, package dry runs, coverage, security audits or
  cross-platform validations have run. No implementation milestone is complete.

## Outstanding decisions and verification

1. Owner authorization for source adaptation versus independent implementation,
   and approval of the proposed project license.
2. Inspect a pinned reference commit and its lockfile before choosing resolved
   dependencies or adapting any authorized code.
3. Verify private-torrent discovery handling, metadata allocation limits,
   peer-exchange support and storage execution behavior in upstream code.
4. Establish an enforceable storage policy before opening untrusted torrents.
5. Complete the implementation and all acceptance gates in the user brief.

The original SoundBot repository was not modified, committed, pushed or published.

For current implementation and validation, see ../implementation-status.md and ../validation.md.
