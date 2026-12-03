# streamforge-rs

An asynchronous Rust media streaming toolkit with independent, feature-gated
modules in one MIT-licensed crate. The repository remains
[PacLeonardo97/streamforge](https://github.com/PacLeonardo97/streamforge).

The implementation is under development and is **not production-ready**. Existing
runtime limitations and dependency security findings are documented in
[implementation status](docs/implementation-status.md) and
[validation](docs/validation.md). A successful package dry run is not security approval.

## Installation

```sh
cargo add streamforge-rs
cargo add streamforge-rs --features torrent,ffmpeg
cargo add streamforge-rs --features webrtc
cargo add streamforge-rs --features full
```

Version 0.1.0 is prepared locally; these registry commands become available only
after an explicitly approved publication. For local development use a path
pointing at this repository's root Cargo.toml.

Default features are empty. `core` and root contract reexports are always available.

| Feature / module | Responsibility |
| --- | --- |
| `http` | Sequential HTTP(S) sources with destination allowlists and DNS pinning |
| `torrent` | librqbit metadata/readers, bounded whole-payload RAM storage, and `torrent::http` Range bridge |
| `ffmpeg` | External FFmpeg/FFprobe probing, transformations, thumbnails, PCM excerpts, RTP output |
| `rtp` | Packet validation, segment/VP8 continuity and pacing |
| `webrtc` | Bounded VP8/Opus publishing, SDP/ICE and peer lifecycle |
| `full` | All five optional modules |

```rust,ignore
use streamforge_rs::{torrent, ffmpeg, webrtc}; // enable these features
let toolkit = streamforge_rs::StreamForge::builder()
    .ffmpeg(ffmpeg::Config::default())?
    .build();
let metadata = toolkit.probe(path, &cancel).await?;
```

[API overview](docs/api/overview.md),
[Rustdoc](https://docs.rs/streamforge-rs),
[architecture](docs/decisions/0004-single-publishable-package.md).

## Requirements and examples

Development uses pinned Rust 1.100.1 (package MSRV 1.100) and Python 3.11+.
Media tests/examples require real FFmpeg/FFprobe with libvpx, libopus and libx264;
missing required binaries or encoders fail the tests. The library executes these
programs externally and does not bundle them. Unix reaping tests also use the
system shell, sleep, yes and kill. Hardware acceleration is not claimed.

```sh
cargo test --all-targets --all-features --locked
cargo run --features ffmpeg --example local-to-rtp -- input.webm 127.0.0.1:5004 127.0.0.1:5006
cargo run --features torrent --example torrent-to-http -- generated.torrent 127.0.0.1:6881 0 60
```

| Registered example | Required features |
| --- | --- |
| `torrent-to-http` | torrent |
| `torrent-to-ffmpeg` | torrent, ffmpeg |
| `torrent-to-webrtc` | torrent, ffmpeg, rtp, webrtc |
| `local-to-rtp` | ffmpeg |
| `local-to-webrtc` | ffmpeg, rtp, webrtc |
| `webrtc-broadcast` | ffmpeg, rtp, webrtc |

Examples print usage without required arguments. Torrent examples use generated
legal torrents and explicit local seeds. WebRTC examples exchange bounded SDP JSON
lines through stdin/stdout; signaling transport and authentication remain consumer-owned.
Applications must explicitly select the process TLS provider before WebRTC;
`webrtc::install_ring_crypto_provider()` is an explicitly named startup helper.
No constructor silently selects a process-wide provider.

Torrent storage currently admits the whole payload into a shared logical RAM budget,
which does not bound total RSS. Public discovery is opt-in and must not be selected
for private magnets. Torrent-to-media examples materialize a local file before
decoding. Progressive playback, a unified playback controller, DHT persistence,
hardware fallback validation and feedback-driven WebRTC adaptation remain incomplete.

## Development and release

Run `bash scripts/quality.sh` with cargo-audit 0.23.0 and cargo-deny 0.22.2.
The pipeline checks native Linux x86_64/ARM64, macOS ARM64 and Windows x86_64.
Only actually executed platforms are reported in the validation record.

Original code is [MIT licensed](LICENSE), Copyright (c) 2026 Leonardo Pacheco.
[Third-party notices](THIRD_PARTY_NOTICES.md) preserve dependency licensing;
third-party code and external FFmpeg builds do not become MIT licensed.

Releases require explicit approval, a manual matching tag dispatch, complete
quality gates, the existing `prod` environment and existing `CARGO_REGISTRY_TOKEN`
secret. See the [release guide](docs/releasing.md) for reviewer configuration and the
first approved 0.1.0 release. No real publication is performed during this refactor.
