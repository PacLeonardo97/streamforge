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

Soundbar already consumes a registry 0.1.0 package. This checkout contains
unreleased additions beyond that package; the installation commands do not make
those additions available. Local development requires this checkout and the
consumer-root backend overrides documented in the distribution blocker record.
A new version and successful standalone package verification are required before
an explicitly approved publication.

Default features are empty. `core` and root contract reexports are always available.

| Feature / module | Responsibility |
| --- | --- |
| `http` | Sequential HTTP(S) sources with destination allowlists and DNS pinning |
| `torrent` | librqbit metadata/readers, bounded progressive storage, Range bridge and optional bounded DHT contact checkpoints |
| `ffmpeg` | External FFmpeg/FFprobe probing, transformations, thumbnails, continuous PCM/Opus, validated hardware selection and RTP output |
| `rtp` | Packet validation, segment/VP8 continuity, pacing and optional bounded raw-receive reordering |
| `webrtc` | Bounded VP8/Opus publishing, SDP/ICE, peer lifecycle, reusable media pipeline and serialized playback, receiver feedback and explicit adaptation |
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
| `local-adaptive-webrtc` | ffmpeg, rtp, webrtc |

Examples print usage without required arguments. Torrent examples use generated
legal torrents and explicit local seeds. WebRTC examples exchange bounded SDP JSON
lines through stdin/stdout; signaling transport and authentication remain consumer-owned.
Applications must explicitly select the process TLS provider before WebRTC;
`webrtc::install_ring_crypto_provider()` is an explicitly named startup helper.
No constructor silently selects a process-wide provider.

The progressive torrent engine admits verified pieces into a bounded shared
payload budget instead of allocating the complete torrent. The logical payload
budget does not represent a bound on total process RSS. Public discovery is
opt-in and must not be selected for private magnets.

Torrent-to-media examples use the library-owned loopback HTTP Range bridge
without materializing a complete intermediate media file.

### Continuous media pipelines

Finite FFmpeg operations retain a total subprocess deadline. Continuous PCM
uses an I/O inactivity deadline, while RTP encoding uses an advancing media
timestamp as its progress signal. The HTTP Range bridge limits header
acquisition time and body I/O inactivity independently.

With the `ffmpeg`, `rtp` and `webrtc` features enabled, applications can use
`webrtc::pipeline::run` for independent encoding operations or retain a
`webrtc::pipeline::Session` across sequential encoder segments.

A retained session preserves RTP continuity state across encoder replacements.
The consumer supplies the desired absolute media position to `Session::resume`
and must use a fresh cancellation token after cancelling a previous operation.

Recovery does not automatically estimate a playback checkpoint. The bounded
`webrtc::pipeline::recover` helper retries explicitly replay-safe operations
after timeouts and observes cooperative cancellation.

Encoder progress is not a guarantee of remote packet delivery. RTP continuity
does not guarantee gapless decoded audiovisual playback. A unified playback
controller now serializes playback changes and encoder replacement. Hardware
selection uses bounded execution probes; validation remains specific to the actual
host and configuration. These mechanisms do not establish seamless playback.

### DHT checkpoints, receiver feedback and resource observations

Optional `torrent::dht::Contacts` attaches bounded routing/bootstrap-contact
persistence to explicitly public discovery. `MemoryStore` and `FileStore` retain
numeric contacts only; explicit checkpoint/shutdown APIs propagate storage errors.
This rebuilds discovery rather than restoring DHT identity, buckets or peer state.
Private-discovery and transport-policy limitations remain documented in
[ADR 0009](docs/decisions/0009-dht-bootstrap-contact-persistence.md).

`Publisher::subscribe_feedback` exposes bounded, viewer/track-attributed RTCP
observations. Applications explicitly apply `adaptation::Policy` decisions through
`playback::Controller::apply_feedback`; adaptation is disabled unless the consumer
connects that loop. PLI/FIR can request controlled keyframe replacement, while
receiver loss reports and REMB can propose bounded bitrate changes. NACK handling
uses the native backend's bounded retransmission machinery. REMB is a receiver
estimate; no local bandwidth or RTT estimator is claimed.

```sh
cargo run --features ffmpeg,rtp,webrtc --example local-adaptive-webrtc -- input.webm 1
```

This example exchanges SDP JSON through stdin/stdout and explicitly accepts the
last locally accepted checkpoint, which may replay an access unit.

`Ffmpeg::resources`, `torrent::Engine::resources`, `Publisher::resources` and
`rtp::transport::ResourceObserver` expose component-scoped counters. These separate
admission, child-handle/reaping evidence, reader delivery, queue activity and socket
ownership/transfer. They do not measure total OS processes, descriptors, CPU, RSS,
physical disk or remote rendering. See
[ADR 0010](docs/decisions/0010-webrtc-feedback-and-resource-observations.md).

### Distribution status

The progressive torrent implementation currently depends on a locally patched
librqbit source tree and a pinned librqbit-utp Git revision. These dependencies
must have a registry-compatible distribution strategy before publishing the
crate with its progressive torrent functionality.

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
