# StreamForge

An independent Rust media toolkit under active implementation. Six crates contain
working code, deterministic tests and compiling examples. This is **not a
production-ready or release-complete implementation** of the project brief.
See [implementation status](docs/implementation-status.md) for remaining work and
[validation](docs/validation.md) for actual results and failed gates.

Publication is disabled. MIT OR Apache-2.0 is proposed and awaits owner approval.
No source from the UNLICENSED reference backend has been copied. No SoundBot
repository has been modified.

## Requirements

Rust 1.100.1, Python 3 for regression discovery, and FFmpeg/FFprobe on PATH for
media tests/examples. The real media tests require libvpx and libopus; missing
executables or codecs cause failures. Unix process-reaping tests additionally use
`/bin/sh`, `sleep`, `yes`, and `kill`. On Linux install the native TLS/build
prerequisites required by the selected dependencies. FFmpeg is an external process,
not bundled with the library; distributors must review their exact binary build.

```sh
cargo test --workspace --all-targets --all-features --locked
cargo run -p streamforge --features ffmpeg --example local-to-rtp -- input.webm 127.0.0.1:5004 127.0.0.1:5006
cargo run -p streamforge --features torrent --example torrent-to-http -- generated.torrent 127.0.0.1:6881 0 60
```

The facade has no default backend features. Enable `http`, `torrent`, `ffmpeg`,
`rtp`, or `webrtc` as needed. HTTP sources require an explicit resolved-address
allowlist and are sequential. Local files and torrent files are byte-seekable.

```rust,ignore
let toolkit = streamforge::StreamForge::builder()
    .ffmpeg(streamforge::ffmpeg::Config::default())?
    .build();
let metadata = toolkit.probe(path, &cancel).await?;
```

See generated Rustdoc for fully typed API examples and [the API overview](docs/api/overview.md).

## Current boundaries

- Torrent storage reserves the whole payload in RAM; files larger than the shared
  budget are rejected. Accounting does not bound total RSS. DHT and trackers are
  opt-in; do not opt private magnets into public discovery. No disk cache exists.
- FFmpeg APIs accept local regular files and restrict demuxers/protocols. VP8/Opus,
  H.264/AAC, remuxing, thumbnails, bounded PCM excerpts and RTP emission are
  implemented. Hardware support is an inventory only; no acceleration is claimed.
- WebRTC supports VP8/Opus, bounded viewers and queues, complete SDP offers,
  consumer-transported answers/candidates, and explicit shutdown. RTCP is drained;
  feedback-driven adaptation and retransmission are not implemented.
- Applications must explicitly select the process Rustls crypto provider before
  WebRTC. `streamforge::webrtc::install_ring_crypto_provider()` is an optional,
  explicitly named application-startup helper. Construction does not install one.
- The torrent-to-media examples download a file before decoding. Progressive
  torrent-to-FFmpeg playback and playback control remain outstanding.

## Examples

Each example is explicitly registered with its required Cargo features and prints
usage on missing arguments. WebRTC examples exchange SDP as JSON string lines
through stdin/stdout; the application transports those lines to the receiver.

| Example | Features |
| --- | --- |
| `torrent-to-http` | torrent |
| `torrent-to-ffmpeg` | torrent, ffmpeg |
| `torrent-to-webrtc` | torrent, ffmpeg, rtp, webrtc |
| `local-to-rtp` | ffmpeg |
| `local-to-webrtc` | ffmpeg, rtp, webrtc |
| `webrtc-broadcast` | ffmpeg, rtp, webrtc |

Torrent examples take a legal local seed's address and supplied `.torrent` file;
no public media magnets are bundled. Output files use exclusive creation and are
consumer-owned, including partial outputs after errors.

## Development

Run `bash scripts/quality.sh` with cargo-audit 0.23.0 and cargo-deny 0.22.2 installed.
The security gates currently fail on recorded transitive advisories and license
policy rejections. They are not bypassed. CI describes native Linux x86_64/ARM64,
macOS ARM64 and Windows x86_64 jobs; only macOS ARM64 has been exercised locally.

[Contributing](CONTRIBUTING.md), [security](SECURITY.md),
[architecture](docs/decisions/0001-ownership-and-boundaries.md),
[SoundBot migration](docs/soundbot-migration.md).
