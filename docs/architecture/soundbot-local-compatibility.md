# Local SoundBot integration assessment

Initial inspection: 2026-12-04. StreamForge HEAD d5dabd6ea182faaffd5d26249a41acf810f269dc
was clean. SoundBot HEAD 591f292aff7c25226b97ec3ce36df8184a518444 had an existing
modification to .github/workflows/ci.yml; it must remain untouched.
Both existing repositories remain in their original Desktop paths.

This matrix describes the public API before integration, not completed migration.

| Capability | Compatibility | Evidence / boundary |
| --- | --- | --- |
| FFmpeg / FFprobe | Partially compatible | Bounded local-file probe/convert/PCM/RTP; no live URL/pipe process API |
| Audio processing | Partially compatible | PCM excerpts and Opus RTP; SoundBot requires continuous Ogg/PCM, queue controls and yt-dlp pipes |
| Video processing | Partially compatible | Software VP8/H264 conversion; thumbnail is PNG while SoundBot persists JPEG |
| RTP | Partially compatible | Continuity/pacing available; SoundBot adds an initial frame offset and separate audio/video state |
| WebRTC | Partially compatible | Generic offer/answer/ICE exists; SoundBot needs audio-first sendonly SDP, its stream ID, reconnect and trickle signaling |
| BitTorrent | Partially compatible | Same librqbit 9.1 backend; full-torrent RAM admission differs from SoundBot progressive cache policy |
| HTTP Range | Fully compatible | RangeSource permits an adapter over SoundBot-owned readers; loopback capability URL and bounded requests |
| DHT | Missing | StreamForge has discovery consent, but no persistence/provider interface or equivalent dynamic peer SSRF boundary |
| Playback lifecycle | Partially compatible | Owned tasks/cancellation exist; no unified continuous pause/resume/volume/seek player |
| Cancellation | Fully compatible | Tokio cancellation token and joined subprocess/session shutdown; SoundBot application controls still own lifecycle |
| Resource management | Partially compatible | Explicit library pools and quotas; no universal FFmpeg disk/RSS quota or equivalent progressive whole-movie memory policy |
| Telemetry | Partially compatible | Verified/downloaded/playable bytes and logical budgets; no SoundBot queue/swarm event adapter |
| Hardware acceleration | Missing | Compiled inventory only; SoundBot validates device usability and chooses encoders/decoders |

Application ownership stays in SoundBot: TeamSpeak protocol/signaling, HTTP/WS
contracts, auth, SQLite, queue, settings, business policies and device preferences.
Existing playback/hardware/discovery implementations must remain active until
their complete generic contracts are available and behavior is verified.

Dependency review: StreamForge uses WebRTC 0.17.3; SoundBot uses 0.14, p256 0.13
and curve25519-dalek 4.1 directly for protocols. Coexistence can reintroduce
crypto-bigint 0.5.5 into the consumer. Tokio/Rustls/librqbit compatible requirements
can unify; library feature additions must not disable consumer functionality.
No dependency policy exceptions or incompatible patches are permitted.

Existing validations: SoundBot audio/video streaming, probe parsers, video control
tests, RTP continuity, local TLS/DTLS viewer, torrent ranges and security tests;
StreamForge deterministic seed, pipeline E2E, FFmpeg, local WebRTC, feature matrix,
resource/regression/fuzz tests. Existing ignored live tests remain opt-in and must
not be run against public swarms or production TeamSpeak during local validation.

Operational findings: normal SoundBot main starts discovery and background bot
workers. A safe local runner must construct isolated configuration directly and
avoid those autoconnect/discovery startup paths. Docker CLI is installed, but the
daemon socket is absent; Docker execution requires the operator to start Docker.

## Implemented local boundary

The consumer now resolves `../../../streamforge` with full features. Cargo metadata
confirms `/Users/pacheco/Desktop/streamforge/Cargo.toml`. SoundBot's direct WebRTC
dependency is upgraded to 0.17.3 to share the library backend. Tokio, Rustls and
librqbit resolve compatible versions without major-version patches or exceptions.
The consumer's existing p256 0.13 still retains crypto-bigint 0.5.5; adding the
library is not a security fix for SoundBot's separate protocol implementation.

Production code paths use the library for file probing, JPEG thumbnails, RTP
continuity, WebRTC peer publication and torrent HTTP Range serving. Generic
transcoding/PCM/RTP and the library torrent engine are additionally executed by
real consumer tests. Existing continuous audio/video process orchestration,
hardware validation and secure persisted discovery remain active in SoundBot.
Their absence from StreamForge must not be hidden by an incomplete replacement.

The actual ManagedTorrent reader adapter is tested through a library bridge.
Two local receivers obtain real FFmpeg VP8/Opus through SoundBot's publisher.
Gathered candidates are staged until the application sends the SDP offer, retaining
TeamSpeak signaling ownership. Replacing a viewer ID closes its previous transport
before creating a new offer; callers must handle failed renegotiation explicitly.
No real TeamSpeak server was contacted, so wire/client compatibility remains
unverified despite successful native peer tests.

See `docs/validation/20261204-soundbot-consumer.md` for actual commands, measurements,
unresolved advisories, platform limits and local run instructions.
