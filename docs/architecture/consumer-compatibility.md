# Soundbar local compatibility inventory

Inspected 2026-12-05 on branches `feat/complete-media-infrastructure` (library)
and `chore/update-rust-dependencies` (consumer). PR #4 and PR #3 respectively were
open and unmerged at initial inspection. This is a code inventory, not a claim
that the new APIs have already replaced consumer production paths.

| Capability | Compatibility | Current consumer ownership / remaining work |
| --- | --- | --- |
| FFprobe metadata | Fully compatible | audio_probe/video_probe already use public library APIs |
| Thumbnails | Fully compatible | JPEG API; destination persistence remains consumer-owned |
| FFmpeg audio/video | Partially compatible | shared finite pools exist; live application paths still spawn FFmpeg |
| PCM | Partially compatible | continuous public APIs exist; mixed consumer video piping remains |
| Ogg/Opus | Partially compatible | new bounded parser/encoder APIs tested locally; consumer parser and hardcoded timing remain |
| RTP | Partially compatible | continuity delegates to library; consumer retains offsets and forwarding |
| WebRTC | Fully compatible for existing publisher contract | application wraps library publisher; TeamSpeak signaling remains application-owned |
| RTCP adaptation | Missing connected adaptation | socket ownership/draining does not imply PLI/NACK/keyframe/bitrate control |
| Torrent metadata/progressive playback | Partially compatible | library verified-piece path exists; consumer still owns direct librqbit session |
| HTTP Range | Fully compatible | library owns protocol; application supplies RangeSource |
| DHT persistence | Missing controlled public API | upstream persistence lacks required bounds/versioning/final flush semantics |
| Playback lifecycle | Partially compatible | new library controller is local; queue/history/TeamSpeak controls still consumer-owned |
| Cancellation | Partially compatible | library token/join paths tested; legacy consumer paths remain |
| Resource management | Partially compatible | logical budgets/shared subprocess pools exist; no total RSS guarantee |
| Telemetry | Partially compatible | new live publisher-acceptance progress; full resource snapshots still required |
| Hardware acceleration | Partially compatible | new exact-request evidence/cache/selection; application registry migration and continuous encoder integration remain |

The actual hardware registry is
`apps/server-rust/src/infrastructure/hardware/capabilities.rs`. Platform/CPU/storage
facts and SQLite snapshot persistence belong in the application. Generic
`validate_encoders`, `decoder_inventory`, `validate_decoders`, `validate_hw_decoders`
and `media` probes are migration targets. The library currently validates VP8/H.264
video configurations, not the consumer's complete audio/video codec registry.
Replacing the full registry now would remove working codec coverage.

Other generic migration targets include `domain/audio/ogg_opus.rs`, media portions
of `domain/audio/playback.rs`, `domain/video/pipeline.rs`,
`domain/torrent/{engine,magnet}.rs` and remaining RTP offset handling. Application
queue/business rules, provider resolution/yt-dlp, authentication, REST/WebSocket
contracts, databases and TeamSpeak protocol/signaling stay in the consumer.

The consumer's normal manifest pins registry `streamforge-rs =0.1.0` and direct
librqbit 9.1.0. Library dependency-root patches are not inherited. Controlled local
validation must also resolve the vendored engine and patched UTP from the consumer
root; a path override alone is insufficient. Do not write machine-specific
absolute paths into versioned configuration. Preserve the release boundary
checker's registry-source rule; local integration needs a distinct explicit mode.

Initial inspection observed an untracked `.cargo` override directory. A subsequent
read found it absent and the consumer worktree clean. This work did not remove or
recreate it; inspect current local overrides before any consumer mutation.

The frozen migration-debt token fingerprints must only change alongside a proven
replacement. No debt entry has been removed by this inventory. Deterministic
consumer tests include `tests/streamforge_local.rs`, `tests/webrtc_tls.rs`, torrent
adapter tests, video/player tests and registered regressions. Public commercial
swarm fixtures were neither copied nor executed.


## Subsequent local execution

The excluded root `.cargo/config.toml` override was configured after this inventory
and metadata confirmed the local library/engine paths. The four existing real
consumer integration tests passed. Consumer format/check/Clippy/release build
passed; a complete rerun passed94tests (seven existing opt-in tests remained
ignored). An initial cleanup assertion failed once and remains unexplained.
No production mechanism or frozen debt entry was replaced. Dependency audit of
this source-resolved graph failed with nine advisory occurrences; see the
consumer's docs/STREAMFORGE_STAGE8_LOCAL.md and the consolidated execution record.


## Current production seam classification — 2026-12-08

This table supersedes stale missing-capability descriptions in the initial
inventory above, without treating adapter tests as production replacement.

| Concrete consumer mechanism | Classification | Evidence / next requirement |
| --- | --- | --- |
| infrastructure/audio_probe.rs::inspect_audio | ALREADY_DELEGATED | Shared public FFprobe API; application duration policy remains |
| infrastructure/video_probe.rs::{probe_video,generate_thumbnail} | ALREADY_DELEGATED | Public probe/JPEG APIs; application file persistence remains |
| infrastructure/teamspeak/webrtc_publisher.rs::write_*_rtp / offer/answer | ALREADY_DELEGATED | Public Publisher owns peers; wrapper owns TeamSpeak notification order |
| domain/video/rtp_continuity.rs::rewrite_packet | REPLACE_WITH_STREAMFORGE | Continuity already delegates; historical extra offsets still remain in adapter |
| domain/audio/ogg_opus.rs::OggOpusReader | ALREADY_DELEGATED | Actual playback path uses bounded shared parser; application error/raw-packet adapter remains |
| domain/audio/playback.rs live encoder/clock | MISSING_LIBRARY_CAPABILITY | Public Opus stream exists; prove exact TeamSpeak packet/timing/control parity before replacement |
| domain/video/pipeline.rs mixed PCM/RTP process | MISSING_LIBRARY_CAPABILITY | Existing separate public outputs do not prove one-process mixed output parity |
| domain/torrent/engine.rs session/discovery | BLOCKED_BY_SECURITY | ADR0006 effective destination hooks remain incomplete; public contact checks are not egress filtering |
| domain/torrent/magnet.rs::parse_magnet | REPLACE_WITH_STREAMFORGE | Generic exact-length parsing still needs API parity review |
| infrastructure/hardware/capabilities.rs generic probes | REPLACE_WITH_STREAMFORGE | Existing exact-config library probes; preserve full codec coverage and app snapshot behavior |
| Published production dependency switch | BLOCKED_BY_DISTRIBUTION | Engine/UTP candidate dependencies not available independently in registry |
| TeamSpeak signaling/auth/queue/history/SQLite/provider resolution | KEEP_APPLICATION_SPECIFIC | No library knowledge of application contracts or yt-dlp |

DHT contacts, connected RTCP decisions and scoped resource APIs are implemented in
the current library. Their absence is no longer a valid missing-library reason.
Actual production paths must still adopt and validate them. Dependency security
updates in Soundbar pass97 local tests but do not remove frozen migration debt.
