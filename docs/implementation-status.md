# Implementation status

The existing toolkit has been consolidated into one MIT-licensed `streamforge-rs` package. This refactor preserves the initial implementation; it does not claim completion of the earlier runtime milestones A–G.

| Area | Implemented | Remaining acceptance work |
| --- | --- | --- |
| Core | Typed errors/sources/metadata, local readers, sequential allowlisted HTTP(S), shared admission permits, bounded events, cancellation/deadlines, task joining | Full lifecycle state machine, broader metrics and stress coverage |
| Torrent | librqbit sessions, hex/base32 magnets, explicit peers, opt-in DHT/trackers, file lists/readers/seek, whole-payload RAM storage, verified contiguous-byte accounting, rates/seeding configuration, loopback GET/HEAD/ranges, explicit shutdown | Evicting read-window cache, configurable inactivity recovery, DHT persistence trait/backends, comprehensive private-discovery/PEX verification, metadata allocation policy below upstream per-peer 32 MiB, tracker SSRF/DNS policy, broader deterministic discovery/fault tests |
| FFmpeg | Unified probe, PNG thumbnails, remux/transcode, bounded PCM excerpts, typed codecs/containers, local-file seek/gain, direct VP8/Opus RTP, admission limits, pipe limits, timeout/cancellation/kill/reap | Progressive provider input, streamed PCM/encoded reader APIs, pause/resume playback controller, hardware execution validation and configurable fallback, codec profiles and broader media matrix |
| RTP | Header/extension/padding validation, sequence/timestamp wrap and segment continuity, VP8 PictureID handling, shared-origin pacer | Loss/reorder buffering policy, sender-report A/V synchronization, more controlled-clock pacing tests and codec extensions |
| WebRTC | VP8/Opus SDP offers/answers, candidates, STUN/TURN configuration, bounded viewers/queues/packet sizes, local receiver test, RTCP draining, disconnect and shutdown | Consumer feedback API/adaptation, retransmission, TURN live validation, reconnect/slow-consumer stress, broader negotiation cases |
| Facade | One root package, independent module features plus full, backend builder, open/probe/backend accessors, six compiling examples | Unified select/stream/playback-control orchestration and richer typed pipeline events |
| Validation | Core/media/parser/local-seed/local-peer/E2E tests, mutation smoke, regression discovery enforcement, native CI definitions, release RTP microbenchmark | Coverage >=85% evidence, sustained RSS/CPU/disk/drift tests, sanitizer fuzz runs, cross-platform execution, hardware tests, passing security gates, completed cross-platform release verification |

The E2E test intentionally materializes HTTP media into an owned local file before
probing/encoding. It validates cross-module delivery but does not prove progressive
startup, buffering, long-duration A/V sync or seamless seeking.

All existing regression files are explicitly registered and executed. There are
three dedicated timestamped files retaining the brief's oversized-storage,
playable-byte telemetry and unbounded-session/task reports. There was no prior
StreamForge implementation to reproduce those reports against. Their headers
record that blocker, and no reference red run or reference-application resolution
is claimed. Implementation-time failures are not presented as user-reported bugs.

Original code is now MIT licensed. MPL-2.0 and CDLA-Permissive-2.0 dependency
requirements were reviewed and their licenses/notices retained. No advisory ignore
was added. Current security and package validation are in validation.md; publication
remains blocked by unresolved transitive advisories. Existing runtime limitations in
the table remain outside this structural refactor and are not silently claimed fixed.
