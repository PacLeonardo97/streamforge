# Implementation status

The existing toolkit has been consolidated into one MIT-licensed `streamforge-rs` package. This refactor preserves the initial implementation; it does not claim completion of the earlier runtime milestones A–G.

| Area | Implemented | Remaining acceptance work |
| --- | --- | --- |
| Core | Typed contracts, local/sequential HTTP readers, logical budgets, bounded events, cancellation/deadlines and task ownership | Broader stress and coverage evidence; component observations do not establish process RSS |
| Torrent | Whole-payload RAM and bounded progressive piece storage, active-window seek/read, verified contiguous-byte accounting, explicit public discovery, loopback Range bridge, bounded routing-contact checkpoint stores, session/reader/reservation snapshots | Full transport destination-policy enforcement under ADR 0006, private magnet identity before metadata, broader PEX/discovery/fault coverage, upstream metadata/RSS limits; full DHT state restore is not implemented |
| FFmpeg | Unified probe, PNG/JPEG thumbnails, atomic no-replace conversion, continuous PCM/Opus and progressive bridge input, supervised children, validated configuration-specific hardware selection/fallback, process admission and reaping observations | Real hardware/platform matrix, broader codec/profile coverage, total output disk/RSS enforcement; abandoned futures cannot prove OS reaping |
| RTP | Packet validation, RTP/VP8 continuity, pacing, owned sockets, optional bounded raw receive reordering and raw Sender Report clock mapping/drift | Integration after timestamp rewriting, decoded/rendered A/V synchronization, broader codecs and long-run drift evidence |
| WebRTC | Bounded publishing/viewers/queues, SDP/ICE, attributed RTCP feedback, native bounded NACK handling, explicit shared-video adaptation, serialized playback/encoder replacement, per-component resource snapshots | TURN/public congestion validation, RTT/local bandwidth estimation, proof of lost-packet recovery, sustained multi-viewer stress and seamless decoded playback |
| Facade | Feature-gated root builder/backend accessors and runnable public-API examples, including local feedback adaptation | Broader unified source selection/orchestration and production consumer migration |
| Validation | Deterministic media/parser/local-seed/local-peer tests, regression registration, feature-isolation tooling, mutation smoke and native CI definitions | See actual command records in validation documents; sustained RSS/CPU/disk/drift/soak evidence, coverage >=85%, native hardware/platform runs, complete security and standalone package verification |

The initial E2E fixture materialized HTTP media into an owned local file. Later
pipeline and bridge tests exercise progressive public APIs without that full-file
intermediate. Neither scenario proves uninterrupted audiovisual rendering,
hour-scale stability or sample-exact seek. Preserve earlier validation records as
historical evidence rather than treating their test totals as the current baseline.

Current additions include:

- Explicit DHT contact restoration/checkpointing through the existing librqbit DHT,
  with memory/file stores and bounded atomic owned-file updates. This restores
  bootstrap contacts only. See [ADR 0009](decisions/0009-dht-bootstrap-contact-persistence.md).
- Explicit RTCP feedback subscription, bounded loss/REMB decision policy and
  controlled playback replacement. Consumers must connect the adaptation loop;
  [`local-adaptive-webrtc`](../examples/local-adaptive-webrtc.rs) demonstrates it.
  Receiver estimates and raw report fields do not establish local bandwidth or RTT.
- FFmpeg, torrent, RTP and WebRTC resource snapshots. Logical admission, handle
  ownership, local delivery and confirmed reaping are distinct from total OS
  processes/sockets, CPU, RSS, physical storage or remote rendering. See
  [ADR 0010](decisions/0010-webrtc-feedback-and-resource-observations.md).

The earlier approximately 33-second replacement validation remains evidence for
that local configuration only; it is not a passed 30-minute, one-hour or four-hour
soak test. Current test counts and commands belong in the corresponding validation
record, not inferred from implementation inventory.

All existing regression files are explicitly registered and executed. There are
three dedicated timestamped files retaining the brief's oversized-storage,
playable-byte telemetry and unbounded-session/task reports. There was no prior
StreamForge implementation to reproduce those reports against. Their headers
record that blocker, and no reference red run or reference-application resolution
is claimed. Implementation-time failures are not presented as user-reported bugs.

Original code is now MIT licensed. MPL-2.0 and CDLA-Permissive-2.0 dependency
requirements were reviewed and their licenses/notices retained. No advisory ignore
was added. Current security and package validation are in validation.md; publication
remains blocked by unresolved transitive advisories. The progressive backend also retains a vendor/Git distribution blocker; neither
package listing nor successful local builds establish standalone archive usability.
No publication or production migration is implied by these local additions.
