# SoundBot migration guide (no repository changes)

This guide describes an adapter boundary, not a completed SoundBot migration.
StreamForge remains independent of application databases, user identities,
queues, authentication, UI and TeamSpeak signaling.

| Existing responsibility | Toolkit boundary | Consumer retains |
| --- | --- | --- |
| Torrent metadata/source records | `torrent::Engine`, `Torrent::files`, readers | Database records, pagination, source ownership |
| Loopback media access | `torrent::http::Bridge`, selected `TorrentFile` | Authorization and capability URL secrecy |
| Audio/video probing | `ffmpeg::Ffmpeg::probe` | UI presentation and application validation |
| Video transformations | `convert`, `thumbnail`, `pcm`, `rtp` | Playback policy and output ownership |
| Encoder restart continuity | `rtp::Continuity` per output track | Control state and restart coordination |
| Viewer transport | `webrtc::Publisher` | TeamSpeak-specific SDP/ICE transport and channel permissions |
| Prefetch scheduling | Core cancellation/budgets plus provider handles | Application queue selection and lifecycle |

A local adapter can construct a process pool without any SoundBot types:

```rust,ignore
let toolkit = streamforge_rs::StreamForge::builder()
    .ffmpeg(streamforge_rs::ffmpeg::Config {
        ffmpeg: configured_ffmpeg_path,
        ffprobe: configured_ffprobe_path,
        processes: configured_process_limit,
        ..Default::default()
    })?
    .build();
let info = toolkit.probe(local_path, &session_cancel).await?;
```

For a viewer, initialize the application's TLS provider once at startup, create a
publisher with configured ICE servers and viewer limits, then transport
`publisher.offer(viewer_id)` through the existing consumer signaling mechanism.
Route received SDP answers to `answer` and trickle candidates to `candidate`.
Do not move TeamSpeak protocol parsing or authentication into the toolkit.

Each application session must own its cancellation token, media process future,
UDP relay tasks, selected torrent and bridge. On stop, cancel the media future and
await it, stop/join relays, shut down bridge/publisher, drop readers and shut down
the torrent. Do not delete user-owned source files. Do not equate downloaded bytes
with playable buffer; use contiguous verified bytes at the current position.

The runnable WebRTC examples show bounded UDP forwarding and stdin/stdout signaling.
They do not yet replace the existing player's pause/resume/seek orchestration or
feedback-driven keyframe handling. Keep the application integration unchanged
until those missing contracts, security gates and platform tests are completed.
