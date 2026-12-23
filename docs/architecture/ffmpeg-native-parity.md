# FFmpeg CLI vs Native (`ffmpeg-native`) Parity Matrix

Updated: 2026-12-23. Scope: `streamforge-rs` branch `feat/native-media-and-core-improvements`.

## Dependency and Licensing Decision

- Selected crate: `ac-ffmpeg = "0.19.0"` (MIT license, safe Rust wrapper over `libavformat`, `libavcodec`, `libavutil`, `libswresample`, `libswscale`).
- Preserves `unsafe_code = "forbid"` in `streamforge-rs` and requires zero `deny.toml` license exceptions (`advisories ok, bans ok, licenses ok, sources ok`).
- Rejected alternatives: `ffmpeg-next`, `ffmpeg-the-third`, and `ez-ffmpeg` carry `WTFPL` licenses incompatible with `deny.toml`.
- Feature boundary: `ffmpeg-native = ["ffmpeg", "dep:ac-ffmpeg"]` is opt-in and deliberately excluded from `default` and `full` so consumers without system `libav*-dev` C headers (e.g. CLI-only containers) continue building unchanged.

## Operation Parity

| Operation | CLI (`ffmpeg::Ffmpeg`) | Native (`ffmpeg::native::NativeFfmpeg`) | Notes |
| --- | --- | --- | --- |
| Container/stream probe | `probe`, `probe_bridge` | `probe` (local files) | Native uses `libavformat` directly in-process; never spawns `ffprobe`. |
| Packet demuxing | N/A (handled inside ffmpeg CLI) | `demux_summary` | Enforces `max_packets` and cooperative cancellation per packet. |
| Bounded PCM decode + resample | `pcm`, `pcm_bridge`, `pcm_stream`, `pcm_stream_with_events`, `pcm_stream_bridge` | `pcm` (local files) | Native uses `libavcodec::AudioDecoder` + `libswresample::AudioResampler` to `s16le`. |
| Video frame decode + scale | `thumbnail`, `thumbnail_as` (PNG/JPEG) | `decode_video_frames` (RGB24 via `libswscale`) | Native returns bounded `Vec<DecodedVideoFrame>` with aspect-preserving scaling. |
| Container remux | `convert` (`Copy` codecs) | `remux` | Both use atomic no-replace staging (`hard_link`) without overwriting existing destinations. |
| Audio transcode | `convert` | `transcode_audio` | Native decodes -> resamples -> encodes (`libopus`/`aac`/`pcm_s16le`) -> muxes in-process. |
| Video transcode / hardware probing | `convert`, `hardware::Manager`, `compiled_accelerators` | Not implemented (CLI-owned) | Hardware encoder probing and full video transcode remain on CLI backend. |
| Live RTP / WebRTC / Opus stream egress | `rtp`, `mixed_av`, `opus_stream`, `opus_decode` | Not implemented (CLI-owned) | Network RTP egress and live bridge pipelines remain on CLI backend. |

## `MediaTrack` Field Parity

| `MediaTrack` Field | CLI (`ffprobe`) | Native (`ac-ffmpeg 0.19.0`) | Unknown Representation |
| --- | --- | --- | --- |
| `index` | Mapped | Mapped | Always present (`u32`) |
| `codec` | Mapped (`codec_name`) | Mapped (`decoder_name`) | `Option<String>` (`None` if unknown) |
| `kind` | Mapped (`codec_type`) | Mapped (`video`/`audio`/`subtitle`/`unknown`) | `"unknown"` if unreported |
| `width` / `height` | Mapped (`> 0`) | Mapped (`> 0`) | `Option<u32>` |
| `sample_rate` | Mapped (`> 0`) | Mapped (`> 0`) | `Option<u32>` |
| `channels` | Mapped (`> 0`) | Mapped (`> 0`) | `Option<u16>` |
| `channel_layout` | Mapped (`channel_layout`) | Mapped for mono/stereo; `None` otherwise | `Option<String>` |
| `bitrate` | Mapped (`bit_rate > 0`) | Mapped (`video`/`audio.bit_rate() > 0`) | `Option<u64>` |
| `pixel_format` | Mapped (`pix_fmt`) | Mapped (`pixel_format().name()`) | `Option<String>` |
| `frame_rate` (rational FPS) | Mapped (`avg_frame_rate` -> `r_frame_rate`) | `None` (not exposed by `ac-ffmpeg 0.19.0`) | `Option<FrameRate>` |
| `language` | Mapped (`tags.language`, filtering `und`/`unknown`) | `None` (stream tags not exposed by `ac-ffmpeg 0.19.0`) | `Option<String>` |
| `profile` | Mapped (`profile`, filtering `unknown`) | `None` (not exposed by `ac-ffmpeg 0.19.0`) | `Option<String>` |
| `hdr` (`HdrMetadata`) | Mapped (`color_transfer`/`color_primaries`/`color_space`) | `None` (color signaling not exposed by `ac-ffmpeg 0.19.0`) | `Option<HdrMetadata>` |

## Concurrency & Cancellation Semantics

- Blocking native jobs move an `OwnedSemaphorePermit` and any output `TempDir` staging into `tokio::task::spawn_blocking`.
- If an async caller times out, cancels, or drops its future:
  - Cooperative cancellation (`CancellationToken`) is signalled immediately.
  - The concurrency permit and staging ownership remain held by the blocking worker until it exits, preventing oversubscription under `max_jobs = 1` and preventing late publication.
  - Non-interruptible C calls inside `libav*` finish at the next cooperative packet/frame boundary; immediate forcible thread termination is not attempted (and would be unsound in C/Rust).
