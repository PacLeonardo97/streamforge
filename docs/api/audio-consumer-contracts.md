# Audio contracts for independent application consumers

Status: current public API inventory, 2026-12-08. This document does not define
Voice Triggers, STT, TTS, VAD, recognition, actions or application persistence.
Those responsibilities stay with their application and the independent voice
worktree. No files or branches in that worktree were inspected or modified.

## Available contracts and gaps

| Requirement | Existing API / status | Ownership and limits |
| --- | --- | --- |
| Decode a local container/audio file continuously | `Ffmpeg::pcm_stream(path, PcmStreamConfig, sink, cancel)` | Caller owns AsyncWrite sink; supervised external FFmpeg, shared process admission and bounded copy buffer |
| Decode a progressive owned source continuously | `Ffmpeg::pcm_stream_bridge` with ffmpeg+torrent | Caller retains bridge; no full input materialization; same PCM sink/backpressure contract |
| Finite PCM extraction | `Ffmpeg::pcm` | Captured output is bounded by configured stdout limit; unsuitable for indefinite capture |
| Mono16k PCM from supported file/bridge input | `PcmStreamConfig { channels: 1, sample_rate: 16_000, chunk_bytes: 640 }` | Signed16 little-endian interleaved output; FFmpeg performs downmix/resampling |
| Incremental Ogg/Opus framing | `ffmpeg::ogg_opus::OggOpusReader` | Extracts compressed packets; validates headers/CRC/granules and reports timing/trims; it is not an Opus decoder |
| Encode supported file/container input to Opus packets | `Ffmpeg::opus_stream`, `opus_stream_bridge`, `opus_stream_reader` | Bounded caller mpsc sink; mono/stereo48k encoding; configurable coded duration, gain, bitrate and threads |
| Decode continuous raw Opus packets | **PENDING: no public packet decoder API** | Requires persistent state per independent media stream, channel configuration, loss/discontinuity handling and explicit budgets |
| Resample an arbitrary raw PCM byte stream | **PENDING: no typed raw-PCM input API** | Existing output settings are not an input-format declaration; raw bytes lack format/rate/channel metadata |
| Encode arbitrary raw PCM directly to Opus | **PENDING: no typed raw-PCM encoder input API** | `opus_stream_reader` autodetects supported containers; concatenated PCM is not a container |
| Playback control | `webrtc::playback::Controller` for supported WebRTC outputs | Play/pause/resume/seek/volume/stop with explicit resume semantics; not a TeamSpeak playout service |
| Cancellation and process observations | `CancellationToken`, `Ffmpeg::resources` | Cancel then await the operation for direct-child reaping; dropping a future alone is weaker |

A640-byte buffer is a maximum application transfer window corresponding to20ms
of mono16k signed16 PCM. AsyncWrite calls do not promise exact640-byte/20ms
boundaries: applications assemble recognition windows by sample counts and carry
partial writes appropriately. This is not a clock, latency guarantee or rendered
position. PCM configuration changes the output; it does not describe raw input.

Raw Opus packets from a voice transport are not Ogg pages and cannot simply be
concatenated into `opus_stream_reader` or `pcm_stream`. A transport sequence number
is also not necessarily an RTP sequence or timestamp. Do not feed TeamSpeak wire
packets into the RTP jitter/parser APIs. Transport extraction/authentication and
participant identities remain application responsibilities.

## Cancellation, backpressure and resources

Each Ffmpeg clone shares its configured subprocess permits. Use a deliberately
shared instance rather than creating one independent pool for each operation.
Bound capture streams, queued compressed packets and PCM consumer windows. Slow
consumers must observe cancellation and bounded timeouts; no global metrics
server or unlimited history is created by the library. Process snapshots separate
admission permits, owned handles, confirmed reaping and unconfirmed abandonment.
They do not measure total RSS or prove that arbitrary descendant processes exited.

A persistent raw-packet decoder/resampler is not implemented by starting FFmpeg
for every packet. Its eventual generic contract must define stream reset/loss,
format/rate/channel changes, sample counts, bounded buffering, cancellation and
joined shutdown. It must remain independent of speaker identities, recognition
models, bot commands, authentication and TeamSpeak packet formats. Proposed gaps
are tracked in the completion roadmap; the table above does not invent callable
API names for them.

## Consumer integration boundary

Application playback queues, history, permissions, preemption, ducking, command
dispatch and synthesized-audio source selection remain application-owned. Use
existing playback services to enqueue/control audio instead of starting a second
outgoing voice loop. A container-wrapped generated audio source can use the
existing generic file/reader APIs; generation itself stays outside StreamForge.
Keep inbound voice and outgoing playback as distinct streams and cancellation
scopes. Preventing capture of the bot's own voice is application policy.

The current Soundbar development checkout has newer APIs than published0.1.0.
Local source overrides are development-only. Do not change a production dependency
to an unavailable registry version or consider this document release approval.
