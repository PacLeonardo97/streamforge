# API overview

Local consumer additions: `Ffmpeg::thumbnail_as` selects PNG or JPEG while
`thumbnail` retains PNG behavior. With `ffmpeg,torrent`, `probe_bridge` probes a
borrowed library-owned loopback bridge without downloading the payload to disk;
it does not accept arbitrary URLs. WebRTC `Config` now exposes `stream_id` and
`audio_first`; tracks are send-only. `Publisher::disconnect_all` joins current
viewers while allowing subsequent offers, whereas `shutdown` ends admission.
See ADR 0005 and the local consumer validation record for compatibility limits.

Use `StreamForge::builder()` to configure only needed backends. Default package
features are empty; `full` enables all five optional modules. The following configurations were checked locally: default,
no-default, each individual backend feature, and all features. The feature-isolation script checks all 32 subsets and verifies disabled backend dependencies are absent.

`SourceProvider::open` returns an owned `Reader::Seekable` or
`Reader::Sequential` with explicit capabilities. `LocalProvider` never removes
input files. `http::HttpProvider` disables redirects/proxies, resolves and checks
all destinations against explicit socket allowlists, pins those addresses for the
request, bounds response bytes and holds connection admission until reader drop.
HTTPS uses a locally configured ring provider and platform certificate verifier.

`Budget::reserve` fails before exceeding logical reservations and releases via
Drop. This measures logical ownership, not total RSS. `Events` uses bounded
backpressure; sends can be cancelled and receiver closure returns an error.
`Session::shutdown` cancels, joins all tasks, and aborts unresponsive tasks at its
shared deadline. Operation errors remain typed and propagate directly.

`Engine::open_bytes`/`open_magnet` create owned `Torrent` sessions. File indices
come from `files()`. Each `open_reader` has an independent position. `playable_bytes`
reports a contiguous verified interval at a file-relative position, while
`downloaded_bytes` reports total verified progress. RAM storage admits the entire
torrent before allocating it and never writes payload files. Keep all bridge/readers
alive only as long as required; they retain storage. Call shutdown after dropping
those owners. No guarantee is made for total upstream metadata/peer allocation RSS.

`http::Bridge` binds only IPv4 loopback and uses a UUID capability path. GET, HEAD,
single explicit/open/suffix ranges and 416 responses are implemented. Excess
connections are closed. Each request has a header limit, copy buffer and entire
request deadline. Shutdown closes listener and request sockets and joins workers.

`Ffmpeg` clones share a semaphore. Probe and transform futures must be awaited to
observe failures and guarantee direct-child reaping; dropping an in-flight future
requests kill-on-drop. Both subprocess pipes are concurrently drained with bounds.
Stderr is not exposed in errors to avoid leaking input credentials or paths.

| Container | Video | Audio |
| --- | --- | --- |
| WebM | libvpx VP8 or compatible copied stream | libopus Opus or compatible copied stream |
| MP4 | libx264 H.264 or compatible copied stream | FFmpeg AAC or compatible copied stream |
| Matroska | FFmpeg validates selected encoder/copy compatibility | FFmpeg validates selected encoder/copy compatibility |
| RTP/UDP | VP8 | Opus 48 kHz stereo |

`Encode` rejects explicitly incompatible WebM/MP4 policies before spawning. A copied
stream's actual compatibility still requires FFmpeg validation. Missing encoders
return errors; no codec substitution is silent. `compiled_accelerators` is only
inventory. `ffmpeg::hardware::Manager` additionally validates exact video configurations through generated encode/decode probes before selecting an encoder. Ordinary `Ffmpeg::convert` retains its software behavior. See ADR 0008 for evidence and fallback limits.

`Continuity` rewrites one ordered RTP track without allocation. Input ordering is
the caller's responsibility; it does not implement a jitter buffer. VP8 PictureID
updates per timestamp/frame and survives `segment()`. `Pacer` accepts an explicit
clock and shared monotonic origin; it rejects backward/reordered timestamps over
half a wrap and observes cancellation.

`Publisher` requires explicit application TLS selection. SDP gathering and writes
are deadline-bounded. Full per-viewer queues disconnect that viewer. Call `remove`
or `shutdown` to close peers and join writer/RTCP tasks. Transporting SDP/ICE,
authentication and authorization belong to the application. RTCP draining does
not currently provide NACK retransmission or PLI-driven keyframe requests.

## Conversion destination ownership

`Ffmpeg::convert` explicitly rejects an existing destination with `Error::Io` /
`AlreadyExists`, including existing directories and dangling symlinks. Only a true
NotFound result permits continuation; other filesystem errors propagate. It stages
encoding in a private directory beside the destination, retains FFmpeg `-n`, and
publishes the complete regular file with an atomic no-replace hard link. Concurrent
callers and external creators cannot be overwritten. No target placeholder is created.
The per-instance process permit also bounds active staging directories.

Failure and cooperative cancellation clean only owned staging data. Destination
files are never deleted. Callers must cancel the token and await the operation for
joined cleanup; dropping a future schedules best-effort background cleanup. Commit
can win a cancellation race, leaving a complete newly created output. Cleanup errors
are surfaced (with precedence over operation errors), including after a successful
commit, so an error does not invariably mean that the destination is absent.

Hard-link support on the destination filesystem is required, and its parent must
remain trusted/stable during the operation. Unsupported hard links return an I/O
error with no unsafe replacing/copying fallback. Subprocess timeout does not cover
filesystem preparation, publication or cleanup, and there is no output disk-byte
quota. See [the bug validation record](../validation/20261204-existing-output.md) for reproduction and checks.


## Playback and live Opus additions

With `ffmpeg,rtp,webrtc`, `webrtc::playback::Controller::open` probes a local file
or owned Range bridge and creates one serialized worker. `play`, `pause`,
`resume(ResumePoint)`, `seek`, `volume` and `stop` use a bounded command queue.
Pause/seek/volume/stop acknowledge after the prior encoder/forwarder has joined.
Invalid commands are rejected before interrupting a working segment. State events
use a coalescing watch channel. Explicit shutdown joins the worker; the publisher
and bridge retain their consumer-owned shutdown responsibilities.

`pipeline::Session::progress()` returns a cloneable live handle. Its snapshot
separates requested position, nominal source-timestamp publisher acceptance,
unknown encoder-processed position and unknown remote-rendered position. Enabled
tracks must both be observed before a conservative checkpoint exists. RTP wrap
and backwards observations are handled before continuity rewrite. Resuming with
`LastAccepted` explicitly permits replay of the checkpoint access unit; select an
absolute position when the consumer owns a more precise checkpoint. No automatic
retry of arbitrary failures is performed; failed playback requires explicit
resume and remains subject to the finite replacement budget.

`ffmpeg::ogg_opus::OggOpusReader` extracts incremental compressed Opus packets
with CRC/header/sequence/continuation validation, sample duration, pre-skip and EOS
trimming. It supports one Opus v1 mapping-family-0 mono/stereo stream; unsupported
mapping, chaining and multiplexing fail explicitly. Interrupted reads terminate
the instance. Pull reads provide backpressure; logical packet budgets do not
represent process RSS limits. Packet timing validates framing, not codec payload
decodability. References: [Ogg](https://www.rfc-editor.org/rfc/rfc3533),
[Ogg Opus](https://www.rfc-editor.org/rfc/rfc7845),
[Opus packet framing](https://www.rfc-editor.org/rfc/rfc6716).

`Ffmpeg::opus_stream` and `opus_stream_bridge` supervise a real encoder and deliver
packets through a caller-owned bounded channel. Slow or closed sinks, malformed
output, cancellation and process failures cause joined cleanup. The output
configuration controls channels, bitrate, coded frame duration, threads, seek,
gain and native-rate reading. Coded duration and presentation duration differ;
a remote raw-Opus transport does not carry Ogg trim metadata automatically.
`opus_stream_reader` accepts a bounded sequential provider pipe and explicitly rejects seek. The Soundbar production migration remains pending.
