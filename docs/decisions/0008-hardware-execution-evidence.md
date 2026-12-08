# ADR 0008: configuration-specific hardware execution evidence

Status: implemented locally; native hardware support remains evidence-dependent.

## Decision

`ffmpeg::hardware::Manager` owns a bounded, TTL-based capability cache and shares
its `Ffmpeg` subprocess semaphore. Detection is explicit, serialized and
cancellable. Inventory output, capture bytes, image dimensions, preferences,
cache entries, device observations and subprocess lifetimes have explicit limits.
Waiting for cache access and subprocess admission also has a deadline.

A capability distinguishes the target operating system, compiled accelerator,
compiled encoder, compiled decoder, explicit device-path access and runtime
encode/decode evidence. An automatic device never becomes filesystem-verified
merely because its backend is supported on the operating system. Compiled names
are never accepted as execution proof. Each runtime probe requires two generated
frames and successful process exit. Hardware decode additionally requires a
strict hardware output surface, preventing CPU output from counting as hardware
proof. Decode probes use bounded generated Matroska fixtures in owned temporary
directories; fixture bytes never share a pipe with FFmpeg progress text.

Requests identify codec, container, raw pixel format, dimensions, frame rate,
thread budget, bitrate and output protocol. Unsupported combinations are rejected
before process creation. The existing RTP pipeline remains VP8/Opus. H.264 file
conversion does not imply H.264 RTP support.

Conversion selects an execution-verified encoder. A controlled synthetic probe
may reject a candidate, after which explicitly allowed software is independently
probed. If a selected hardware encoder subsequently disappears, only recognized
backend-specific unavailability diagnostics permit one software retry. Invalid
media, cancellation, timeouts, filesystem/security errors, diagnostic limits and
unknown errors propagate. Classification is intentionally conservative: mixed
invalid-argument diagnostics may prevent a retry rather than mask an input error.
VideoToolbox's implicit software encoding is disabled.

Each conversion attempt retains the existing private staging and atomic
no-replace publication contract. Failed attempts never publish partial data or
remove consumer-owned output. The ordinary `Ffmpeg::convert` API is unchanged.

## Limits

Execution validation describes this exact request on this machine at probe time.
It is not a guarantee about another resolution, driver, device or later process.
The cache can be explicitly refreshed. Two frames are a capability probe, not a
performance or stability test. Process RSS and hardware driver allocations are
not hard limited by these logical budgets. Configured device paths are trusted
configuration; on Unix, non-character devices are rejected before access checks.

Hardware decoder evidence is exposed independently; file conversion currently
selects the encoder and uses ordinary input decoding. Dynamic hardware selection
has not yet been connected to continuous RTP or playback-controller operations.
D3D11VA/DXVA2 are decode-only candidates. Linux ARM64/Pi 5 device support must be
proven on a real accessible device; platform support alone is not evidence.

## Validation

Real FFmpeg tests validate software encode/decode, geometry, cache eviction and
refresh, output ownership and a native backend report. Simulated executable tests
validate false success, timeouts, one permitted replacement and invalid-input
propagation. Unit tests cover admission, inventory limits and conservative error
classification. Native runs do not silently skip missing FFmpeg/FFprobe.
