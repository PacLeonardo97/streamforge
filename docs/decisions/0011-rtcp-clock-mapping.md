# ADR 0011: Explicit raw RTP sender-clock mapping

Status: implemented for raw receivers; not wired into rewritten WebRTC RTP.

Raw consumers can already receive RTCP on `RtpOutput`/`SocketPair` sockets.
Expose bounded Sender Report parsing and scalar RTP/NTP mapping under `rtp` so
those consumers can interpret sender time without a mandatory WebRTC backend.
The compound parser validates lengths, padding and report counts. It does not
provide authentication: the consumer must establish the sender identity/trust.

A mapping requires explicit SSRC, negotiated clock rate, consumer-assigned clock
domain and restart epoch, receiver-local freshness limits and drift bounds.
Timestamp arithmetic handles NTP and RTP wrap only within their unambiguous
half-cycle horizons. Stale, inconsistent and ambiguous reports are errors;
invalid reports preserve the last accepted mapping. Replace the mapping with a
new epoch after a sender reset. No wall-clock NTP era is inferred.

Compare audio/video mapped times only when the consumer explicitly knows they
share a sender clock domain and epoch. The resulting signed offset describes
sender-clock correlation, not remote decode/render position, lip-sync quality or
network latency. Two or more reports spanning the configured minimum interval
are necessary for a sender RTP/NTP drift estimate. Mapping uses nominal clock
rate, rather than silently applying an estimated drift correction.

These APIs consume raw FFmpeg RTP/RTCP before continuity rewriting. Forwarding
unmodified sender reports after SSRC/timestamp rewriting would be incorrect.
The existing WebRTC publisher remains responsible for its own sender reports;
this change neither forwards raw RTCP to it nor claims pipeline synchronization.
No background tasks, buffers of reports, global clock state or new dependencies
are introduced. Deterministic unit/local UDP tests complement a real FFmpeg raw
RTP and Sender Report integration test; native platform execution must be
reported separately from source-level support.
