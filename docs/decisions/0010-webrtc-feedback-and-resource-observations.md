# ADR 0010: Receiver feedback, explicit adaptation and resource observations

Status: accepted for local validation.

## Feedback and adaptation

The native interceptor chain retains bounded NACK handling, reports and transport
feedback. A bounded interceptor marks received RTCP for application delivery.
Publisher feedback is attributed to the negotiated viewer and media SSRC before
classification. The broadcast observer is bounded; lag is explicit. Overflow in
the interceptor closes the affected peer rather than accumulating packets.

Applications explicitly subscribe and apply `adaptation::Policy` decisions through
`playback::Controller::apply_feedback`. There is no automatic adaptation by default.
The policy bounds viewer state, expires reports, considers the worst viewer and
requires healthy reports from all active viewers before increasing bitrate.
Cooldowns and hysteresis limit oscillation. NACK counts are requests, not measured
loss. REMB is the receiver's estimate; it is not a locally proven bandwidth limit.
Raw Receiver Report timing fields do not establish RTT. No RTT estimator or
congestion estimator is claimed.

The controlled encoder replacement path changes the configured bitrate or starts
a new keyframe while preserving the pipeline session's RTP continuity. Callers
must choose a resume checkpoint explicitly. `LastAccepted` may replay an access
unit and does not prove remote playback. RTCP is not blindly forwarded to FFmpeg:
the native publisher owns viewer SSRCs and packet numbering. Native retransmission
support is distinct from proof that a particular lost packet was recovered.

The real local peer test negotiates feedback, sends encrypted RTCP, observes all
five classifications, applies PLI and loss decisions, and receives new keyframes
with increasing timestamps and unchanged stream identity. This is not proof of
perfect audiovisual continuity or adaptation over a congested public network.

## Resource observations

Component-scoped snapshots use bounded scalar counters and existing bounded
queues. They require neither a global registry nor an HTTP metrics server.
Snapshots across multiple atomics are observational rather than transactional.

- FFmpeg separates admission permits, owned child handles, confirmed reaping and
  unconfirmed reaping. Dropping an unawaited operation cannot establish OS cleanup.
- Torrent separates admitted sessions, reader handles, logical reservations and
  cumulative successful read bytes. Repeated reads count again. Session admission
  is not a count of upstream tasks, and logical payload budgets are not RSS.
- RTP observes successful socket binds, owned releases and explicit native handle
  transfers. Transferring a socket does not mean it was closed. Pipeline sessions
  share this scope across encoder replacements.
- WebRTC separates configured limits, observed connected viewers, queued deliveries,
  queue rejection and classified feedback. Queue admission is not network delivery
  or remote rendering. Listed worker handles exclude cleanup already in progress.

No snapshot establishes process RSS, CPU consumption, total descriptors, physical
storage usage or a remote consumer's rendered media position. These require
separate measurements with a stated method and environment.
