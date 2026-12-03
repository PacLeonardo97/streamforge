# ADR 0001: Ownership and implementation boundaries

Status: accepted for implementation. Date: 2026-12-03.

Implement independently after reference inspection. Do not copy reference code.
Original project code is MIT licensed. Publication requires explicit owner approval and passing dependency review.

Core owns provider-independent contracts and has no implementation dependencies.
ADR 0004 consolidates implementations into optional modules of one package. Providers return explicit
seekable or sequential readers; seeking a sequential input is an error. Cancellation
is cooperative and inherited through child tokens. Explicit asynchronous shutdown
joins owned tasks and reaps subprocesses; Drop requests cancellation as a fallback.

Resource admission happens before allocating or starting work. Permits are RAII
owned, shared budgets use atomic checked admission, and logical accounting is not
RSS or physical disk usage. Events use bounded channels; senders observe backpressure
and cancellation. Observational events must never hide terminal errors.

HTTP source connections must pin validated resolved addresses, reject redirects by
default, and enforce scheme, response, connection and read limits. Loopback bridges
use per-instance unguessable paths and bounded concurrent requests. Torrent engines
must use verified upstream storage hooks; downloaded totals are not playable bytes.

FFmpeg receives literal arguments without a shell. Pipes are concurrently drained
with explicit limits. Failure, timeout and cancellation all kill and reap the child.
Hardware inventory is distinct from successful device execution. Fallback requires
a replayable source and an explicit policy.

RTP parsing validates complete headers, extensions and padding. Continuity state
belongs to one output track and survives encoder segment replacement. WebRTC owns
peers and RTCP tasks, while signaling and authentication belong to the consumer.
