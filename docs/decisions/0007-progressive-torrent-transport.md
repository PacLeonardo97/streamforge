# ADR 0007: Progressive torrent transport

## Status

Proposed — production integration blocked.

## Context

StreamForge provides a bounded verified-piece cache and a
demand-driven progressive range reader.

The existing librqbit 9.1.0 storage backend still reserves
the complete torrent payload.

Inspection of librqbit revealed:

- A fixed 32 MiB per-stream lookahead.
- Internal verified-piece availability tracking.
- FileStream reads gated by the internal have bitfield.
- No verified public contract for atomic piece eviction
  and subsequent download recovery.

## Decision

Do not connect an evicting storage implementation directly
to librqbit until piece availability remains consistent
with actual storage contents.

Preserve the existing whole-payload backend until a
progressive replacement passes real integration tests.

Do not modify Cargo registry source files.

## Transport requirements

- Configurable read-ahead.
- Bounded in-flight piece allocations.
- Demand-driven piece scheduling.
- Verified piece delivery.
- Safe eviction and subsequent recovery.
- Correct handling of concurrent readers.
- Cross-file piece support.
- Cancellation and deterministic cleanup.
- Accurate downloaded-byte telemetry.
- No mandatory complete torrent allocation.

## Acceptance tests

Use a deterministic local BitTorrent seeder with:

- 128 MiB payload.
- 256 KiB pieces.
- 4 MiB verified-piece cache.

Verify:

- Initial playback before complete download.
- Random access to distant regions.
- Cache eviction.
- Recovery of previously evicted pieces.
- Byte-for-byte payload integrity.
- Bounded storage consumption.
- Session cancellation and cleanup.

Mock providers alone do not satisfy these criteria.

## Consequences

The progressive reader and cache remain independently
usable, but production torrent migration is incomplete.

No downstream application should remove its existing
torrent transport until feature parity is demonstrated.
