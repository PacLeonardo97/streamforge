# ADR 0007: Progressive torrent transport

## Status

Implemented locally with a modified librqbit transport; registry distribution blocked.

## Context

StreamForge provides a bounded verified-piece cache and a
demand-driven progressive range reader.

The official librqbit 9.1.0 storage backend does not expose the contracts
required by StreamForge's evicting progressive storage. The local repository
therefore uses the modified transport in `vendor/librqbit`.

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

Use the modified transport with storage admission and eviction, bounded in-flight
pieces, configurable read-ahead, demand-driven scheduling and coordinated
availability publication. Preserve the ordinary filesystem-backed mode as a
separate configuration; it is not a fallback for progressive storage failures.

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

`Engine::new_progressive` connects the verified-piece cache to the modified
transport. The library uses `AddTorrentOptions::progressive_max_inflight_pieces`,
`ManagedTorrent::stream_with_read_ahead` and the added `TorrentStorage` admission,
cleanup and eviction methods. Removing the patch breaks both compilation and
the progressive storage contract.

The acceptance scenario above remains the validation contract, not a statement
that every platform or long-running workload has been validated. Consult the
actual integration tests and execution records for measured results.

The local patch is not inherited by downstream Cargo consumers. Real package
verification fails against official librqbit 9.1.0. See
[distribution blockers](../architecture/distribution-blockers.md) for reproduced
errors, provenance and the required registry distribution decision.

No downstream application should remove its existing
torrent transport until feature parity is demonstrated.
