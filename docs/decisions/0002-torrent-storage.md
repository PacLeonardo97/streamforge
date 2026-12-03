# ADR 0002: Whole-payload RAM storage for the initial torrent backend

Status: accepted interim implementation. Date: 2026-12-03.

Use librqbit's StorageFactory/TorrentStorage contracts with a memory implementation,
rather than claim its ordinary filesystem backend enforces an unknown disk quota.
Reserve the complete torrent payload plus bookkeeping charges from a shared logical
budget before allocation. Reject excessive file counts, piece lengths and invalid
portable paths. Positioned writes cannot grow files; resize operations must match
the admitted length. All media stays in owned memory; no user file is deleted.

Track verified-piece callbacks separately from received byte totals. Contiguous
playable bytes are computed from the requested position until the first unverified
piece or file end. Independent librqbit readers retain their own seek positions.

This deliberately limits accepted torrent sizes to the RAM budget. It does not
provide the requested evicting streaming cache, bounded total RSS, bounded upstream
metadata/peer allocations, or a disk-backed cache. Those remain required work.
The shared storage reservation remains alive while session/readers hold the data.

A future cache must define verified-piece invalidation and re-download behavior
before eviction can be enabled safely. Removing payload bytes without invalidating
librqbit's verified-piece state would falsely advertise available data. No such
behavior is hidden behind the current API.
