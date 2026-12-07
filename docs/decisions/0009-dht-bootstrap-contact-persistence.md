# ADR 0009: bounded, explicit DHT bootstrap-contact checkpoints

Status: implemented locally; complete transport destination-policy migration
remains blocked under ADR 0006.

## Decision

Reuse librqbit's DHT. Persist only numeric bootstrap/routing contacts, without
infohashes, torrent payload peers, tracker credentials, announcements or tokens.
A restored contact list seeds the existing DHT, which rediscovers routing state.
This does not restore node identity, routing buckets, listen port or peer store.
No second DHT implementation or mandatory database is introduced.

The object-safe `torrent::dht_store::Store` supports bounded memory and file
implementations; consumers can adapt another store. A versioned binary format has
explicit contact/byte limits and a corruption-detecting CRC. Missing state is
separate from malformed, oversized and unknown-version state. CRC is not an
integrity/authentication boundary against an attacker.

`torrent::dht::Contacts` serializes checkpoint updates across sessions sharing the
handle. Configured and restored contacts are admitted before network startup.
The conservative public-unicast policy rejects private, loopback, link-local,
mapped, multicast, documentation and transition/special-purpose ranges. Explicit
pinned numeric sockets permit constrained local tests. This is contact admission,
not authorization of every packet subsequently sent by librqbit.
The prefix classification was checked against the IANA
[IPv4](https://www.iana.org/assignments/iana-ipv4-special-registry/) and
[IPv6](https://www.iana.org/assignments/iana-ipv6-special-registry/) registries on
2026-12-05; globally reachable special-purpose exceptions are conservatively
rejected too. Future allocation changes require review.

At least one configured or restored contact is required. No implicit public DNS
bootstrap fallback is permitted in this mode. Upstream persistence is explicitly
disabled. Optional attachment requires the existing explicit public-discovery
consent; a private engine cannot attach it. Supplied private metainfo is rejected
before session creation when public discovery is enabled. Public/private identity
of a magnet cannot be proven until metadata resolution: the existing requirement
to enable public discovery only for known-public magnets remains, and ADR 0006's
transport/privacy limitations are not claimed resolved.

Checkpointing is explicit through `Torrent::checkpoint_dht` or
`shutdown_preserving_dht`. Ordinary existing shutdown keeps its previous behavior.
The new shutdown requests backend stop before a final save and returns storage
errors. Its token is independent of the cancelled torrent. Crucially, librqbit9.1
`Session::stop` waits a fixed grace period rather than joining every task;
contact persistence does not upgrade that upstream lifecycle guarantee.

## Resource and ownership boundaries

File I/O runs in a bounded blocking worker. Admission is retained by the worker
even when a caller drops its future, and save data is cloned only after admission.
Cooperative cancellation/deadline failures join cleanup when awaited, but a
blocked filesystem syscall can outlast the requested deadline. A custom Store
must honor its cancellation/byte/time/resource contract; Contacts does not wrap
and drop an admitted store operation at a second timeout.

File paths must be explicitly owned regular snapshot files under trusted stable
parents. Unrelated files, symlinks, directories, malformed state and unknown
versions are preserved. First publication uses an atomic no-replace hard link;
recognized updates use same-directory atomic rename after file sync. Only the
owned random staging file is removed. A completed commit may win a cancellation
race. Cleanup failures propagate, including after a successful commit. Independent
store instances are atomic last-writer-wins; share a Contacts/FileStore handle to
serialize updates. No cross-process merge or filesystem power-loss guarantee is
claimed. Directory sync and total process RSS are outside these logical limits.

## Validation

Store tests cover version/corruption/size rejection, cancellation, worker admission,
concurrent readers/writers, preservation of unrelated files and bounded retention.
Real loopback UDP DHT tests respond to actual backend queries and advertise a
compact local contact. They require an observed routing contact before accepting a
checkpoint, reopen a file store and start another engine using persisted contacts
only. Empty bootstrap and missing public consent fail explicitly. A new registered
private-metainfo regression covers pre-network rejection. Its old live red run
was blocked by the requirement not to send public DHT traffic; this is documented
rather than represented as a reproduced network exploit.
