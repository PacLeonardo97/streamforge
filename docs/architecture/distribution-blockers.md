# Distribution blockers

## Current status

Resolved on 2026-12-08 for `streamforge-rs 0.2.0`. With explicit owner authorization,
the two required Apache-2.0 backend crates were published to crates.io:

- `streamforge-librqbit-utp 0.7.0` (upstream `ikatson/librqbit-utp` revision
  `06e1c53c8df6edb2830d6aab64a6d4bed8479908` with `ringbuf = "0.5.2"` and minimal
  `--all-features` compilation fixes).
- `streamforge-librqbit 9.1.0` (upstream `ikatson/rqbit` base
  `4309d38769ef93f6ee4f01a1ab147009a197fa8f` plus all seven StreamForge progressive
  streaming contracts, depending directly on `streamforge-librqbit-utp = "=0.7.0"`).

`streamforge-rs 0.2.0` now depends directly on `streamforge-librqbit = "=9.1.0"`
with no `[patch.crates-io]` overrides in `Cargo.toml` or `fuzz/Cargo.toml`, and
`deny.toml` no longer requires any `allow-git` exception. `scripts/check-package.py`
(`cargo package --all-features --locked` plus extracted archive verification) and
an independent consumer build with `--features full` and zero patches both pass.

Historical 2026-12-05 investigation context is retained below for traceability.

The 2026-12-05 investigation ran:

```sh
cargo package --all-features --locked --allow-dirty
```

The initial sandbox attempt could not resolve the registry host. A network-enabled
retry packaged 90 files (835.1 KiB uncompressed, 198.3 KiB compressed), then failed
verification with seven compiler errors. The local diagnostic log is
`/private/tmp/streamforge-distribution-package-network.log`; this temporary path
is evidence from this machine, not a portable repository artifact. The errors are
also enumerated below so the blocker does not depend on retaining that log.

## Required modified contracts

The normalized package resolves official librqbit 9.1.0. It lacks these contracts
used by StreamForge:

- `TorrentStorage::requires_piece_admission` (`E0407`).
- `TorrentStorage::try_admit_piece` (`E0407`).
- `TorrentStorage::discard_incomplete_piece` (`E0407`).
- `TorrentStorage::supports_piece_eviction` (`E0407`).
- `TorrentStorage::evict_piece` (`E0407`).
- `AddTorrentOptions::progressive_max_inflight_pieces` (`E0560`).
- `ManagedTorrent::stream_with_read_ahead` (`E0599`).

The local changes also coordinate reader access with eviction, invalidate piece
and chunk availability after eviction, bound downloading and verification
reservations, clean failed incomplete pieces, schedule active reader windows,
publish verified availability consistently with storage, and suppress upload
advertisements incompatible with evicting storage. These are correctness and
resource contracts, not packaging-only changes.

Read-only inspection of upstream `main` on 2026-12-05 found none of the added
admission/eviction methods in
[`storage/mod.rs`](https://github.com/ikatson/rqbit/blob/main/crates/librqbit/src/storage/mod.rs),
the reader method in
[`streaming.rs`](https://github.com/ikatson/rqbit/blob/main/crates/librqbit/src/torrent_state/streaming.rs),
or the inflight option in
[`session.rs`](https://github.com/ikatson/rqbit/blob/main/crates/librqbit/src/session.rs).
The observed file SHAs were respectively
`ba55bf494186794076e9c22f436c38ef802f764a`,
`5326170de09d0e8d140de09ed1d635a2e82c4a1f`, and
`7580248dd40d01b5d3066486aa35a30d9265312e`.
This inspection does not establish compatibility with every upstream branch.

## Provenance and security dependency

`vendor/librqbit/STREAMFORGE-MODIFICATIONS.md` identifies upstream rqbit revision
`4309d38769ef93f6ee4f01a1ab147009a197fa8f`, package version 9.1.0,
Apache-2.0, with StreamForge modifications. Preserve the upstream copyright,
license and modification notices; this source is not relicensed under MIT.

The root also patches librqbit-utp 0.7.0 to upstream Git revision
`06e1c53c8df6edb2830d6aab64a6d4bed8479908`. This is the upstream
[merge of PR #3](https://github.com/ikatson/librqbit-utp/commit/06e1c53c8df6edb2830d6aab64a6d4bed8479908),
dated 2026-09-29, changing the ringbuf requirement from `^0.4.7` to `^0.5.2`
without changing the UTP package version. The inspected registry 0.7.0 manifest
retains `^0.4.7`; the local lockfile resolves ringbuf 0.5.3 through the Git patch.
The pinned UTP manifest and license declare Apache-2.0 and retain Igor Katson's
copyright notice. This provenance review is not a complete dependency audit.

## Cargo boundary

Cargo patches are controlled by the consuming workspace root. Neither StreamForge's
local librqbit path patch nor its UTP Git patch is inherited when StreamForge is a
dependency. Adding vendor files to the archive alone would not change this.
The patch inside the vendored dependency's manifest is also not a downstream
override. The current archive excludes `vendor/` and fails real verification;
`cargo package --list` alone cannot demonstrate distributability.

Do not remove the patches, restore vulnerable dependencies, replace progressive
playback with full downloads, or require undocumented consumer overrides to make
a publication check pass.

## Recommended resolution

Prefer contributing the required contracts upstream and consuming official
registry releases containing both the progressive implementation and the UTP
security update. Revalidate behavioral tests against the actual released sources.

If upstream release timing prevents distribution, the alternative requires owner
approval: publish clearly named, separately attributed engine and, if necessary,
UTP forks. Dependency aliases can preserve internal Rust import names. The engine
fork must directly depend on the registry-compatible patched UTP package, rather
than rely on a dependency-level patch. Check package-name availability, licenses,
transitive security and API compatibility before choosing names or versions.
Publishing additional packages and maintaining forks are explicit architectural
and release decisions; this document grants no approval.

After the dependency strategy is implemented, run real `cargo package`, inspect
its contents, compile the extracted archive outside the source repository, and
install it into a clean consumer with the supported feature matrix. Repeat
dependency security and license gates. Preserve the existing exact-commit CI
evidence and manual `prod` approval process. No crate, fork or GitHub Release may
be published without explicit owner authorization.


## Version identity

The local manifest remains 0.1.0, but Soundbar's preserved published lockfile
already identifies registry `streamforge-rs 0.1.0` with checksum
`7d06056da192af88d030a3bf6b512d060ef267f54a4acae81a499584bc88654a`.
The tested checkout contains additional APIs beyond that package. Registry 0.1.0
cannot be overwritten. Select a new SemVer version after the final API and
consumer review; no version bump or release is authorized by this record alone.
