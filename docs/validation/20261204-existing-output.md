# Existing conversion destination protection — 2026-12-04 UTC

## Finding and reproduction

The reported Linux jobs in [run 47077009775](https://github.com/PacLeonardo97/streamforge/actions/runs/47077009775) used FFmpeg 6.1.1-3ubuntu5. FFmpeg refused an existing output, but the library accepted its successful exit status. In FFmpeg 6.1.1, [the overwrite check](https://github.com/FFmpeg/FFmpeg/blob/n6.1.1/fftools/ffmpeg_opt.c#L653-L677) returns `AVERROR_EXIT` for `-n`; [main](https://github.com/FFmpeg/FFmpeg/blob/n6.1.1/fftools/ffmpeg.c#L1249-L1254) maps that result to exit status zero. The old implementation trusted status alone and discarded captured diagnostics on success.

Before the fix, the dedicated regression failed with `expected AlreadyExists, got Ok(())`. See [the retained red output](20261204-existing-output-red.txt). This reproduced the status-only failure using controlled fault injection, not a local FFmpeg 6.1.1 installation. The initial Unix fixture was subsequently replaced by a portable Rust executable retaining the zero-status behavior and verifying `-n` is passed. Real media tests use the installed FFmpeg.

## Ownership and atomic publication

`convert` now uses asynchronous symlink metadata inspection. Existing entries, including dangling symlinks and directories, return `Error::Io(AlreadyExists)`; only `NotFound` permits continuation. Other filesystem errors propagate. Admission is cancellation-aware, and existence is checked again after waiting for a process slot.

The encoder retains `-n` and writes inside a private, uniquely created staging directory in the destination parent. After successful child completion, a same-filesystem hard link publishes the complete regular file atomically without replacement. This protects against separate `Ffmpeg` instances and unrelated concurrent creators, rather than relying on an in-process lock or a preflight check alone. Failure and cooperative cancellation remove only owned staging data; public destination paths are never unlinked, truncated, or replaced. Process admission remains held through cleanup. The optional FFmpeg feature now directly declares its existing MIT/Apache-2.0 `tempfile` dependency; disabled backends retain dependency isolation.

## Executed validation

Host: macOS ARM64, Apple M2 Pro; pinned Rust 1.100.1; FFmpeg/FFprobe 9.1. Commands below ran at repository root. Local-network tests required execution outside the filesystem/network sandbox.

| Command | Actual result |
| --- | --- |
| `cargo test --test regression --features ffmpeg --locked existing_output_rejected_even_when_encoder_exits_successfully` before fix | Failed as expected; retained red evidence |
| `cargo fmt --all -- --check` | Passed |
| `cargo check --all-targets --all-features --locked` | Passed |
| `cargo clippy --all-targets --all-features --locked -- -D warnings` | Passed |
| `cargo test --test ffmpeg_media --features ffmpeg --locked` | All 8 existing tests passed; original assertion unchanged |
| `cargo test --all-targets --all-features --locked` | 42 tests passed; examples and benchmark targets also executed successfully |
| `cargo test --doc --all-features --locked` | 1 doctest passed |
| `RUSTDOCFLAGS="-D warnings" cargo doc --all-features --no-deps --locked` | Passed |
| `python3 scripts/check-regressions.py` | Verified registration and executed 14 tests in 5 permanent files |
| `bash scripts/feature-matrix.sh` | Passed default, no-default, each individual feature, full, all-target compilation, and dependency isolation |
| `python3 scripts/check-package.py --allow-dirty` | Passed package listing, archive verification and all-target/all-feature compilation from the extracted archive |
| `PATH="/private/tmp/streamforge-tools/bin:$PATH" cargo audit --json` | Failed: 3 existing dependency advisories |
| `PATH="/private/tmp/streamforge-tools/bin:$PATH" cargo deny --all-features --format json check` | Failed: same 3 advisories; no license, source or ban errors; existing duplicate/license warnings remain |

The ten new scenarios cover zero-status refusal, real sequential and concurrent conversion, independent instances and shared single-process admission, invalid parent and existing directory, an external creator between preflight and commit, cancellation preserving a competing file, failed/missing encoders, existing input/output identity, permission errors and dangling symlinks (Unix), relative paths, and staging cleanup. No regression test is ignored. An initial relative-path fixture assumed `tempfile` retained relative paths; validation caught this, and the fixture now constructs an explicit relative path without changing process working directory.

## Remaining limitations and unrelated blockers

Security gates remain blocked by `RUSTSEC-2026-0387` (`crypto-bigint` 0.5.5), `RUSTSEC-2026-0620` (`curve25519-dalek` 4.1.3), and `RUSTSEC-2026-0293` (`ringbuf` 0.4.8). No advisory exceptions or policy weakening were added. These are existing upstream dependency issues, not introduced by the optional direct `tempfile` declaration; the resolved lockfile is unchanged.

Post-fix execution on Linux x86_64/ARM64 and Windows is pending CI; local success does not certify those platforms. The inspected pre-fix CI run also contained unrelated platform failures, including the Windows RTP payload-type assertion; this change does not suppress or claim to fix them. No CI workflow or existing FFmpeg integration test was modified.

Atomic publication requires a filesystem supporting hard links and a trusted, stable destination parent. Unsupported filesystems return an I/O error; there is no unsafe replacing fallback. Malicious mutation of the parent directory by an actor with filesystem permissions is outside this path-based API guarantee. Cancellation racing the final commit can leave a complete newly published output. Cleanup failure can return an error after commit; no published output is deleted to compensate. Await token cancellation for joined child reaping and staging cleanup; dropping a future requests best-effort background cleanup. Crash recovery and durability (`fsync`) are not guaranteed, and a crash may leave private staging data. The subprocess deadline excludes filesystem preparation, commit and cleanup. This change adds no output-byte quota or performance claims.

No commit, push, workflow dispatch, publication or GitHub Release was performed.
