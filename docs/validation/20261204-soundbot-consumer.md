# SoundBot local consumer validation — 2026-12-04

StreamForge was integrated into the existing local SoundBot Rust backend using
`streamforge-rs = { path = "../../../streamforge", features = ["full"] }`.
Cargo metadata confirmed `/Users/pacheco/Desktop/streamforge/Cargo.toml`.
No repository was cloned, moved or renamed. No commit, push, tag, real publication,
workflow change or deployment was performed. Existing SoundBot workflow edits and
later staged StreamForge edits were preserved.

The complete application report is at the local path
`/Users/pacheco/Desktop/pentelho-soundbar/apps/server-rust/docs/STREAMFORGE_LOCAL.md`.
It contains the compatibility matrix, changed files, commands, security findings,
measurements and manual TeamSpeak 6 checklist. ADR 0005 records the narrow generic
extensions; the architecture compatibility assessment retains the initial review.

## Executed commands and results

Host: Apple M2 Pro, macOS ARM64; pinned Rust 1.100.1; FFmpeg/FFprobe 9.1.

| Command / scope | Actual result |
| --- | --- |
| `cargo fmt --all -- --check` | Passed in both repositories |
| `cargo check --all-targets --all-features --locked` | Passed in both repositories |
| `cargo clippy --all-targets --all-features --locked -- -D warnings` | Passed in both repositories |
| `cargo test --all-targets --all-features --locked` | StreamForge 46 passed; final SoundBot 93 passed, 7 pre-existing opt-in live tests ignored |
| `cargo test --doc --all-features --locked` | StreamForge 1 doctest passed |
| `RUSTDOCFLAGS="-D warnings" cargo doc --all-features --no-deps --locked` | StreamForge passed |
| `python3 scripts/check-regressions.py` | Verified/executed all 16 regressions in 7 files |
| `bash scripts/feature-matrix.sh` | Passed default/no-default/individual/full tests and all 32 feature subsets with backend dependency isolation |
| `cargo audit` | Failed: library 2 existing findings; consumer 10 findings in vulnerable versions already present at baseline |
| `cargo deny --all-features check` | Library failed on the 2 advisories; zero license/source/ban errors, existing warnings retained |
| `python3 scripts/check-package.py --allow-dirty` | Self-contained archive/extracted target verification passed |
| `cargo publish --dry-run --all-features --locked --allow-dirty` | Passed; upload explicitly aborted due to dry run |
| `cargo build --release --locked` | SoundBot passed locally; not deployed |
| SoundBot root `npm run format:check`, `npm run typecheck`, `npm test`, `npm run build` | Passed; frontend tests 16 passed |
| SoundBot root `npm run lint` | Existing music import-order error and two existing frontend warnings; frontend source untouched |
| Private `docker compose ... config --quiet` | Passed; build/runtime blocked by absent Docker daemon |

The private `.local/streamforge/run test` command in SoundBot was executed with
cargo-audit/deny on PATH, ran all gates despite failures and returned failure for
security and existing frontend lint. Final SoundBot Rust validation additionally
covered its actual ManagedTorrent reader adapter test. Required binaries were
present; no new silent skips, advisory ignores or lint suppressions were added.

## New regression and consumer behavior

The consumer's strict Clippy exposed a 17,608-byte probe future containing inline
pipe buffers. The new timestamped regression was created before the fix and failed
as expected; [red evidence](20261204-media-future-red.txt) is retained. Moving each
bounded 8-KiB capture buffer to heap ownership made the retained-future-state test
pass its 8-KiB ceiling. No subprocess data limit was relaxed.

Consumer tests execute real library probing, JPEG generation, PCM, transcoding,
concurrent same-output protection, cancellation, timeout and overflow errors;
real FFmpeg VP8/Opus reaches two native peer receivers through SoundBot's adapter.
Generated trackerless metadata resolves from an explicit local seed; independent
seekable readers, GET/HEAD/206/416/suffix ranges and cleanup are verified. A separate
unit test serves exact Range bytes from the actual SoundBot ManagedTorrent reader.
Candidate notifications are staged until after the application's SDP offer.
Existing real pause/resume/seek/volume/stop and EOF tests remain passing.

The isolated application was also run: health, local login, generated WAV upload,
sound listing and bot status returned HTTP 200. Stored WAV duration was verified
as 500 ms, bot state as disconnected. SIGINT stopped the runner normally. No real
TeamSpeak connection or public swarm was used for the new validation.

## Actual short-run measurements

Measured four-test consumer harness, sequential execution via macOS `/usr/bin/time -l`:
4.73 s real, 0.49 s user CPU, 0.18 s system CPU; reported maximum RSS 33,259,520 bytes
and separate OS peak memory footprint 9,093,624 bytes. These are command statistics,
not a memory bound for all subprocesses or the system.

Fixture/configuration: generated 2.2-second 64x48 VP8/Opus, stereo 48-kHz PCM WAV,
one encoder thread, requested video bitrate 100 kbit/s, two loopback receivers,
no public STUN/TURN, and a 262,144-byte locally seeded generated torrent.

- Two-viewer startup 501 ms; first A/V track-arrival difference 1 ms. Arrival
  timing is not decoded lip-sync or long-run drift.
- Media operations after generation 312 ms; retained fixtures 468,417 logical
  bytes and 475,136 allocated-block bytes at the filesystem checkpoint.
- Torrent startup/ranges 6 ms; seek/read checkpoint 841 microseconds. One tiny,
  already-seeded loopback GET measured 499,599,777 bytes/s, not public swarm speed.
- Torrent logical reservation 262,288 bytes; asserted zero after shutdown.
- Isolated REST application warm-snapshot startup 1,518 ms; idle process snapshot
  38,272 KiB RSS and 3.46 seconds accumulated CPU. Local application data snapshot
  720 KiB allocated via du, including DB/cache/generated upload, excluding build caches.

## Limits and remaining work

Library advisories RUSTSEC-2026-0620 and RUSTSEC-2026-0293 remain enforced. Consumer
p256 additionally retains RUSTSEC-2026-0387; rusqlite/libsqlite3-sys and the Swagger
zip build dependency add the documented application findings. Baseline HEAD
lockfile comparison confirmed all affected versions already existed. No major
patch or exception was used. The integration is not a secure release approval.

Native Linux/Windows, Docker runtime, public discovery/recovery, real TeamSpeak,
validated hardware acceleration, coverage percentage, decoded A/V drift and a
long-running resource soak were not certified. Docker Desktop startup approval
was requested, not assumed. SoundBot keeps working continuous process controls,
secure persisted discovery and hardware policy because the library lacks complete
replacement contracts. The consumer's large-movie cache policy is not equivalent
to the library's full-payload RAM admission. Existing application buffer estimates
must not be confused with the library's contiguous playable-byte accounting.

Run from `/Users/pacheco/Desktop`:

```sh
./pentelho-soundbar/.local/streamforge/run start
./pentelho-soundbar/.local/streamforge/run test
./pentelho-soundbar/.local/streamforge/run docker
```

The last command requires an approved running Docker daemon. Audit/deny must be on
PATH (currently `/private/tmp/streamforge-tools/bin` locally). Private credentials,
markers, Docker files and isolated data are Git-excluded in SoundBot. The local
API binds 127.0.0.1:13030; do not use the normal frontend proxy pointing at 3030.
The detailed consumer report explains non-production TeamSpeak ports and checks.
