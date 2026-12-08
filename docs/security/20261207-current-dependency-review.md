# Current dependency security review — 2026-12-07

## Scope and tools

Explicit Phase A audit covers runtime, optional, build, development and
platform-specific entries in the root and separate fuzz locks, plus Soundbar's
resolved local consumer graph. Tools already on PATH: cargo-audit 0.23.0 and
cargo-deny 0.22.2. RustSec database inspected at commit
c3bc49d6e15567a54597cb9be2abb292001b7f6e (2026-12-07).
No advisory exceptions, disabled checks or application relicensing are authorized.

## Current CI findings and remediation

Security run 47815526554, job 146616642178, reported two newly published
serde_json advisories, rather than the historical curve/ringbuf findings:

- RUSTSEC-2026-0649: RawValue deserialization from maps can skip validation.
- RUSTSEC-2026-0650: crafted private RawValue marker can bypass stack limits.

The root resolves serde_json 1.0.154 before remediation. Selected 1.0.157 is the
first patched compatible release; MIT OR Apache-2.0, Rust 1.71 minimum, compatible
with the pinned Rust 1.100.1. The root optional dependency now requires >=1.0.157
within major 1, and the lock changes only this package's version/checksum.
Paths include direct media metadata/signaling, reqwest, librqbit and librqbit-dht.
No new transitive package is introduced by this root update.

Dedicated registered regression `20261207_120703_rejectJsonRawMarkerRecursion.rs`
failed its dependency admission assertion before the update and passed afterward.
Its bounded private-marker and nesting behavior smoke test already passed before
the update with the actual enabled features. Do not claim an executed stack
exhaustion or RawValue-map exploit: the optional raw_value API is not enabled by
this project and no deliberate stack crash was run.

After remediation, root `cargo audit` exits 0 with the separate chrono maintenance
warning. `cargo deny --all-features check` exits 0: advisories, licenses and sources
pass; duplicate-version warnings remain. This is not zero-warning dependency
health or permission to disregard the unmaintained backend dependency.

## Separate fuzz workspace

The checked-in fuzz lock initially resolved registry UTP 0.7.0/ringbuf 0.4.8,
serde_json 1.0.154 and the old native SHA1/crypto-hash graph. The independent
workspace did not inherit the root patches. Its own explicit development patches
now select the same reviewed vendored engine and immutable upstream UTP security
revision as the root. This is a documented development override, not a workaround
claimed suitable for published consumers. Refreshing its lock removes the old
crypto-hash/native crypto packages and resolves ringbuf 0.5.3 and serde_json1.0.157.
The new untrusted0.7.1 entry belongs to the already selected aws-lc-sys dependency.

`cargo audit --file fuzz/Cargo.lock` now exits0 with chrono maintenance warning.
Deny fails the existing libfuzzer-sys0.4.13 license expression
`(MIT OR Apache-2.0) AND NCSA`. NCSA is not in the current allowlist. This is a
license-policy admission failure, not a security advisory.

The NCSA text was reviewed from the SPDX license-list repository:
https://raw.githubusercontent.com/spdx/license-list-data/main/text/NCSA.txt
It permits use/modification/distribution/sublicensing subject to source/binary
copyright, condition and disclaimer retention, plus non-endorsement. These
permissive terms can coexist with MIT original code. The upstream Rust wrapper
retains MIT/Apache while its LLVM libFuzzer code retains its own licensing.
The runtime crate archive excludes fuzz; distributors of fuzz executables must
retain actual upstream LLVM notices, not merely the SPDX template.

No license allowlist change has been made. Admitting NCSA would be an explicit
reviewed policy extension; retaining the current policy leaves fuzz deny BLOCKED.
Do not downgrade the fuzzer to conceal the underlying license or whitelist its
package to bypass obligations.

## Maintenance blockers and consumer graph

Chrono0.4.45 is unmaintained, RUSTSEC-2026-0543, with no patched release.
The root path is librqbit9.1 -> librqbit-dht9.1 -> chrono. Official engine/DHT
9.1 remain current. Removing chrono requires an upstream/backend migration and
separate behavioral validation; an audit exit0 does not resolve that maintenance
blocker. No crypto-hash or pin-utils remains in the refreshed root/fuzz graphs.

Soundbar's initial current graph had eleven vulnerability occurrences: p256 /
elliptic-curve / crypto-bigint, direct curve25519-dalek, bundled SQLite through
rusqlite, six ZIP advisories through Swagger UI and the two serde_json advisories.
It also had chrono maintenance and yanked pin-project-lite warnings. Real
consumer migrations are being tested separately; initial findings are not final
results. The application has no deny.toml: applying Cargo Deny's empty default
license allowlist is not evidence that all dependencies have incompatible licenses.
Diagnostic use of the library's reviewed allowlist accepts dependencies and rejects
only the application's existing UNLICENSED metadata. Do not relicense Soundbar.

## Logs and unresolved acceptance

Actual local logs are `/private/tmp/sf-phase-a-{audit,deny}-after.log`,
`/private/tmp/sf-fuzz-{audit,deny}-after.log` and the initial audit agent's
`{sf,sb}-a3-current-*` reports. Findings above remain available without retaining
those temporary files. Full feature/functionality gates and final consumer audit
results are recorded in the completion roadmap as they execute.


## Consumer remediation follow-up — 2026-12-08

Current Soundbar audit now reports zero vulnerabilities after supported upstream
migrations, without incompatible patches: p2560.14.0, curve25519-dalek5.1.0,
rusqlite0.41.1/libsqlite3-sys0.39.1, utoipa6.0.0/Swagger UI10.0.2/zip9.0.5,
serde_json1.0.157 and non-yanked pin-project-lite0.2.19. The P-256 SEC1 adapter
was updated for upstream API names while known key/ECDH/signature wire vectors
remain verified. Real Swagger assets and OpenAPI endpoints are tested.

Security-only gates passed97 tests,format,check,Clippy and release build. New Ogg
production delegation has a separate subsequent validation record; do not infer
its success from those earlier97 tests. Chrono maintenance remains unresolved.
Diagnostic library-policy deny still rejects direct unmaintained chrono and the
private application's UNLICENSED metadata. This is not a new application license
policy or evidence that private first-party code needs relicensing. Dependency
licenses pass the reference allowlist; no application license change was made.

A separate proposed UTP candidate package verifies and passes78 upstream tests,
but its development comparator libutp-rs2 still resolves vulnerable ringbuf0.4.8.
That candidate is BLOCKED despite runtime ringbuf0.5.3 and a successful tarball
verification. The active library/fuzz graphs do not include this comparator.
