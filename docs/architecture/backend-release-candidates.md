# Review-only torrent backend distribution candidates

Updated: 2026-12-08. No publication is authorized by this document.

## Decision and provenance

Current official librqbit9.1.0 lacks the seven progressive contracts. Official
UTP0.7.0 still resolves vulnerable ringbuf0.4; the reviewed immutable upstream
revision06e1c53c8df6edb2830d6aab64a6d4bed8479908 requires ringbuf0.5.2.
Prefer official releases containing the necessary fixes. Until then, propose
separately named Apache-2.0 backend packages while preserving streamforge-rs as the
single application-facing crate:

- `streamforge-librqbit`, candidate9.1.0, upstream base4309d38769ef93f6ee4f01a1ab147009a197fa8f
  plus all existing progressive modifications.
- `streamforge-librqbit-utp`, candidate0.7.0, upstream immutable revision above.

Names and versions are proposals, not reservations. Publication ownership/name
availability must be rechecked with crates.io before an explicitly approved release.
No new repository or package has been created remotely.

## Local preparation

```sh
python3 scripts/prepare-backend-release.py \
  --output /ABSOLUTE/NEW/CANDIDATE_DIRECTORY \
  --utp-source /EXISTING/CLEAN/PINNED/UTP_CHECKOUT
```

The destination must not exist and its parent must exist. Preparation rejects
symlinks/nonregular source entries, missing licenses, unexpected package/license
metadata, inherited workspace fields and path/Git dependencies. It creates the
directory exclusively, copies source/licenses/notices, preserves public feature names and
library names, renames package metadata and makes the engine alias directly depend
on the proposed registry UTP package. It does not modify active manifests, patches,
lockfiles or the original checkout. Failures retain owned partial output for review.
Use trusted stable source/destination parents; this is a release-preparation tool,
not an adversarial filesystem sandbox.

Each candidate carries source revision, input tree hash, manifest hash and original
Apache license/modification notices. This preserves attribution rather than
relicensing third-party source as MIT. The engine revision is a stated upstream
base with modifications, not a claim that the copied tree is pristine upstream.

## Executed validation and blockers

Preparation succeeded in `/private/tmp/sf-backend-candidates-20261208`; five Python
behavior tests pass, covering preservation, exclusive output, rejected sources and
missing attribution. Full library functional gates pass separately; that does not
validate the fork archive.

The UTP candidate's ordinary `cargo package --locked` archived and independently
verified its default feature library. It emitted an upstream unused lazy_static
dependency warning. Its `cargo package --all-features --locked` exposed an upstream
per-connection-metrics compilation defect: undefined `len` in send_data macro
(three E0425 expansions), plus deprecated std::f64 import. This candidate is not
ready for publication; suppressing the feature or warnings is not a fix.

The engine candidate initially failed Cargo's reserved Cargo.toml.orig inclusion
check because the vendored normalized source carries that file. Preparation must
exclude this generated artifact before retrying; applicable original manifest
provenance remains captured in hashes, source and modification notices.
Even after that correction, real registry verification requires the proposed UTP
package to exist. Do not replace that requirement with undocumented consumer patches
or represent local alias resolution as a registry distribution success.

The candidate engine must pass its own audit/license/native/progressive tests,
including destination-policy changes under ADR0006 before secure full consumer
migration. Backend distribution alone does not solve network destination policy.

## External boundary

Do not change the active library dependency to an unavailable registry package.
Before external publication, review upstream contributions versus maintained fork
costs and obtain explicit owner approval for exact package names, versions, sources
and releases. Publish the transport before its engine dependent, then verify the
library tarball and a clean consumer without overrides. No external action is
needed to continue local security, protocol and consumer validation.


## Follow-up candidate fixes and actual checks

The preparer now excludes Cargo.toml.orig. A fresh engine candidate reaches the
registry dependency resolution step and fails clearly because
`streamforge-librqbit-utp` has not been published. That is the external boundary,
not a successful standalone engine package.

The UTP candidate applies guarded source-copy fixes for the undefined metric byte
length and deprecated std::f64 import, and makes lazy_static optional behind the
existing export-metrics feature. Original checkout and active library dependencies
remain unchanged. Modification notices and per-candidate provenance enumerate
these changes. Fresh all-feature `cargo package --all-features --locked` now
archives and independently verifies successfully without the earlier warnings.
Library tests pass78, with two pre-existing upstream opt-in tests ignored.

The candidate's complete development graph still FAILS audit: libutp-rs2 0.1.4,
used for real interoperability tests, depends on ringbuf0.4.8. Its latest official
release remains0.1.4. Do not delete those tests or silently accept this vulnerability.
A compatible upstream libutp-rs2 update or a further justified maintained transport
test dependency migration is required. Runtime UTP resolves ringbuf0.5.3; this is
not the same finding as the development comparator. Candidate publication remains
BLOCKED despite the successful UTP tarball verification.

Local logs: sf-utp-candidate-fixed.log, sf-utp-candidate-tests-final.log,
sf-utp-candidate-audit-final.log and sf-engine-candidate-registry.log under
/private/tmp. No active dependency source, package version or remote was changed.
