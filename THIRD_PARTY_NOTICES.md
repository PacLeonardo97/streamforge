# Third-party notices and dependency review

Original streamforge-rs code is Copyright (c) 2026 Leonardo Pacheco, MIT licensed.
Dependencies and external tools retain their own licenses. This project does not
relicense, vendor, or modify the reference application's UNLICENSED code.

The repository includes modified Apache-2.0 librqbit source under `vendor/librqbit`,
based on upstream revision `4309d38769ef93f6ee4f01a1ab147009a197fa8f`.
Its copyright remains with the upstream authors, including Igor Katson; preserve
its license and `STREAMFORGE-MODIFICATIONS.md` notices. This is not an official
upstream release. Other source dependencies are obtained by Cargo from their
configured registry or Git source. Binary distributors must retain each dependency's notices
and meet its applicable redistribution requirements. This is not a declaration that
all linked dependencies are MIT licensed. Inspect the exact Cargo.lock and run
`cargo deny --all-features check` for the graph being distributed.

## Reviewed policy additions

- **option-ext 0.2.0**, MPL-2.0, through librqbit's directories dependency.
  [Source](https://crates.io/crates/option-ext/0.2.0),
  [upstream repository](https://github.com/soc/option-ext).
  The unmodified package remains MPL-2.0. MPL sections 3.1–3.4 preserve source,
  licensing and notice obligations for covered files while allowing a larger work
  under another license. No covered implementation is copied into MIT source here.
  Distributors of linked executables must inform recipients how to obtain its MPL
  source and preserve notices; changes to covered files must remain under MPL.
  See the [official MPL FAQ](https://www.mozilla.org/en-US/MPL/2.0/FAQ/).
  The original license text is included in `licenses/MPL-2.0.txt`.
- **webpki-root-certs 1.0.12**, CDLA-Permissive-2.0, root certificate data used by
  rustls-platform-verifier on relevant targets.
  [Source](https://crates.io/crates/webpki-root-certs/1.0.12),
  [upstream repository](https://github.com/rustls/webpki-roots).
  Section 2.1 requires making the agreement text available with shared data.
  Preserve the upstream dataset's notices and included agreement when redistributing
  it. See the [official agreement](https://cdla.dev/permissive-2-0/).
  The original text is included in `licenses/CDLA-Permissive-2.0.txt`.

These specific reviewed licenses are permitted by deny.toml, not ignored through
per-crate exceptions. MIT applies only to the original project. Security advisories
remain enforced independently of the license policy.

## Other dependencies and artifacts

The primary runtime dependencies include Tokio (MIT), tokio-util (MIT), thiserror
(MIT OR Apache-2.0), url (MIT OR Apache-2.0), reqwest (MIT OR Apache-2.0), Rustls
(Apache-2.0 OR ISC OR MIT), librqbit/librqbit-core (Apache-2.0), Serde/serde_json
(MIT OR Apache-2.0), bytes (MIT), UUID (Apache-2.0 OR MIT), anyhow (MIT OR Apache-2.0),
and webrtc (MIT OR Apache-2.0). This overview does not replace the transitive graph
review, especially for target-specific native libraries and cryptographic code.

The lockfile inspected on 2026-12-05 resolves webrtc and rtc 0.21.2,
librqbit-core 9.1.0, locally modified librqbit 9.1.0, and librqbit-utp 0.7.0
from upstream Git revision `06e1c53c8df6edb2830d6aab64a6d4bed8479908`.
The UTP source is Apache-2.0 and updates its ringbuf requirement to 0.5.2;
the current lockfile resolves ringbuf 0.5.3. These statements describe resolved
versions and provenance, not a fresh complete security or license audit.
The [2026-12-04 dependency investigation](docs/security/20261204-dependency-audit.md)
is historical evidence and must not be treated as the current graph's audit.
The [distribution blockers](docs/architecture/distribution-blockers.md) explain
why these local dependency overrides do not currently produce a valid registry
package. Redistribution of modified Apache-2.0 sources must preserve attribution,
provide the license, identify modifications and preserve any applicable NOTICE
requirements; the upstream license notice alone is not a substitute for supplying
the complete Apache-2.0 license text with a distribution.

FFmpeg/FFprobe are external executables and are not bundled. Their builds may have
LGPL/GPL and codec-specific obligations; review the exact binaries you distribute.
The development fuzz harness uses libfuzzer-sys under its own license.

RustSec report data under docs/security includes advisory-specific licenses and
attribution URLs. Historical third-party report text is not relicensed by LICENSE.

The optional FFmpeg module also uses tempfile (MIT OR Apache-2.0) for private
staging-directory ownership. Its license is unchanged by the project MIT license.
