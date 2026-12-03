# Security

streamforge-rs is under development. Previously recorded transitive dependency
advisories are enforced by cargo-audit/cargo-deny; current findings and exact
commands are in docs/validation.md and docs/security. It is not ready for hostile
multi-tenant production deployments. MIT licensing is not a security guarantee.

Report vulnerabilities privately to the repository owner through an available
GitHub private vulnerability report channel. Do not post credentials, tracker tokens,
private magnets, TURN passwords or copyrighted media. The owner must confirm a
supported disclosure contact before publishing a maintenance policy.

The release workflow is manual and uses only the existing prod environment and
CARGO_REGISTRY_TOKEN secret. Required reviewers with self-review prevention must be
configured by the owner. The workflow never changes those settings and fails closed
when protection checks, version/tag validation, audits or packaging fail.

No real publication or public GitHub Release is authorized by the presence of a
token. See docs/releasing.md and docs/security/threat-model.md.
