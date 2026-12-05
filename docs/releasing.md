# Controlled releases of streamforge-rs

The root package is `streamforge-rs`; Rust imports use `streamforge_rs`. The GitHub
repository remains https://github.com/PacLeonardo97/streamforge. Initial version is
0.1.0. Only one crate is published; the separate fuzz harness is never published.
No command in this guide is authorization to publish during implementation.

## Manual setup by the owner

1. Keep the existing GitHub environment **prod** and secret
   **CARGO_REGISTRY_TOKEN**, with those exact names. Do not rename or recreate them.
   Verify the existing token is valid, unexpired and scoped for publishing this
   crate using the intended crates.io owner account. Do not print or upload it.
2. In repository Settings → Environments → prod, enable **Required reviewers**
   and assign at least one authorized maintainer. Disable **Prevent self-review**
   when the repository owner must initiate and approve releases independently.
   Manual deployment approval remains mandatory. The workflow checks the reviewer
   configuration through the read-only environments API and refuses publication
   when required reviewers are missing. Do not rely on merely naming an
   environment to enable approval.
3. Configure prod's selected deployment refs to allow **tags** matching `v*`.
   Prefer disabling administrator bypass. Protect `main`, require reviewed workflow
   changes and passing CI, and restrict release-tag creation to maintainers.
4. Enable GitHub Actions and allow the publish job's narrowly scoped
   `contents: write` permission for creating/associating a GitHub Release. Other jobs
   use read permissions. The validation job uses `actions: read` to inspect prod;
   no additional PAT or secret is introduced.

GitHub documents [environment protection](https://docs.github.com/en/actions/how-tos/deploy/configure-and-manage-deployments/manage-environments)
and the [read-only environments API](https://docs.github.com/en/rest/deployments/environments).
The workflow implements these checks without configuring account settings itself.

## Before any release

Resolve all recorded advisories; do not bypass the security jobs. Complete the
appropriate feature, platform, media and packaging validation. Update CHANGELOG.md
and Cargo.toml/Cargo.lock together. Stable versions use X.Y.Z; prerelease inputs
are deliberately rejected by this workflow. MIT applies to original code, while
third-party source and notices remain under their own licenses.

After explicit owner authorization to commit/push, land the reviewed release commit
on protected main through the normal process. Do not rewrite history or bypass
branch protection. Verify version 0.1.0 is still unused on crates.io:

```sh
python3 scripts/check-release.py --version 0.1.0 --check-registry
```

Availability is a point-in-time check, not a reservation. Existing or yanked
versions cannot be overwritten. If the name/version conflicts, stop for an owner
version/name decision rather than attempting to publish it.

## First approved 0.1.0 publication

Only after explicit approval of the exact release commit and publication:

```sh
git tag -a v0.1.0 APPROVED_MAIN_COMMIT_SHA -m "Release streamforge-rs 0.1.0"
git push origin refs/tags/v0.1.0
gh workflow run release.yml --repo PacLeonardo97/streamforge --ref v0.1.0 -f version=0.1.0 -F confirm_publish=true
```

Alternatively open Actions → Publish streamforge-rs → Run workflow, select the
**v0.1.0 tag**, enter `0.1.0`, and explicitly check confirm_publish. Selecting a
branch, a mismatched tag/version/SHA, a non-main commit, or an existing crate
version fails immediately. Dispatching the workflow from an arbitrary feature
branch cannot reach the publishing step.

The read-only preflight checks the existing prod reviewer rules, tag ancestry,
version/metadata and crates.io. It also requires successful CI, security and
package workflow runs from a main push for the exact release commit SHA.

Functional CI runs on four native platforms. Package validation checks all
32 feature subsets and the self-contained crate archive on Linux x86_64.
The release workflow reuses these successful results rather than repeating
the four-platform matrix.

Dependency security is checked again before deployment approval.
Missing, pending, failed or mismatched workflow results block publication.

A successful validation queues the **publish** job for prod reviewer approval.
After approval it rechecks the tag, version, protection rules and registry, verifies
the previous quality results and runs `cargo publish --dry-run --all-features --locked`.
Only the next step receives `CARGO_REGISTRY_TOKEN` and runs real `cargo publish`.
No other job or artifact receives the registry token. The workflow-wide concurrency
group serializes publication attempts, and duplicate versions are rejected again
after waiting for approval. crates.io also rejects immutable-version overwrites.

After successful publication, the same job creates a GitHub Release for the existing
`v0.1.0` tag using CHANGELOG.md, or associates/publishes an existing matching draft.
No tags, real crate publication or GitHub Releases were created during implementation.

## Verify and recover

Check the workflow result, https://crates.io/crates/streamforge-rs/0.1.0,
https://docs.rs/streamforge-rs/0.1.0/streamforge_rs/, and the matching GitHub Release.
In a fresh project, verify default, selected features and full installation:

```sh
cargo add streamforge-rs@0.1.0
cargo add streamforge-rs@0.1.0 --features torrent,ffmpeg
cargo add streamforge-rs@0.1.0 --features full
```

If crates.io publication succeeded but GitHub Release creation failed, **do not
republish**. The duplicate check intentionally blocks a repeat. Verify the published
crate and approved tag, then obtain explicit approval to create/associate only the
GitHub Release. Token errors, HTTP failures and missing environment protections must
be corrected through the normal owner process; never disable validation to retry.


## CI cache policy

Cargo dependency and compilation caches are isolated by platform, architecture,
toolchain and dependency configuration. Security tool binaries are cached by
their pinned versions. Advisory databases and registry credentials are not cached.

Caches improve execution speed but never replace required tests or security
checks. Only successful GitHub Actions results for the exact release commit
are accepted as release quality evidence.

### Exact workflow evidence

Release validation checks the exact commit SHA, workflow run ID, run attempt
and every required job. Missing platforms, incomplete responses and skipped
or unsuccessful jobs block publication.

Security validation explicitly checks the checked-out commit. Package
validation and publication share Cargo download caches without sharing
compiled target artifacts with the publishing job.
