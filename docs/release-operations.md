# Rust and CLI release operations

The Rust SDK and CLI share one version. See [TypeScript releases](../typescript/RELEASING.md) for the independently versioned npm packages.

## Rust and CLI release flow

Release-plz opens or updates a Rust SDK and CLI release PR after relevant changes reach `main`. Pushes that only change `typescript/` do not run Release-plz. It derives the next workspace version from conventional commits and checks SDK API compatibility.

Merging the release PR publishes `tailsurf` first and then `tailsurf-cli`. Release-plz creates one `vX.Y.Z` tag. It sends a repository dispatch for the binary release. Repository dispatch always loads the release workflow from the default branch.

The workflow packages both crates with the committed lockfile and the seven-day cooldown. Only the publish step relaxes Cargo's age check so the CLI can use the newly published SDK.

Dist creates one GitHub release for the tag. It builds `tsf` for Apple Silicon and Intel macOS, ARM64 and x86-64 musl Linux, and x86-64 Windows.

The release contains versioned archives, shell and PowerShell installers, SHA-256 checksums, and GitHub artifact attestations. Older tags and assets remain available for rollback and CI pinning.

The installer routes on `tail.surf` redirect to the latest public GitHub release. Homebrew distribution is not configured.

Publishing uses crates.io trusted publishing. Both crates trust the `s2-streamstore/tailsurf` repository, the `publish-crates.yml` workflow, and the `crates-io` GitHub environment.

## Protocol and service upgrades

Public protocol changes start in this repository. Update the canonical files in `rust/fixtures` and both implementations in one pull request.

Additive response fields can ship in the service first when every released client ignores them. Compatible request changes, frame changes, and stricter validation require client releases before the service uses them.

The current protocol is pre-1.0. A breaking pre-1.0 release is a hard cutover. Its pull requests and release notes must say that old and new clients do not interoperate.

The TypeScript release workflow publishes `@tailsurf/protocol` before `@tailsurf/client` when both change. Publish the Rust SDK and CLI through the Rust release flow when they change.

For a compatible change, publish the required client versions first. Then update `tailsurf-web` to exact released versions and run its full check, cross-client test, and browser suite. Deploy the service only after those checks pass.

For a hard cutover, build and test the service against packed candidate SDK packages before publishing. Publish the SDK packages, update the exact service pins, and deploy immediately after the required checks pass. Minimize and announce the interval in which the published client and deployed service differ.

Keep the preceding service version deployable until the new clients and service have completed production probes. Roll the service back independently only when the public wire behavior remains compatible. A hard cutover rolls the clients and service forward or back together.

Release builds, macOS signing and notarization, hosting, and artifact attestations run on GitHub-hosted runners. The release workflow accepts only tags reachable from the default branch. It carries the validated commit SHA through every build and checks that the tag has not moved before hosting.

## Updates

Axoupdater is embedded in `tsf`. Direct installations use the dist installer receipt for explicit updates through `tsf update`.

`tsf update` and `tsf update --check` contact GitHub Releases. The installer receipt stays local.

After a successful service command against `https://tail.surf`, an installer-owned binary may check GitHub Releases and print a generic hint. The check runs only when stderr is a terminal. Successful checks run at most once per 24 hours. Failed checks retry after one hour. Each request times out after three seconds. Failures are ignored. The cache attempt happens before the request, so an unwritable cache disables the check. `CI`, `TSF_NO_UPDATE_CHECK`, and `DO_NOT_TRACK` disable automatic checks. The hint never installs an update.

The updater refuses installations it does not own. Cargo installations remain owned by Cargo. Other package-manager installations remain owned by their package manager.

## Platform trust

macOS executables use Developer ID signing with hardened runtime and Apple notarization. Apple must accept both signed macOS binaries before dist can publish the release.

Windows executables are unsigned. Linux and Windows artifacts rely on SHA-256 checksums and GitHub attestations.

## Rust and CLI release environments

Rust and CLI releases use two GitHub environments.

The `crates-io` environment identifies trusted-publisher jobs. Both crates.io trusted-publisher configurations name this environment exactly.

The `release` environment identifies binary build, signing, notarization, and hosting jobs.

Both environments accept deployments only from `main`. Both require approval from `shikhar`. Self-approval is allowed because the repository has one maintainer. Administrators cannot bypass approval.

## Repository release controls

Pull requests run the `Rust SDK and CLI (stable)`, `TypeScript SDK (Node and browser)`, `Rust SDK and CLI (MSRV 1.95)`, `Validate conventional PR title`, and `Plan Rust binary release` checks.

The default branch accepts only squash merges from pull requests. Review threads must be resolved. Force pushes and deletion are blocked.

Release tags matching `v*` cannot be rewritten or deleted.

GitHub Actions may use GitHub-owned actions and an explicit third-party repository allowlist. The allowlist includes the actions required by Release-plz and Changesets. Every action must use a full commit SHA. The default workflow token is read-only and cannot approve pull requests.

## Required Rust binary release secrets

Repository Actions secrets store these macOS signing credentials:

- `CODESIGN_CERTIFICATE`
- `CODESIGN_CERTIFICATE_PASSWORD`
- `CODESIGN_IDENTITY`

They also store these Apple notarization credentials:

- `APPLE_NOTARY_ISSUER_ID`
- `APPLE_NOTARY_KEY_ID`
- `APPLE_NOTARY_PRIVATE_KEY`

The reusable notarization workflow receives its three credentials through an explicit secret map. Release builds fail when any required signing or notarization credential is missing.

The environments store no duplicate secrets. Their approval rules gate the jobs that consume repository credentials.

## Validate Rust binaries without publishing

Send a repository dispatch with the `dry-run` payload:

```sh
printf '%s\n' '{"event_type":"release","client_payload":{"tag":"dry-run"}}' | gh api --method POST repos/s2-streamstore/tailsurf/dispatches --input -
```

The dry run requires `release` environment approval. It builds every platform and submits the macOS binaries to Apple. It does not host artifacts or announce a release.

After a release, wait until `tailsurf-cli` is visible in the crates.io index. Then run the install smoke against the deployed service:

```sh
TSF_ORIGIN=https://tail.surf python3 scripts/published-cli-smoke.py
```

To test a downloaded release archive, extract it and pass `--binary /path/to/tsf`. The smoke test creates a private stream, writes a record, verifies replay, and deletes the stream.
