# TypeScript releases

`@tailsurf/protocol` and `@tailsurf/client` have independent versions. Changesets records which packages change and the semantic version bump for each package.

## Propose a release

Add a changeset to any pull request that changes a published package:

```sh
cd typescript
pnpm changeset
```

Select each affected package. Choose patch, minor, or major. Write a short user-facing summary.

Changesets updates a dependent package when its `workspace:` range must change. Changes that do not affect a published package do not need a changeset.

## Publish

`publish-npm.yml` collects pending changesets into a pull request named `chore: release TypeScript SDK packages`. The pull request updates package versions and changelogs.

Merging the release pull request tests the packages, publishes every new version in dependency order, and pushes a tag per published version.

GitHub releases are reserved for the Rust `v*` releases that back `releases/latest` installer downloads. npm package history lives in the registry and each package changelog.

## Trust and recovery

Each npm package trusts `publish-npm.yml` in `s2-streamstore/tailsurf` with the `npm` GitHub environment. Trusted publishing uses GitHub OIDC and creates provenance. The repository stores no npm publishing token.

Published npm versions are immutable. Fix a bad release with a new version. Deprecate the bad version on npm when consumers should not select it.
