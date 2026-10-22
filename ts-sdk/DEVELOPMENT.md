<!--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.
 -->

# Developing the Airflow TypeScript SDK

Contributor and release-manager reference for `@apache-airflow/ts-sdk`. See
[`README.md`](README.md) for the user-facing package documentation.

## Building and testing

```bash
pnpm install
pnpm test
pnpm run typecheck
pnpm run build
pnpm run verify:package
```

The committed lockfile and `pnpm-workspace.yaml` define the dependency security
policy. Newly released dependency versions must age for 14 days before they
can enter the lockfile, transitive dependencies cannot use Git or arbitrary
tarball sources, and only explicitly approved dependencies can run lifecycle
build scripts. Review changes to both files together when updating dependencies.

`verify:package` creates the npm tarball, rejects files outside the published
runtime allowlist, installs it into a clean temporary project, and smoke-tests
every `exports` entry point and the `bin` executable. The required paths are
derived from `package.json`, so a new export subpath is covered automatically.

`tsconfig.build.json` turns off `sourceMap` and `declarationMap` that the base
`tsconfig.json` enables. The published tarball ships `dist` but not `src`, so
emitted maps would point at files the consumer never receives — the allowlist
rejects them rather than shipping dangling maps. Local `pnpm run typecheck`
still uses the base config, so editor tooling is unaffected.

Without a local pnpm install, [prek](https://prek.j178.dev) can compile the SDK
or verify the package with its own managed node + pnpm toolchain:

```bash
prek run compile-ts-sdk --all-files
prek run --hook-stage manual verify-ts-sdk-package --all-files
```

## Newsfragments

Do not add a newsfragment by default. Only a change users must read before
upgrading the SDK, such as a behaviour change, a removal, a new default or a
change that needs migration steps, adds a `significant` one to
`ts-sdk/newsfragments/`, named `<PR number>.significant.rst`. The release notes
are built from them. The full rules are in
[Newsfragments](../contributing-docs/18_contribution_workflow.rst#newsfragments)
in the Airflow contribution workflow, and apply to the SDK as they do to Airflow
core.

## API reference

The public API reference is generated from the TypeScript sources with
[TypeDoc](https://typedoc.org/) and published to
<https://airflow.apache.org/docs/ts-sdk/stable/>.

Build it locally (runs the pinned toolchain in a Node container, so no local
Node install is needed):

```bash
breeze build-docs --sdk-docs-only --sdk=typescript
```

The rendered site is staged at `generated/_build/docs/ts-sdk/stable/`, alongside
a `stable.txt` holding the version from `ts-sdk/package.json`. To iterate on the
docs directly instead, `npm ci && npm run build` inside `ts-sdk/docs/` writes to
`ts-sdk/docs/_build/html/`, and `npm start` rebuilds on change.

`typedoc.config.mjs` pins the theme's `basePath` to `/docs/ts-sdk/<version>`, so
the generated HTML expects to be served from that prefix and looks unstyled when
opened straight off disk. Override it for any local preview, `npm start`
included:

```bash
TS_SDK_DOCS_BASE_PATH=/ npm run build && npx serve _build/html
```

`npm run build` also strips the theme's Google Fonts tags and then fails if the
output still has root-relative asset URLs or remote font requests. `npm test`
covers those checks; `npm start` skips them, so run a full build before
publishing.

CI builds the reference on every change under `ts-sdk/src/` or `ts-sdk/docs/`,
so a broken docs build fails the PR rather than the release.

### Publishing the API docs

Publishing is a separate, deliberate step — a providers-only publish wave will
not refresh the SDK docs as a side effect. Trigger the *Publish Docs to S3*
workflow for the release ref:

```bash
gh workflow run "Publish Docs to S3" --repo apache/airflow --ref main \
  -f ref=<RELEASE_REF> \
  -f include-docs=ts-sdk \
  -f destination=live
```

Use `destination=staging` first and check
<https://airflow.staged.apache.org/docs/ts-sdk/stable/>, then publish to `live`
and confirm that <https://airflow.apache.org/docs/ts-sdk/stable/> resolves (allow
time for cache invalidation) and that `/docs/ts-sdk/` redirects to it.

## Publishing

Release management common to every language SDK (which branch to release from, how the cycle
follows Airflow core, and what a release candidate has to satisfy) lives in
[`dev/README_RELEASE_LANG_SDKS.md`](../dev/README_RELEASE_LANG_SDKS.md). Read it first. This
section covers only what is specific to publishing to npm.

The npm package is a convenience binary. A general-availability release also needs a signed
source package in `dist/dev`, a `[VOTE]` on `dev@airflow.apache.org`, and promotion of that
package to `dist/release` before the package is published to npm. The TypeScript SDK has no
source-packaging or signing tooling yet, and needs it before its first GA.

The manually dispatched `Release TypeScript SDK` workflow first builds, tests,
and hashes one package tarball without OIDC permissions. Its protected publish
job then either uses [npm's staged-publishing flow](https://docs.npmjs.com/staged-publishing/)
or publishes the formal release directly.

npm's registry supports only one trusted-publisher configuration per package,
so both release paths share a single configuration pinned to a single GitHub
environment:

```bash
npm trust github @apache-airflow/ts-sdk \
  --repo apache/airflow \
  --file ts-sdk-release.yml \
  --environment ts-sdk-npm-release \
  --allow-stage-publish \
  --allow-publish
```

Confirm it with `npm trust list @apache-airflow/ts-sdk`. A second `npm trust
github` for the same package is rejected, so replace an outdated configuration
with `npm trust revoke` first.

Because the registry cannot express "stage only" and "publish only" as separate
relationships, what separates the two paths is the GitHub environment gate
rather than an npm-side permission split. `.asf.yaml` declares
`ts-sdk-npm-release` with release managers as required reviewers, prevents
self-review, and restricts its deployment tags to `ts-sdk/*`. The "Protect
language SDK release tags" ruleset in `.asf.yaml` keeps those tags from being
updated or deleted by anyone but committers. The pinned `--environment` claim
means a workflow edit that drops the gate loses the ability to publish at all.

Create and push a `ts-sdk/<version>` tag whose version exactly matches
`package.json`, then dispatch the workflow on that same tag so npm provenance
names the source commit that produced the tarball. The tag must already exist
on `apache/airflow` before the dispatch below can reference it as `--ref`:

```bash
git tag ts-sdk/1.0.0 <commit-sha>
git push upstream ts-sdk/1.0.0
```

The commit you tag must be on `main` or on a core release branch (`vX-Y-test`
or `vX-Y-stable`); the workflow rejects anything else. Releasing from a release
branch is the normal path once a core minor has branched: cherry-pick the SDK
change there first, then tag that branch's commit.

To submit the package to npm's private staging area for review, run:

```bash
gh workflow run ts-sdk-release.yml --repo apache/airflow --ref ts-sdk/1.0.0 \
  -f release_type=staged \
  -f tag=ts-sdk/1.0.0 \
  -f npm_tag=latest
```

Both the staged and the formal path wait for approval before their publish job
starts: after the build job passes, the run shows "Waiting for review" on the
`ts-sdk-npm-release` environment. You cannot approve your own run. Ask another
release manager listed as a reviewer of that environment in `.asf.yaml` to
open the run, check that it is the dispatch you announced (tag, `release_type`
and `npm_tag`), and approve it with *Review deployments*.

The publish job calls `npm stage publish` only after the unprivileged build job
has uploaded a checksummed tarball. The version is not publicly installable
until a maintainer reviews and approves it with 2FA. The following commands
require npm 11.15 or later:

```bash
npm stage list @apache-airflow/ts-sdk
npm stage view <stage-id>
npm stage download <stage-id>
npm stage approve <stage-id>
```

The approval cannot run through the trusted-publisher workflow because npm
requires interactive proof of presence. Reject an unsuitable staged version
with `npm stage reject <stage-id>`. Do not run the formal workflow for a version
that is already staged; approve or reject that staged version instead.

To publish directly without npm's staging review, trigger the formal path:

```bash
gh workflow run ts-sdk-release.yml --repo apache/airflow --ref ts-sdk/1.0.0 \
  -f release_type=formal \
  -f tag=ts-sdk/1.0.0 \
  -f npm_tag=latest
```

Use `latest` for stable releases. A prerelease may only use the channel derived
from its own prerelease identifier (`1.0.0-beta2` → `beta`) or `next` —
`scripts/validate-release-inputs.mjs` rejects any other tag. The workflow also
rejects a dispatch that would move the selected npm dist-tag backward as of
when it runs. For a staged release, the dist-tag only actually moves later, at
`npm stage approve` time, which is not re-validated — approve staged versions
in the order they were requested so the dist-tag does not regress. Both
publication paths use short-lived npm OIDC credentials and automatically
publish provenance. After verifying the trusted-publisher setup, disable
token-based publishing and revoke obsolete npm automation tokens.

## Calling a release vote

Every release needs a `[VOTE]` on `dev@airflow.apache.org`. The vote is
formally on the signed source package in `dist/dev`; the npm package is the
convenience binary.

The release candidate is tagged `ts-sdk/<VERSION>-rc<N>` with `package.json`
set to the same `<VERSION>-rc<N>`, then published with the `formal` workflow
above using the `rc` dist-tag, so reviewers can install it with `npm install`.
Build the release notes first, so the tagged commit carries them.

### Building the release notes

Before tagging the first release candidate of a version, preview the notes
towncrier builds from the [newsfragments](#newsfragments) in
`ts-sdk/newsfragments/`:

```bash
uv run --project devel-common towncrier build --draft --version <VERSION> \
  --date <YYYY-MM-DD> --dir ts-sdk --config ts-sdk/newsfragments/config.toml
```

Then run the same command without `--draft`. It adds the version's notes to
`ts-sdk/RELEASE_NOTES.rst` and removes the newsfragments it used; commit both.
With no newsfragments, the notes for the version read "No significant changes."

Put the signed source package in the dist dev area as
`ts-sdk/<VERSION>-rc<N>/apache-airflow-ts-sdk-<VERSION>-src.tar.gz`, with its
`.asc` signature and `.sha512` checksum.

### Vote email template

```text
Subject: [VOTE] Release Apache Airflow TypeScript SDK <VERSION> based on <VERSION>-rc<N>

Hi,

I would like to call a vote to release Apache Airflow TypeScript SDK <VERSION>,
based on release candidate <VERSION>-rc<N>.

Changes since <the last release>: <a one-line description>

Release notes:
https://github.com/apache/airflow/blob/ts-sdk/<VERSION>-rc<N>/ts-sdk/RELEASE_NOTES.rst

The release candidate contains the following npm package:

- @apache-airflow/ts-sdk

Git information:

- Tag: ts-sdk/<VERSION>-rc<N>
- Commit: <full-commit-sha>
- https://github.com/apache/airflow/releases/tag/ts-sdk%2F<VERSION>-rc<N>

Source release, signatures and checksums:
https://dist.apache.org/repos/dist/dev/airflow/ts-sdk/<VERSION>-rc<N>/

Convenience binary (published on npm under the rc dist-tag):
https://www.npmjs.com/package/@apache-airflow/ts-sdk/v/<VERSION>-rc<N>

To try the release candidate in a project:

    npm install @apache-airflow/ts-sdk@<VERSION>-rc<N>

KEYS file (public keys used to sign the release):
https://downloads.apache.org/airflow/KEYS

Please review and vote. The vote will remain open for at least 72 hours, until <YYYY-MM-DD HH:MM UTC>, or until the necessary number of binding votes is reached.

[ ] +1 Release this package as Apache Airflow TypeScript SDK <VERSION>
[ ] +0 No opinion
[ ] -1 Do not release, because ...

Only votes from Airflow PMC members are binding, but everyone is welcome and encouraged to test the release and vote.

The verification process for PMC members and contributors can be found in:
https://github.com/apache/airflow/blob/main/dev/README_RELEASE_LANGUAGE_SDKS.md#verify-the-release-candidate-by-pmc-members
https://github.com/apache/airflow/blob/main/dev/README_RELEASE_LANGUAGE_SDKS.md#verify-the-release-candidate-by-contributors

For more details on ASF release verification, see: https://www.apache.org/info/verification.html

Best,
<your name>
```

Pre-send checklist:

* `npm view @apache-airflow/ts-sdk@<VERSION>-rc<N> version` prints
  `<VERSION>-rc<N>`.
* `Changes since <the last release>` and the vote deadline are filled in.
* `ts-sdk/RELEASE_NOTES.rst` at the tag has a section for `<VERSION>`.
* The RC commit passes the
  [commit check](../dev/README_RELEASE_LANGUAGE_SDKS.md#check-the-release-candidate-commit).
* Run `grep '<' email.txt` on the rendered email and confirm **no output** —
  any match means a template placeholder was left unfilled.

### After a successful vote

Follow [After a successful vote](../dev/README_RELEASE_LANGUAGE_SDKS.md#after-a-successful-vote)
in the shared release doc. Its "Publish the binaries" step for TypeScript is:

1. **Publish** the final tag to npm with the formal path on the `latest`
   dist-tag (or the prerelease channel, for a prerelease):

   ```bash
   gh workflow run ts-sdk-release.yml --repo apache/airflow --ref ts-sdk/<VERSION> \
     -f release_type=formal \
     -f tag=ts-sdk/<VERSION> \
     -f npm_tag=latest
   ```

   Approve the `ts-sdk-npm-release` deployment when the workflow asks for it.

2. **Remove** the `rc` dist-tag, which still points at the last candidate.
   This needs a maintainer's npm 2FA:

   ```bash
   npm dist-tag rm @apache-airflow/ts-sdk rc
   npm view @apache-airflow/ts-sdk dist-tags
   ```

### If the vote fails

Follow [If the vote fails](../dev/README_RELEASE_LANGUAGE_SDKS.md#if-the-vote-fails)
in the shared release doc. For TypeScript, also deprecate the candidate on
npm so nobody keeps using it:

```bash
npm deprecate @apache-airflow/ts-sdk@<VERSION>-rc<N> "Release vote failed; use a later release candidate"
```
