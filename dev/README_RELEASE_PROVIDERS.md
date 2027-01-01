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
<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of contents**

- [Intro](#intro)
  - [What the provider distributions are](#what-the-provider-distributions-are)
  - [Decide when to release](#decide-when-to-release)
  - [Delegating release duties to a non-PMC committer](#delegating-release-duties-to-a-non-pmc-committer)
- [Prerequisites (first-time release managers)](#prerequisites-first-time-release-managers)
- [Collect ambiguities during the release (for a follow-up doc PR)](#collect-ambiguities-during-the-release-for-a-follow-up-doc-pr)
- [Special procedures (done very infrequently)](#special-procedures-done-very-infrequently)
  - [Bump min Airflow version for providers](#bump-min-airflow-version-for-providers)
  - [Move provider into remove state](#move-provider-into-remove-state)
- [Prepare Regular Provider distributions (RC)](#prepare-regular-provider-distributions-rc)
  - [Perform review of security issues that are marked for the release](#perform-review-of-security-issues-that-are-marked-for-the-release)
  - [Check PyPI history of new providers](#check-pypi-history-of-new-providers)
  - [Convert commits to changelog entries and bump provider versions](#convert-commits-to-changelog-entries-and-bump-provider-versions)
  - [Update versions of dependent providers to the next version](#update-versions-of-dependent-providers-to-the-next-version)
  - [Create a PR with the changes](#create-a-pr-with-the-changes)
  - [Apply incremental changes and merge the PR](#apply-incremental-changes-and-merge-the-pr)
  - [Releasing a deprecated provider](#releasing-a-deprecated-provider)
  - [(Optional) Apply template updates](#optional-apply-template-updates)
  - [Build Provider distributions for SVN apache upload](#build-provider-distributions-for-svn-apache-upload)
  - [Build and sign the source and convenience packages](#build-and-sign-the-source-and-convenience-packages)
  - [Commit the source packages to Apache SVN repo](#commit-the-source-packages-to-apache-svn-repo)
  - [Publish the Regular distributions to PyPI (release candidates)](#publish-the-regular-distributions-to-pypi-release-candidates)
  - [Push the RC tags](#push-the-rc-tags)
  - [Re-cut a candidate before the vote email is sent](#re-cut-a-candidate-before-the-vote-email-is-sent)
  - [Prepare documentation in Staging](#prepare-documentation-in-staging)
  - [Prepare issue in GitHub to keep status of testing](#prepare-issue-in-github-to-keep-status-of-testing)
  - [Prepare voting email for Providers release candidate](#prepare-voting-email-for-providers-release-candidate)
- [Release verification](#release-verification)
  - [Verify the release candidate by PMC members](#verify-the-release-candidate-by-pmc-members)
  - [Verify the release candidate by Contributors](#verify-the-release-candidate-by-contributors)
- [Publish release](#publish-release)
  - [Summarize the voting for the Apache Airflow release](#summarize-the-voting-for-the-apache-airflow-release)
  - [Publish release to SVN](#publish-release-to-svn)
  - [Publish the packages to PyPI](#publish-the-packages-to-pypi)
  - [Add the final release tag in git](#add-the-final-release-tag-in-git)
  - [Update airflow-site index for new providers](#update-airflow-site-index-for-new-providers)
  - [Publish documentation](#publish-documentation)
  - [Update providers metadata](#update-providers-metadata)
  - [Notify developers of release](#notify-developers-of-release)
  - [Close the testing status issue](#close-the-testing-status-issue)
  - [Send announcements about security issues fixed in the release](#send-announcements-about-security-issues-fixed-in-the-release)
  - [Add the security issues to the Airflow website](#add-the-security-issues-to-the-airflow-website)
  - [Announce about the release in social media](#announce-about-the-release-in-social-media)
  - [Add release data to Apache Committee Report Helper](#add-release-data-to-apache-committee-report-helper)
  - [Remove Provider distributions scheduled for removal](#remove-provider-distributions-scheduled-for-removal)
- [Misc / Post release Helpers](#misc--post-release-helpers)
  - [Clean up dist/dev](#clean-up-distdev)
  - [Fixing released documentation](#fixing-released-documentation)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

------------------------------------------------------------------------------------------------------------

# Intro

## What the provider distributions are

The Provider distributions are separate packages (one package per provider) that implement
integrations with external services for Airflow in the form of installable Python packages.

The Release Manager prepares packages separately from the main Airflow Release, using
`breeze` commands and accompanying scripts. This document provides an overview of the command line tools
needed to prepare the packages.

NOTE!! When you have problems with any of those commands that run inside `breeze` docker image, you
can run the command with `--debug` flag that will drop you in the shell inside the image and will
print the command that you should run.

## Decide when to release

You can release Provider distributions separately from the main Airflow on an ad-hoc basis, whenever we find that
a given provider needs to be released due to new features or due to bug fixes.  You can release each provider
package separately, but due to voting and release overhead we try to group releases of Provider
distributions together.

## Delegating release duties to a non-PMC committer

Per the [ASF release policy](http://www.apache.org/legal/release-policy.html), the Release Manager
does not need to be a PMC member, and there is no requirement that only a PMC member may call a
release vote. The policy's own wording: *"If the Release Manager is not a member of the PMC, they
will need to ask a PMC member to do the actual release publication"* — i.e. the one hard boundary
is write access to the `dist/release` SVN area and the binding vote itself; everything else can be
run by any committer.

This means a non-PMC committer (the **Delegate** below) can run most of the provider release
process end to end, with a PMC member only stepping in for the parts ASF policy reserves to the
PMC. Split of duties:

| Step | Owner | Notes |
|---|---|---|
| [Convert commits to changelog entries and bump provider versions](#convert-commits-to-changelog-entries-and-bump-provider-versions) | Delegate | Normal PR review/merge process, no PMC involvement needed. |
| [Build](#build-provider-distributions-for-svn-apache-upload) + [sign](#build-and-sign-the-source-and-convenience-packages) + [commit to `dist/dev`](#commit-the-source-packages-to-apache-svn-repo) + [publish RC to PyPI](#publish-the-regular-distributions-to-pypi-release-candidates) | PMC | Kept as **one contiguous PMC block**: per [ASF release policy](https://www.apache.org/legal/release-policy.html#owned-controlled-hardware), a PMC member signing a release should build it themselves from source rather than sign artifacts someone else built, so they know what they're actually signing. The PMC member builds, signs with their own key (already in the project's `KEYS` file), commits packages + signatures to `dist/dev`, and uploads the RC to the `apache-airflow-providers-*` PyPI namespace under the PMC's trusted publishing identity. The PMC then hands `files/packages.txt` (the PyPI URLs) back to the Delegate for the vote email. |
| [Push the RC tags](#push-the-rc-tags) | Delegate | Plain git tag push, no elevated access needed. |
| [Prepare documentation in Staging](#prepare-documentation-in-staging) | Delegate | |
| [Prepare issue in GitHub to keep status of testing](#prepare-issue-in-github-to-keep-status-of-testing) | Delegate | Delegate also tracks the issue, the vote thread, and related PRs throughout the release. |
| [Prepare voting email for Providers release candidate](#prepare-voting-email-for-providers-release-candidate) | Delegate | Delegate may send the `[VOTE]` email, but must **not** claim a personal binding `+1` (see note in that section) — only PMC votes are binding. |
| Casting the deciding vote(s) | PMC | At least 3 binding `+1` votes from PMC members are required for the release to pass; this cannot be delegated. |
| [Summarize the voting for the Apache Airflow release](#summarize-the-voting-for-the-apache-airflow-release) (`[RESULT][VOTE]`) | Delegate | Only after at least 3 binding PMC `+1` votes are already visible in the thread — the Delegate is reporting a result the PMC already reached, not deciding it. |
| [Publish release to SVN](#publish-release-to-svn) (`dist/release`) | PMC | Per [ASF Infra policy](https://infra.apache.org/release-publishing), `dist/release` write access is PMC-only by default (a project can request Infra to open it to all committers, but Airflow has not done so). |
| [Publish the packages to PyPI](#publish-the-packages-to-pypi) (final) | PMC | |
| [Add the final release tag in git](#add-the-final-release-tag-in-git) | Either | Not privileged; whoever is running that phase of the process does it. |
| [Publish documentation](#publish-documentation) (live) | Delegate | |
| [Update providers metadata](#update-providers-metadata) | Delegate | |
| [Notify developers of release](#notify-developers-of-release) | PMC | Official project communications made under the PMC's authority. |
| [Close the testing status issue](#close-the-testing-status-issue) | Delegate | |
| Security announcements, social media, committee report | PMC | Official project communications made under the PMC's authority. |

The PMC continues to oversee the overall process regardless of how many steps are delegated, and
remains the party accountable for the release under ASF policy.

> [!NOTE]
> Delegation is also a runway toward PMC membership. The first time a committer takes on the
> Delegate role, the overseeing PMC member is encouraged to walk them through the reserved block
> live — sharing their screen (or pairing) through the build → sign → `dist/dev` → PyPI-RC steps so the
> Delegate sees exactly how it is done. The aim is simply that these steps are familiar rather than
> a surprise if and when the Delegate later becomes a PMC member and runs them for real.

# Prerequisites (first-time release managers)

Two steps of the release depend on access that you must request. Request both **before** you start your first
release. They only need to be done once for new release managers, but may take some time.

* **PyPI: membership of the `apache-airflow` organization.** The
  [RC upload](#publish-the-regular-distributions-to-pypi-release-candidates) and the
  [final upload](#publish-the-packages-to-pypi) steps push to the `apache-airflow-providers-*` PyPi projects.
  Ask a PMC member who is an owner of the Apache Airflow PyPI organization to invite your account. Then
  accept the invitation. Confirm it worked by opening [your PyPI projects](https://pypi.org/manage/projects/)
  and you should see many Airflow related projects (170+ at the time of writing).

* **GitHub: the docs-publishing allowlist.** The
  [`publish-docs-to-s3.yml`](../.github/workflows/publish-docs-to-s3.yml) workflow gates its
  `build-info` job on `github.event.sender.login`, and every other job depends on `build-info`. If
  your GitHub handle is not in that list, dispatching the workflow (as
  [Prepare documentation in Staging](#prepare-documentation-in-staging) does) reports **no error at
  all**. The run is created and every job is silently skipped, which is easy to mistake for a
  successful publish. Add your handle with a one-line PR to that file and merge it to main. Example:
  [#71848](https://github.com/apache/airflow/pull/71848).

# Collect ambiguities during the release (for a follow-up doc PR)

These instructions are imperfect. Every release uncovers at least one command
that has drifted, one step that is under-documented, or one automation that
silently did the wrong thing. As you run through this document, jot down any
such observations in a scratch file kept **outside** the repo (anywhere that
is not tracked by git — a note in your home directory, a scratchpad, a
gist). Once the release has landed, turn those notes into a follow-up PR
against this document.

Keeping the scratch file out of the repo avoids accidentally committing
release-manager notes along with the release-prep PR, and makes it obvious
that the notes are input to the next doc PR rather than something to keep
around long-term.

# Special procedures (done very infrequently)

> [!NOTE]
> Those processes are done very infrequently, when there is time to bump minimum versions of providers
> or when you remove a provider. Usually you should just skip this section and go straight to
> Prepare Regular providers RC.

## Bump min Airflow version for providers

> [!NOTE]
> This should only happen when it is time to bump the minimum version of providers as agreed in
> [related provider policy](../PROVIDERS.rst#upgrading-minimum-supported-version-of-airflow)

1. Update `PROVIDERS_COMPATIBILITY_TESTS_MATRIX` in `src/airflow_breeze/global_constants.py` to remove
the versions of Airflow that are not applicable anymore.

2. Check if Breeze unit tests in `dev/breeze/tests/test_packages.py` need adjustments. This is done by simply
searching and replacing old version occurrences with newer one. For example 2.10.0 to 2.11.0

3. Update minimum airflow version for all packages, you should modify `MIN_AIRFLOW_VERSION`
in `src/airflow_breeze/utils/packages.py` and run the `breeze release-management prepare-provider-documentation --only-min-version-update`
This will only update the min version in  the `__init__.py` files and package documentation without bumping the provider versions.

4. Remove `AIRFLOW_V_X_Y_PLUS` in all tests (review and update skipif and other conditional
   behavior and test_compat.py, where X is the TARGET version we change to. For example
   when we update min Airflow version to 3.0.0, we should remove all references to AIRFLOW_V_3_0_PLUS
   simply because "everything" in our tests is already 3.0.0+ and there is no need to exclude or
   modify tests for earlier versions of Airflow.

Note: Sometimes we are releasing a subset of providers and would not want to add the
list of these providers to every breeze command we run, specifically:
`prepare-provider-distributions`, `build-docs` , `publish-docs`, and, `add-back-references`. In this
case, we can instead export an environment variable: `DISTRIBUTIONS_LIST`, and it will work for every breeze
command involved in the release process. The value can also be passed as the `--distributions-list` argument.
Follow the steps below to set the environment variable:

```shell script
 export DISTRIBUTIONS_LIST="PACKAGE1 PACKAGE2"
```

```shell script
branch="update-min-airflow-version"
git checkout -b "${branch}"
breeze release-management prepare-provider-documentation --only-min-version-update
git add .
git commit -m "Bump minimum Airflow version in providers to Airflow 3.0.0"
git push --set-upstream origin "${branch}"
```

Note: that this command will only bump the min airflow versions for those providers that do not have it set to
a higher version. You do not have to skip specific providers - run it for all providers it will
handle everything automatically.

Note: this step is **not** part of the release cycle. It should be done independently
when the time to update min airflow version has come.

## Move provider into remove state

> [!NOTE]
> This is only needed in case some providers have been removed since last release wave.

The removed state needs to be in a release wave before you actually plan to remove the source code for the provider.
Set provider with ``removed state`` -> ``release provider`` -> ``remove source code of the provider``.
When setting the provider in removed state you need also to clarify in the change log that there will be
no more releases for this provider.

To set provider as removed do the following:

1. In provider yaml change state from to `ready` to `removed`
2. Place entry in changelog.txt that notify users about provider being removed.
3. Update test_get_removed_providers in `/dev/breeze/tests/test_packages.py` by adding the provider to the list

# Prepare Regular Provider distributions (RC)

This is the process that happens regularly (every 2 weeks).

## Perform review of security issues that are marked for the release

We are keeping track of security issues in the [Security Issues](https://github.com/airflow-s/airflow-s/issues)
repository currently. As a release manager, you should have access to the repository.
Please review and ensure that all security issues marked for the release have been
addressed and resolved. Ping security team (comment in the issues) if anything missing or
the issue does not seem to be addressed.

Additionally, the [dependabot alerts](https://github.com/apache/airflow/security/dependabot) and
code [scanning alerts](https://github.com/apache/airflow/security/code-scanning) should be reviewed
and security team should be pinged to review and resolve them.

## Check PyPI history of new providers

Do this before starting the wave, for every provider in it that has never been released to PyPI.
Note these providers down: each one also needs an entry in the airflow-site docs index when the wave
is published (see [Update airflow-site index for new providers](#update-airflow-site-index-for-new-providers)).

PyPI never allows a filename to be reused, even after the file, its release or its whole project was
deleted. If an earlier, deleted incarnation of `apache-airflow-providers-<PROVIDER>` uploaded a version,
the upload of that version fails at the final release step, after the vote has passed:

```
400 This filename was previously used by a file that has since been deleted. Use a different version.
```

The provider then has to be excluded from the wave and go through another RC. The PyPI project page, its
JSON API and the project's "Security history" do not show files of a deleted incarnation. The public
PyPI dataset in BigQuery does:

```shell script
bq query --use_legacy_sql=false \
  "SELECT version, filename, upload_time
   FROM \`bigquery-public-data.pypi.distribution_metadata\`
   WHERE name = 'apache-airflow-providers-<PROVIDER>'
   ORDER BY upload_time"
```

Compare the result with the versions PyPI currently lists:

```shell script
curl -s https://pypi.org/pypi/apache-airflow-providers-<PROVIDER>/json \
  | python3 -c "import json, sys; print(*json.load(sys.stdin)['releases'], sep='\\n')"
```

A version that the query returns but PyPI does not list was deleted, and its filenames can never be
used again. Release candidates of this community, such as `0.1.0rc1`, are listed by both and are not a
problem.

A single query like this processes about 2 GB, which is well within the free tier of 1 TiB of queries
per month, so it costs nothing. You can check the size first by adding `--dry_run`. The query needs a
Google Cloud account; the free [BigQuery sandbox](https://cloud.google.com/bigquery/docs/sandbox) is
enough. If you do not have a Google Cloud account or do not know how to use BigQuery, ask another
release manager who does to run the query for you.

If deleted versions exist, choose the first version of the provider from the highest deleted version,
ignoring any pre-release suffix such as `rc1` or `a1`:

* If the highest deleted version is `0.X.Y`, release the next minor version, `0.(X+1).0`. For example,
  if `0.1.0` and `0.1.1` were deleted, the first version is `0.2.0`.
* If the highest deleted version is `1.X.Y` or higher, release the next major version. For example,
  if `1.0.1` was deleted, the first version is `2.0.0`.

Set that version in the provider's `provider.yaml`, and add a warning at the top of its changelog so
that users do not mistake the deleted versions for releases of this community:

```rst
.. warning::

  Versions ``<DELETED VERSIONS>`` of ``apache-airflow-providers-<PROVIDER>`` were uploaded to PyPI by
  an earlier project with the same name and were later deleted. They were not released by
  the Apache Airflow community. Rely only on the versions listed in this changelog, starting with
  ``<FIRST VERSION>``.
```

## Convert commits to changelog entries and bump provider versions

First thing that release manager has to do is to convert commits for each provider into changelog entries
and update version of the provider to a target version - depending on type of changes implemented in the
providers.

One option for doing this is the **`prepare-providers-documentation` skill** loaded by an
agentic coding framework (e.g. Claude Code or OpenAI Codex CLI), which replaces the manual
commit-by-commit classification step of `breeze release-management
prepare-provider-documentation` with AI-driven classification. The skill inspects every PR (using
sub-agents per PR for thorough analysis), pays special attention to potentially breaking changes by
reading the actual diff (not just the commit message or PR labels), scopes multi-provider PRs to the
slice that touched the current provider, and asks the release manager only when genuinely uncertain.

> [!WARNING]
> The skill is an **optional** aid, not a required or default part of the release process. The
> interactive `breeze release-management prepare-provider-documentation` command (see
> [Falling back to interactive breeze](#falling-back-to-interactive-breeze)) remains the baseline,
> and release managers who do not use AI tooling should use that command directly — this skill is
> not for them. If you do use the skill, keep the following in mind:
>
> * **You must verify its output.** The version bumps and changelog entries it produces are
>   generated by an LLM and are **not authoritative** — the release manager is responsible for
>   reviewing every generated entry (especially breaking-change classification and version bumps)
>   before merging the release PR. Treat the skill's output as a first draft to be checked, not a
>   final answer.
> * **It runs for a long time and consumes a lot of tokens.** Classifying a full release wave with
>   per-PR sub-agents can take a while and burn through a large amount of model tokens. Because of
>   that, it is hard to recommend without a high-capacity plan (e.g. Claude Max, or an equivalent
>   GitHub Copilot / OpenAI tier). On a metered or low-quota plan the cost may be significant and
>   the run may not complete.

**Prerequisites:** running this skill requires an agentic coding environment with the
[GitHub MCP server](https://github.com/github/github-mcp-server) configured — the skill reads PR
diffs, lists commits, and (with maintainer confirmation) edits files via these tools. Two well-known
options:

* [Claude Code](https://docs.claude.com/en/docs/claude-code) — install via npm
  (`npm install -g @anthropic-ai/claude-code`) or follow the
  [setup guide](https://docs.claude.com/en/docs/claude-code/setup) for authentication and IDE
  integration. Configure GitHub MCP per the [MCP docs](https://docs.claude.com/en/docs/claude-code/mcp).
* [OpenAI Codex CLI](https://github.com/openai/codex) — install via npm
  (`npm install -g @openai/codex`), authenticate with your OpenAI key, and add the GitHub MCP server
  to its config (see the OpenAI Codex CLI README for MCP wiring).

Other MCP-compatible agentic clients should work as long as the GitHub MCP server is wired up and
the framework loads `SKILL.md` files from the `.claude/skills/` discovery path.

The skill source of truth lives in [`.agents/skills/prepare-providers-documentation/SKILL.md`](../.agents/skills/prepare-providers-documentation/SKILL.md).
Agents that look in `.claude/skills/` find it through the symlink
`.claude/skills/prepare-providers-documentation`, which is part of the repository, so a fresh clone
needs no setup.

Before invoking the skill, set the environment variable ``RELEASE_DATE`` to the date of the release,
usually current or next day - depending on when you plan to start the release. This can be updated
later, when you rebase the PR with the latest main before merging it.

```shell script
export RELEASE_DATE=$(date "+%Y-%m-%d")
```

Once the release-prep PR is merged, this date names the wave: the `providers/${RELEASE_DATE}` tag,
the SVN folder, the source tarball and the vote email all use it. Every later step must use the same
value, even when you run it on a later day.

The RELEASE_DATE can also optionally have `_01`, `_02` suffixes appended to it to indicate that the release
is the first, second or third release candidate for the provider that day. It's unlikely to happen that
we have several release candidates for the same provider in a single day, but this makes it possible to
release multiple providers in a single day.

Note that versions of the provider will be updated in two places (the skill does it automatically):

* **provider.yaml** - where there is a list of all versions of providers (the first one is the latest)
* **changelog.rst** - where changelogs are sorted according to provider version and group changes in
  the right sections

In your agent session (Claude Code, OpenAI Codex CLI, etc.), invoke the skill:

```text
/prepare-providers-documentation
```

The skill will ask for `RELEASE_DATE`, base branch, optional provider subset, and include-flags
(`--include-not-ready-providers`, `--include-removed-providers`), then walk through five phases:
discovery, per-provider commit listing, classification with sub-agents, confirmation of any
uncertain or major-bump cases with you, and application via direct edits to `provider.yaml` plus
`changelog.rst`. Auto-generated build files (`__init__.py`, `README.rst`, `pyproject.toml`,
`conf.py`, `get_provider_info.py`, `index.rst`) are still regenerated by breeze under the hood
(`breeze release-management prepare-provider-documentation --reapply-templates-only`) so the skill
stays consistent with the existing tooling.

The skill also runs the [Update versions of dependent providers to the next
version](#update-versions-of-dependent-providers-to-the-next-version) step for you, so you do not
need to run that command separately when using the skill.

If you set ``DISTRIBUTIONS_LIST``, the skill scopes itself to that subset automatically.

The skill (and the underlying breeze tooling) determines the new version of provider as follows:

* increased patch-level for bugfix-only and doc-only changes
* increased minor version if new features are added or the minimum Airflow version is bumped
* increased major version if breaking changes are added

### Falling back to interactive breeze

If the skill is unavailable (e.g. you're not running an agentic coding framework), or if the per-provider commit
count is very large and the AI confidence is low across the board, you can still run the original
interactive breeze command and classify each change by hand:

```shell script
breeze release-management prepare-provider-documentation
```

Or for a subset:

```shell script
breeze release-management prepare-provider-documentation [packages]
```

In case you want to also release a pre-installed provider that is in ``not-ready`` state (i.e. when
you want to release it before you switch their state to ``ready``), pass
``--include-not-ready-providers``.

### Dropping a prepared provider back to doc-only (no PyPI artifact)

Two different outcomes are both called "doc-only", and the difference decides whether the provider
gets a PyPI release at all:

| | What it means | PyPI artifact |
|---|---|---|
| A `doc-only` entry in the changelog | The provider *is* released; one of the entries in the release happens to be documentation | **Yes** |
| The `.latest-doc-only-change.txt` marker | The provider is *not* released at all; only its documentation is republished | **No** |

The second case comes up when a provider was already prepared with, say, a `Misc` entry, and review
then concludes the change is internal or documentation only, so there is nothing for users to install.
Changing the changelog entry is not enough — the version bump and the changelog stay prepared, and the
provider would still be built and uploaded. Drop the provider back to doc-only with:

```shell script
breeze release-management prepare-provider-documentation --mark-doc-only PROVIDER [MORE PROVIDERS]
```

This restores the provider's `provider.yaml` and `changelog.rst` to their released state, then writes
`providers/PROVIDER/docs/.latest-doc-only-change.txt`. No version bump, no changelog section, no
distribution. It needs an explicit list of providers — it takes them out of the release, so it will
not default to every provider.

Commit the marker file afterwards. It is the only artifact of the whole sequence, and it must be
committed or the next release will prepare the provider again:

```shell script
git add providers/PROVIDER/docs/.latest-doc-only-change.txt
```

Doing it by hand is the same three steps: restore those two files, re-run
`prepare-provider-documentation PROVIDER`, and answer **`N`** to
`Does the provider: PROVIDER have any changes apart from 'doc-only'?`. Note that the interactive
prompt is not reachable during `--incremental-update`, which answers every question with "yes" —
that is what `--mark-doc-only` is for.

The marker holds the full commit hash of the latest change that was declared doc-only. On the next
release, the tooling counts commits since that hash rather than since the last release tag, so:

* if nothing landed since the marker, the provider is skipped with
  `The provider has doc-only changes since the last release. Skipping`;
* if something did land, only the commits after the marker are classified, so the changes already
  declared doc-only are not offered for classification a second time.

> [!NOTE]
> The same applies when using the `prepare-providers-documentation` skill — it classifies commits,
> but the decision that a prepared provider should not be released at all is still made by the
> release manager, and is still recorded by this marker file.

## Update versions of dependent providers to the next version

Sometimes when contributors want to use next version of a dependent provider, instead of
doing it immediately in the code they can add a comment ``# use next version``
to the line of ``pyproject.toml`` file of the provider that refers to the provider, which next version
should be used. This comment will be picked up by the``update-providers-next-version`` command and the
version of the dependent provider will be updated to the next version and comment will be
removed. Pins of a provider whose current version already has a final release tag are left untouched,
because the "next version" of that provider is then a future release. When only release candidate
tags exist the pin is still updated with a warning: revert that update if the provider is in vote
rather than re-cut in this release.

```shell script
breeze release-management update-providers-next-version
```

> [!NOTE]
> The `prepare-providers-documentation` skill runs this command automatically as part of its
> flow, so you only need to run it by hand when you prepared the documentation with the
> interactive breeze command instead of the skill. Run it regardless of whether you think any
> provider uses the `# use next version` comment — the command is a no-op when none do.

The command only acts on lines the PR author marked. It does not notice when a PR starts importing
something from another provider (most often `common.compat`) without raising the minimum version
pin. That holds even for a provider that is **not** in this wave: its next release ships with the
old floor, and users who already have that older dependent provider installed get an `ImportError`.
For every new import from another provider in the wave's PRs, find the first release that shipped
the symbol and make sure the pin is at least that version:

```shell script
# The commit that introduced the symbol, then the first provider release tag that contains it
git log --reverse --format=%h -S "<symbol>" -- providers/common/compat/src | head -1
git tag --contains <commit> "providers-common-compat/*" --sort=v:refname | grep -v rc | head -1
```

In the 2026-10-14 wave, `openai` imported `get_async_extra_dejson` but still pinned
`common.compat` below 1.21.0, the first release that has it.

## Create a PR with the changes

Make sure to set labels: `allow provider dependency bump` and `skip common compat check` to the PR,
so that the PR is not blocked by selective checks.

CI reads the labels from the event that started the run, and adding a label does not start a new
run. `gh pr create --label` adds the labels a moment after the PR is opened, so the first run sees
none of them (`PR_LABELS: []` in the job log) and selective checks fail, for example with
`common_compat_changed_without_next_version`. Re-running the failed jobs replays the same event and
fails the same way. Open the PR as a draft and mark it ready once the labels are set. The
`ready_for_review` event starts a run that sees them. `gh` does not accept `--draft` together
with `--web`, so pick "Create draft pull request" in the browser:

```shell script
gh pr create \
  --title "Prepare providers release ${RELEASE_DATE}" \
  --label "allow provider dependency bump" \
  --label "skip common compat check" \
  --body "Prepare providers release ${RELEASE_DATE}" \
  --web
# After creating the draft in the browser and checking that both labels are set:
gh pr ready
```

If CI already ran without the labels, close and reopen the PR to start a run that sees them.

## Apply incremental changes and merge the PR

When those changes are generated, you should commit the changes, create a PR and get it reviewed.
This usually takes some time, so before merging you need to rebase it to latest main and see if there
are no new, incremental updates (one or two merged commits in the meantime). If there are - you still
have a chance to incorporate them via the **incremental update** flow.

> [!IMPORTANT]
> Whenever an incremental update bumps a provider's version, the [Update versions of dependent
> providers to the next version](#update-versions-of-dependent-providers-to-the-next-version) step
> must be applied **again** on the rebased branch — regardless of whether you prepared the docs with
> the skill or the interactive breeze command. The skill re-runs it automatically; with the
> interactive `--incremental-update` flow you must run the command yourself.

The recommended way is to invoke the same `prepare-providers-documentation` skill — it has a dedicated
**Incremental Update** section that detects which commits on the rebased branch are not yet referenced
in the existing `changelog.rst`, classifies only those new commits with the same per-PR sub-agent
analysis used in the initial run, and escalates the version bump in `provider.yaml` if (and only if) a
new commit changes the most-impactful classification:

```text
/prepare-providers-documentation
```

When invoked on a release-PR branch that already has classified entries in the changelogs, the skill
recognizes the incremental scenario and walks through:

1. Refreshing the apache remote and regenerating templates.
2. Detecting new commits per provider by comparing PR numbers to the existing changelog.
3. Classifying only the new commits (with breaking-change scrutiny on the diff).
4. Confirming any version-bump escalation with you explicitly before applying.
5. Inserting the new entries under the correct sections of the existing latest-version block.
6. Validating that no leftover `Please review` markers remain.
7. Re-running [Update versions of dependent providers to the next
   version](#update-versions-of-dependent-providers-to-the-next-version) when an incremental
   bump raised a provider's version.

If you set ``DISTRIBUTIONS_LIST`` the incremental flow honors that scope automatically.

Once the new entries are applied, commit the changes and update the PR. You need to apply the
following labels to the PR (if they aren't already set from the original PR):

* `skip common compat check`
* `allow provider dependency bump`

The rebase before merging is also the point to check the wave in the other direction. The incremental
flow looks for commits that are *missing* from the release; it does not look for providers that are in
the release but should no longer be there. If review concluded that a prepared provider's only changes
are internal or documentation, that provider still carries its version bump and changelog section, and
it would still be built and uploaded. Drop it back with [Dropping a prepared provider back to
doc-only](#dropping-a-prepared-provider-back-to-doc-only-no-pypi-artifact) before merging, so the
decision made in review is actually reflected in what gets released.

Once approved, merge it - be careful to do it quickly so that no new PRs are merged for
providers in the meantime; if they are, you'd miss them in the changelog.

### Falling back to interactive breeze (incremental)

If the skill is unavailable, the original incremental breeze command is still supported:

```shell script
breeze release-management prepare-provider-documentation --incremental-update
```

In case you prepare provider documentation for just a few selected providers, you can run:

```shell script
breeze release-management prepare-provider-documentation --incremental-update [packages]
```

Once you do it, the diff will be generated so you will see if there are any new changes added to
changelogs. If there are, you need to add them to PR and classify the changes manually:

* move the changes to the right sections in changelog
* remove the "Please review" comments generated by the incremental update process
* if needed adjust version of provider - in changelog and provider.yaml, in case the new
  change changes classification of the upgrade (patchlevel/minor/major)
* if a version was bumped, re-run [Update versions of dependent providers to the next
  version](#update-versions-of-dependent-providers-to-the-next-version) (the interactive
  `--incremental-update` command does not do it for you)

In case you want to also release a pre-installed provider that is in ``not-ready`` state (i.e. when
you want to release it before you switch their state to ``ready``), you need to pass
``--include-not-ready-providers`` flag to the command above.

> [!NOTE]
> In case you prepare provider's documentation in a branch different than main, you need to manually
> specify the base branch via `--base-branch` parameter.
> For example if you try to build a `cncf.kubernetes` provider that is build from `provider-cncf-kubernetes/v4-4`
> branch should be prepared like this:


```shell script
breeze release-management prepare-provider-documentation --include-removed-providers \
 --base-branch provider-cncf-kubernetes/v4-4 cncf.kubernetes
```

## Releasing a deprecated provider

The providers in `deprecated-providers/` only keep old import paths working, so an ordinary wave leaves them
out: `all-providers`, a glob such as `apache-airflow-providers-*` and a command without a list of providers
do not include them. To release one, name it in every command that takes a list of providers, or add it to
`DISTRIBUTIONS_LIST`. The commands then handle it like any other provider. When the wave has all the other
providers too, run a command once for them and once for the deprecated provider, for example:

```shell script
breeze release-management prepare-provider-distributions --include-removed-providers \
  --distribution-format both --version-suffix ""
breeze release-management prepare-provider-distributions --distribution-format both --version-suffix "" oracle
```

`publish-providers-to-pypi.yml` builds the deprecated providers of a wave in a separate job and publishes
them together with the others.

## (Optional) Apply template updates

This step should only be executed if we want to change template files for the providers, i.e. change
security information, commit/index/README content that is automatically generated.

Regenerate the documentation templates by running the command with
`--reapply-templates` flag to the command above. This refreshes the content of:

* `__init__.py` in provider's package
* Provider Commits
* Provider index for the documentation
* Provider README file used when publishing package in PyPI

```shell script
breeze release-management prepare-provider-documentation --include-removed-providers --reapply-templates-only
```

## Build Provider distributions for SVN apache upload

> [!NOTE]
> Under the [delegated process](#delegating-release-duties-to-a-non-pmc-committer) this build step
> begins the **PMC block**, together with signing, the `dist/dev` commit, and the PyPI RC upload.
> Per [ASF release policy](https://www.apache.org/legal/release-policy.html#owned-controlled-hardware),
> a PMC member should build the release themselves before signing it, rather than sign artifacts
> built by someone else — otherwise they don't actually know what they're signing. So the PMC member
> who signs also runs the build below, instead of the Delegate handing over pre-built artifacts.

Those packages might get promoted  to "final" packages by just renaming the files, so internally they
should keep the final version number without the rc suffix, even if they are rc1/rc2/... candidates.

They also need to be signed and have checksum files. You can generate the checksum/signature files by running
the "dev/sign.sh" script (assuming you have the right PGP key set-up for signing). The script
generates corresponding .asc and .sha512 files for each file to sign.
note: sign script uses `libassuan` and `gnupg` if you don't have them installed run:

MacOS:

```shell script
brew install libassuan
brew install gnupg
```

Linux (Debian/Ubuntu):

```shell script
sudo apt-get install libassuan-dev gnupg
```

### Verify your GPG signing key is ready

Before you spend 10+ minutes building artifacts only to discover that signing
fails, run these checks once:

```shell script
# 1. The apache.org key has a secret signing subkey available locally.
gpg --list-secret-keys apache.org

# 2. Signing actually works (exits 0, writes a .asc, verifies cleanly).
echo test > /tmp/sign-check && \
    gpg --yes --armor --local-user apache.org \
        --output /tmp/sign-check.asc --detach-sig /tmp/sign-check && \
    gpg --verify /tmp/sign-check.asc /tmp/sign-check && \
    rm -f /tmp/sign-check /tmp/sign-check.asc && \
    echo "GPG signing OK"

# 3. The fingerprint of your signing (sub)key appears in the Airflow KEYS file.
#    Without this, PMC verifiers cannot validate the release.
FINGERPRINT=$(gpg --list-keys --with-colons apache.org | awk -F: '/^fpr:/ {print $10; exit}')
curl -fsS https://dist.apache.org/repos/dist/release/airflow/KEYS | \
    grep -q "${FINGERPRINT}" && echo "Key ${FINGERPRINT} is in KEYS" || \
    echo "MISSING: add your key to KEYS before releasing"
```

If any of these fail, fix them before the build step. For first-time release
managers, adding your key to the `KEYS` file is a separate PR against
`https://dist.apache.org/repos/dist/release/airflow/` (SVN).

`sign.sh` defaults to `SIGN_WITH=apache.org`. If your `apache.org` uid resolves
to multiple keys (rare), set `SIGN_WITH` explicitly to the fingerprint of the
key you want to use.

## Build and sign the source and convenience packages

> [!NOTE]
> Under the [delegated process](#delegating-release-duties-to-a-non-pmc-committer) this step
> continues the **PMC block** started at [Build Provider distributions](#build-provider-distributions-for-svn-apache-upload)
> — the same PMC member builds and signs with their own key (already in the project's `KEYS`
> file), then stays on through the `dist/dev` commit and the PyPI RC upload without handing control
> back.

* Cleanup dist folder:

```shell script
# The wave's release preparation date from the release-prep PR, not today's date.
export RELEASE_DATE=<YYYY-MM-DD>
export AIRFLOW_REPO_ROOT=$(pwd -P)
# The merge commit of the release-prep PR. Tag and build exactly this commit, never "whatever HEAD is".
export WAVE_SHA=<sha>
# The remote that `git remote -v` shows pushing to apache/airflow: `origin` in a fresh clone
export APACHE_REMOTE=<remote>
git checkout ${WAVE_SHA}
rm -rf ${AIRFLOW_REPO_ROOT}/dist/*
```

* Release candidate packages:

These instructions assume the standard remote naming convention
(`upstream` → `apache/airflow`, `origin` → your fork — see
[`contributing-docs/10_working_with_git.rst`](../contributing-docs/10_working_with_git.rst#git-remote-naming-conventions)).
A fresh `git clone` used for the build (see below) has only `origin`, pointing at `apache/airflow`.
Set `APACHE_REMOTE` below to whichever remote `git remote -v` shows pointing at `apache/airflow` (a
URL such as `git@github.com:apache/airflow.git` works too). Never push the tags to your fork.
Set tags for the providers in the repo.

The `providers/<YYYY-MM-DD>` wave tags are protected on `apache/airflow`: once pushed, a wave tag
can be neither moved nor deleted. `--force` below is only on the local `git tag`: it replaces a stale
local tag (for example one made before a fix was merged, and never pushed), which `git push` would
otherwise publish for good. Never add `--force` to `git push`.

If `git push` is rejected because the tag already exists, stop and check which commit the pushed tag
points at with `git ls-remote ${APACHE_REMOTE} "refs/tags/providers/${RELEASE_DATE}^{}"`:

* If it is not `${WAVE_SHA}`, follow
  [Re-cut a candidate](#re-cut-a-candidate-before-the-vote-email-is-sent), which uses a new wave date.
* If it is `${WAVE_SHA}`, the wave is already tagged. Replace your local tag with the pushed one, then
  continue with the `breeze` commands:
  `git tag -d providers/${RELEASE_DATE} && git fetch ${APACHE_REMOTE} tag providers/${RELEASE_DATE}`.


```shell script
echo "Tagging with providers/${RELEASE_DATE}"
git tag --force -s providers/${RELEASE_DATE} ${WAVE_SHA} -m "Tag providers for ${RELEASE_DATE}"
git push ${APACHE_REMOTE} providers/${RELEASE_DATE}
breeze release-management prepare-provider-distributions  --include-removed-providers --distribution-format both --version-suffix ""
breeze release-management prepare-tarball --tarball-type apache_airflow_providers --version "${RELEASE_DATE}"
```

The `prepare-*-distributions` commands should produce the reproducible `.whl`, `.tar.gz` packages in the dist folder.
The `prepare-tarball` command should produce reproducible `-source.tar.gz` tarball of sources.

**Build with the locked Breeze.** Run these with the `breeze` shim installed by
`scripts/tools/setup_breeze`, from a plain `git clone` (not a `git worktree`). The shim runs Breeze
with the dependencies locked in the checked-out `dev/breeze/uv.lock`, and that lock is what decides
the flit version: `flit build` runs without build isolation, so the installed flit - not the
`flit_core==` pin in the providers' `pyproject.toml` - builds every package and stamps its version
into the `Generator:` line of each wheel's `WHEEL` file. A `breeze` installed separately (for example
an older `uv tool install` of `dev/breeze`) can carry a different flit, and voters rebuilding from the
tag with the locked version then get wheels that differ in that line.

> [!IMPORTANT]
> `--version-suffix ""` is passed deliberately, and the empty value is the point: the packages
> committed to SVN carry the **final** version in their filename (`...-6.0.1-py3-none-any.whl`), with
> no `rcN`. That is what lets a passing vote promote them with a plain `svn mv` instead of a rebuild.
> The [PyPI upload below](#publish-the-regular-distributions-to-pypi-release-candidates) is the
> opposite case - it builds a *separate* set of packages from the same sources with
> `--version-suffix rcN`, so those filenames do carry the candidate number. Mixing the two up
> produces an SVN wave that cannot be promoted.

if you only build few packages, run:

```shell script
echo "Tagging with providers/${RELEASE_DATE}"
git tag --force -s providers/${RELEASE_DATE} ${WAVE_SHA} -m "Tag providers for ${RELEASE_DATE}"
git push ${APACHE_REMOTE} providers/${RELEASE_DATE}
breeze release-management prepare-provider-distributions --include-removed-providers --distribution-format both --version-suffix "" PACKAGE PACKAGE ....
breeze release-management prepare-tarball --tarball-type apache_airflow_providers --version "${RELEASE_DATE}"

```

In case you want to also release a pre-installed provider that is in ``not-ready`` state (i.e. when
you want to release it before you switch their state to ``ready``), you need to pass
``--include-not-ready-providers`` flag to the command above.

* Sign all your packages

```shell script
pushd dist
../dev/sign.sh *
popd
```

If you see ``Library not loaded error`` it means that you are missing `libassuan` and `gnupg`.
check above steps to install them.

## Commit the source packages to Apache SVN repo

> [!NOTE]
> Under the [delegated process](#delegating-release-duties-to-a-non-pmc-committer) this is the middle
> of the **PMC block** — the same PMC member who signed commits the packages and signatures here and
> continues to the PyPI RC upload. (`dist/dev` is committer-writable per [ASF Infra
> policy](https://infra.apache.org/release-publishing), so a Delegate *could* do this step, but it is
> kept with the PMC to avoid bouncing control mid-way.)

* Push the artifacts to ASF dev dist repo

```shell script
# First clone the repo if you do not have it
cd ..
[ -d asf-dist ] || svn checkout --depth=immediates https://dist.apache.org/repos/dist asf-dist
svn update --set-depth=infinity asf-dist/dev/airflow

# Go to provider's folder in asf-dist
cd asf-dist/dev/airflow/providers

# Create a new folder for the release.
mkdir -p ${RELEASE_DATE}

# Move the artifacts to svn folder
mv ${AIRFLOW_REPO_ROOT}/dist/* "${RELEASE_DATE}"

# Add and commit
svn add ${RELEASE_DATE}
svn commit -m "Add artifacts for Airflow Providers ${RELEASE_DATE}"

cd "$AIRFLOW_REPO_ROOT"
```

`svn commit` asks for your ASF password unless SVN has it cached, so run it in your own terminal.
From an agent session or a script without a terminal it fails with `E215004` (authentication
failed) instead of prompting.

Verify that the files are available in the ${RELEASE_DATE} folder under
[providers](https://dist.apache.org/repos/dist/dev/airflow/providers/)

You should see only providers that you are about to release.  If you are seeing others there is an issue.
You can remove the redundant provider files manually with:

```shell script
cd asf-dist/dev/airflow/providers
cd ${RELEASE_DATE}
svn rm file_name  // repeat that for every file
svn commit -m "delete old providers"
cd "$AIRFLOW_REPO_ROOT"
```

### Stage the candidate in ATR instead

Since the 2026-12-20 wave the providers candidates can be staged in
[Apache Trusted Releases (ATR)](https://releases.apache.org/) instead of `dist/dev`, as the ATR project
`airflow-providers`. ATR runs signature, checksum and license checks on the upload and holds the vote.
Skip the SVN commit above when you use it. After the vote, follow
[Publish a wave voted on in ATR](#publish-a-wave-voted-on-in-atr).

One-time setup: install the client with `uv tool install apache-trusted-releases`, store an ATR
personal access token with `atr set tokens.pat` (it prompts for the value, so the token does not
land in your shell history), and add the SSH public key you upload with to your ATR account, which
`atr rsync` needs. Run the `atr` commands in your own terminal: they use your ATR credentials.

```shell script
atr release start airflow-providers "${RELEASE_DATE}"
# Records the commit the files were built from: ATR checks it, and the vote email can quote it.
atr release commit airflow-providers "${RELEASE_DATE}" "${WAVE_SHA}"
# Uploads everything in dist/: the source tarball, sdists and wheels with their .asc and .sha512.
atr rsync airflow-providers "${RELEASE_DATE}" dist/
atr check wait airflow-providers "${RELEASE_DATE}"
atr check blockers airflow-providers "${RELEASE_DATE}"
atr check status airflow-providers "${RELEASE_DATE}"
# The file count must match dist/.
atr list airflow-providers "${RELEASE_DATE}" | wc -l
ls dist | wc -l
```

`atr check blockers` must find none. `atr check status` also lists concerns. The lightweight license
check does not read `.rat-excludes`, so it reports the generated files that `.rat-excludes` excludes
(UI bundles and generated clients in `edge3`, `fab` and `google` in the 2026-12-20 wave) as missing
license headers. Look at each one; when they are all such files, note them when you start the vote
(`--concerns-noted`, see [Prepare voting email](#prepare-voting-email-for-providers-release-candidate)).
Setting the project's "Lightweight Exclusions" in ATR to the same patterns as `.rat-excludes` would
stop these reports.

## Publish the Regular distributions to PyPI (release candidates)

> [!NOTE]
> Under the [delegated process](#delegating-release-duties-to-a-non-pmc-committer) this is the end of
> the **PMC block** (build → sign → `dist/dev` → PyPI RC) — all uploads to the `apache-airflow-providers-*`
> PyPI namespace, RC and final alike, go through the PMC's trusted publishing identity. When done,
> the PMC member hands the generated `files/packages.txt` (the PyPI URLs) back to the Delegate, who
> needs it for the vote email's completeness gate and body, and the Delegate resumes at [Push the RC
> tags](#push-the-rc-tags).

### Publish with the PyPI publish workflow

> [!NOTE]
> This replaces the token upload below once the trusted publisher of every
> `apache-airflow-providers-*` project on PyPI names `publish-providers-to-pypi.yml` and the
> `providers-pypi` environment. Until then, use the token upload. The workflow serves only waves whose
> `providers/${RELEASE_DATE}` tag includes it.
>
> PyPI has no API to add a trusted publisher to an existing project. An owner of the projects adds it
> with `uv run dev/configure_pypi_trusted_publishers.py`, which fills in each project's publishing
> form in a browser where they log in (`--dry-run` lists the projects first). PyPI lets one account add
> only a limited number of trusted publishers a day and answers more attempts with HTTP 429. The script
> then stops and prints the command that resumes where it stopped, for the same owner the next day or for
> another owner of the projects. Name a provider in `deprecated-providers/` with `--only` to include it.

The workflow builds the distributions on GitHub from the wave tag, so you do not upload anything.
Start it through `start-providers-pypi-publish.yml`, which runs from `main` and checks the wave tag
before it starts the publish run on the tag. Start a dry run first: it builds and checks without
publishing. Use `release_type=rc` here and `release_type=final` for the [final
release](#publish-the-packages-to-pypi):

```shell script
gh workflow run start-providers-pypi-publish.yml --repo apache/airflow --ref main \
  -f release_date="${RELEASE_DATE}" -f release_type=rc -f rc_suffix=rc1 \
  -f distributions="${DISTRIBUTIONS_LIST}" -f dry_run=true
```

When the dry run passes, start it again with `-f dry_run=false`. Its publish job waits for another
provider release manager to approve it in the `providers-pypi` environment, so ask one before you
start it. GitHub does not stop you from approving it yourself, because `github-actions[bot]`
triggers every publish run, but do not. The publish job checks the approver, and when it is the
release manager who started the publish, it fails with "<you> started the publish and approved it;
another release manager must" and uploads nothing. Then let another release manager approve a
re-run of the failed job only, which reuses the distributions built by the run:

```shell script
gh run rerun <publish run id> --repo apache/airflow --failed
```

`rc_suffix` is the number to start from: a provider whose `rcN` tag already exists moves on to the
next number by itself. So one run can publish providers at different candidate numbers (in the
2026-12-20 wave, `modal` went out as `rc2` and the rest as `rc1`). The run's `packages.txt`, below,
is the record of what was actually published.

**Approving a publish run.** Any committer can push a `providers/*` tag, and a tag can carry its own
copy of the publish workflow, without its checks and with a summary that says whatever it likes. Your
approval is what stops such a run, so check what GitHub itself shows at the top of the run pages, not
what their summaries say, before you approve:

1. The publish run page shows the wave tag, `providers/<date>`, and its commit.
2. Open the `Start providers PyPI publish` run that started it: the publish run's summary links it,
   or find it in the list of that workflow's runs. Its page shows that it ran on `main`, was
   triggered by someone other than you, and passed. That run's code comes from `main`, so its summary
   can be trusted: it must name the same wave tag and commit as the publish run page. If it says that
   `publish-providers-to-pypi.yml` or the `build-provider-distributions` action differs from `main`, read
   the diff.
3. The file lists and SHA-256 sums of the build jobs contain exactly the distributions and versions of the
   wave. Once points 1 and 2 hold, the run is the reviewed workflow, so this list can be trusted.

If any of these does not hold, do not approve: reject the deployment and tell the PMC on its private
list.

#### After the publish run passes

The token upload leaves the distributions in `dist/` and writes `files/packages.txt`; with the
workflow, download both from the publish run. Its publish job lists the PyPI URLs in its summary and
saves them as the `providers-<date>-<release type>-packages` artifact, which holds `packages.txt`.
[Push the RC tags](#push-the-rc-tags) tags each wheel it finds in `dist/`, and the SVN step above
moved the files out of `dist/`, so also download the build job's artifact into `dist/`. GitHub keeps
the artifacts for 7 days.

```shell script
# The id of the publish run, from its URL or from:
#   gh run list --repo apache/airflow --workflow publish-providers-to-pypi.yml
PUBLISH_RUN_ID=<run id>
mkdir -p "${AIRFLOW_REPO_ROOT}/files"
rm -f "${AIRFLOW_REPO_ROOT}/files/packages.txt"
gh run download "${PUBLISH_RUN_ID}" --repo apache/airflow \
  --name "providers-${RELEASE_DATE}-rc-packages" --dir "${AIRFLOW_REPO_ROOT}/files"
rm -rf "${AIRFLOW_REPO_ROOT}/dist"
gh run download "${PUBLISH_RUN_ID}" --repo apache/airflow \
  --name "providers-${RELEASE_DATE}-rc" --dir "${AIRFLOW_REPO_ROOT}/dist"
(cd "${AIRFLOW_REPO_ROOT}/dist" && shasum -a 256 -c SHA256SUMS)
```

If the wave has a [deprecated provider](#releasing-a-deprecated-provider), its files are in an artifact of
their own. Add them to `dist/` too:

```shell script
gh run download "${PUBLISH_RUN_ID}" --repo apache/airflow \
  --name "providers-${RELEASE_DATE}-rc-deprecated" --dir "${AIRFLOW_REPO_ROOT}/dist/deprecated"
(cd "${AIRFLOW_REPO_ROOT}/dist/deprecated" && shasum -a 256 -c SHA256SUMS && mv ./*.whl ./*.tar.gz ..)
rm -r "${AIRFLOW_REPO_ROOT}/dist/deprecated"
```

### Publish with a PyPI token

In order to publish release candidate to PyPI you just need to build and release packages.
The packages should however contain the rcN suffix in the version file name but not internally in the package,
so you need to use `--version-suffix` switch to prepare those packages.
Note that these are different packages than the ones used for SVN upload
though they should be generated from the same sources.

* Generate the packages with the rc1 version (specify the version suffix with PyPI switch). Note that
you should clean up dist folder before generating the packages, so you will only have the right packages there.

```shell script
cd "$AIRFLOW_REPO_ROOT"
rm -rf ${AIRFLOW_REPO_ROOT}/dist/*

breeze release-management prepare-provider-distributions  --include-removed-providers \
 --version-suffix rc1 --distribution-format both
```

If you only build few packages, run:

```shell script
breeze release-management prepare-provider-distributions \
--version-suffix rc1 --distribution-format both PACKAGE PACKAGE ....
```

Alternatively, if you have set the environment variable: `DISTRIBUTIONS_LIST` above, just run the command:

```shell script
breeze release-management prepare-provider-distributions --version-suffix rc1
```

Or using `--distributions-list` argument:

```shell script
breeze release-management prepare-provider-distributions --distributions-list "PACKAGE1 PACKAGE2" --version-suffix rc1
```

In case some packages already had rc1 suffix prepared and released, and they still need to be released, they
will have automatically appropriate rcN suffix added to them. The suffix will be increased for each release
candidate and checked if tag has been already created for that release candidate. If yes, the suffix will be
increased until the tag is not found.

* Verify the artifacts that would be uploaded:

```shell script
twine check ${AIRFLOW_REPO_ROOT}/dist/*
```

* Configure a short-lived PyPI token for this upload only. **Until Trusted
  Publishing is deployed for the Airflow provider distributions on PyPI**,
  the recommended practice is:

  1. Create the token immediately before uploading, at
     [Account settings → API tokens → "Add API token"](https://pypi.org/manage/account/token/). Name
     it after the wave (e.g. `airflow-providers-2026-08-25-rc`) so you can find it again to delete it.
  2. **Scope caveat:** a token can only be scoped to a single project and a wave publishes several,
     so pick "Entire account (all projects)". That is acceptable **only if** you treat it as
     single-use and delete it immediately after the upload. Never keep an all-projects token on disk
     longer than the upload itself.
  3. Copy the `pypi-...` value, PyPI shows it only once. Pass it to twine in the environment rather
     than in `~/.pypirc`, so that nothing is written to disk and any `.pypirc` you already have for
     your own projects is left alone:

     ```shell script
     export TWINE_USERNAME=__token__
     read -rs TWINE_PASSWORD && export TWINE_PASSWORD  # paste the token, press Enter
     ```

     `read -s` needs a terminal, so it cannot work when an agent or a script runs the upload for
     you. In that case, use Magpie's
     [`secret-prompt`](https://github.com/apache/magpie/tree/main/tools/secret-prompt) instead of the
     two exports. It asks for the token in the terminal or, when there is none, in a dialog (macOS
     `osascript`, Linux `zenity`/`kdialog`, or `pinentry`). It shows the exact command that will
     receive the token and passes the token only to that command, so the token never lands in your
     shell, a file or the agent's transcript. Install it once, then prefix `twine upload` in the
     command below:

     ```shell script
     uv tool install "git+https://github.com/apache/magpie#subdirectory=tools/secret-prompt"
     # ... then, in the upload command below, replace "twine upload" with:
     secret-prompt --env TWINE_PASSWORD --set TWINE_USERNAME=__token__ --prefix pypi- \
       --title "PyPI upload" --prompt "Paste the single-use PyPI token" -- twine upload
     ```

  4. Run the upload (below).
  5. **Delete the token** at
     [Account settings → API tokens](https://pypi.org/manage/account/#api-tokens) and run
     `unset TWINE_USERNAME TWINE_PASSWORD`.

  This is a defence-in-depth practice: the RM machine becomes a one-time
  release vehicle, not a persistent point of compromise.

* Upload the packages to PyPI. Only the provider wheels and sdists are uploaded — the ASF
  `-source.tar.gz` tarball and the `.asc`/`.sha512` files are SVN-only and must not go to PyPI.
  The output is teed to a log and the PyPI URLs twine prints are extracted (sorted, de-duplicated)
  into `files/packages.txt`. That file is what you paste into the vote email, and what the
  completeness gate ("Prepare voting email" section below) and the PMC verifiers consume. Both files
  land in `files/` (git-ignored), so they are never accidentally committed:

```shell script
mkdir -p "${AIRFLOW_REPO_ROOT}/files"
# COLUMNS=200 stops rich (twine's printer) from wrapping long URLs when stdout is a pipe.
COLUMNS=200 twine upload -r pypi ${AIRFLOW_REPO_ROOT}/dist/*.whl \
  $(ls ${AIRFLOW_REPO_ROOT}/dist/*.tar.gz | grep -v -- '-source.tar.gz') 2>&1 \
  | tee "${AIRFLOW_REPO_ROOT}/files/twine-upload.log"
# Only trust packages.txt if the upload above succeeded (PIPESTATUS[0] == 0):
grep -oE 'https://pypi\.org/project/[^[:space:]]+' "${AIRFLOW_REPO_ROOT}/files/twine-upload.log" \
  | sort -u > "${AIRFLOW_REPO_ROOT}/files/packages.txt"
```

* Confirm that the packages are available under the links printed and look good. The same links are
  now saved, sorted, in `files/packages.txt` — you'll paste them into the vote email you send to
  dev@airflow.apache.org.


## Push the RC tags

Earlier, we pushed the date tag, now that the RC(s) are ready we can push the tags for them.

> [!IMPORTANT]
> `tag-providers` tags whatever `HEAD` currently points at — it does not derive the commit from
> `--release-date`. **Always check out the wave tag `providers/${RELEASE_DATE}` first**, so the
> per-provider tags land on the exact commit the artifacts were built from. Anything that moved
> `HEAD` between the build and this step — a `git pull`, a branch switch, a rebase, or concurrent
> work by another terminal or agent sharing the same checkout — is otherwise tagged silently and
> without any error. This has gone wrong in a real wave: all 44 tags were pushed at an unrelated
> commit and had to be force-recreated afterwards. For the same reason, prefer running release
> steps from a dedicated worktree rather than a checkout you are also working in.

```shell script
git checkout providers/${RELEASE_DATE}
# Both SHAs printed here must be identical before you tag
git rev-parse HEAD "providers/${RELEASE_DATE}^{commit}"
breeze release-management tag-providers --release-date ${RELEASE_DATE}
```

You will see `You are in 'detached HEAD' state.` — that is expected, the wave tag is behind `main`.

Verify the pushed tags point where you think they do. Plain `git ls-remote` prints the *tag object*
SHA for annotated tags, which never matches the commit and looks alarming; dereference it with `^{}`:

```shell script
git ls-remote ${APACHE_REMOTE} "refs/tags/providers-<PROVIDER>/<VERSION>^{}"
```

## Re-cut a candidate before the vote email is sent

When a problem turns up after the candidates are built and staged but **before** the vote email has
gone out, cut the wave again under a **new release date**. Nobody has started verifying it yet.
The old date cannot be reused: the `providers/<YYYY-MM-DD>` tag is protected on `apache/airflow`,
so it can be neither moved to the fixed commit nor deleted. The 2026-12-18 wave, for example, was
re-cut as 2026-12-20 after its PyPI publish run failed on a workflow bug. Merge the fix, then:

* Close the old wave. Keep its wave tag, and any RC tags that were pushed, as the record of the
  abandoned cut. Remove its staged files: delete the draft in ATR, or remove its folder from
  `dist/dev` as described in [Clean up dist/dev](#clean-up-distdev).
* Pick the new `RELEASE_DATE` and prepare it like any wave: re-run the documentation preparation for
  the providers merged since the old date, so the changelogs list every change that ships and
  `.last_release_date` moves to the new date. Check what changed since the old build with
  `git log --oneline <old WAVE_SHA>..<new commit> -- providers/<provider> ...`. Anything listed would
  otherwise ship untested and missing from the changelog and the testing issue. Merge that PR on
  `main`: the [PyPI publish workflow](#publish-with-the-pypi-publish-workflow) refuses a wave tag
  that is not on `main`.
* Set `WAVE_SHA` to the merge commit and run the
  [build and sign](#build-and-sign-the-source-and-convenience-packages) steps from the start, with
  the new date and a new wave tag.
* PyPI never lets you reuse a filename. A provider whose previous `rcN` reached PyPI gets the next
  number; one whose previous candidate was never uploaded keeps it. Check PyPI and the existing
  `providers-<provider-id>/<version>rcN` tags
  (`git ls-remote --tags ${APACHE_REMOTE} 'refs/tags/providers-*rc*'`), and pass the suffix
  explicitly: breeze only moves past an `rcN` whose tag exists locally. The trusted publish workflow
  needs no grouping: its `rc_suffix` is the number to start from, and each provider whose tag for
  that number exists moves to the next one, so a single run publishes the wave at mixed numbers.
* Push the new RC tags at `${WAVE_SHA}`, republish the staging docs, and generate the testing issue
  for the new date once the publish has finished.

Once the vote email is out, do not do this: cancel the vote and run a new wave, or remove the
provider from it. When you cancel, remove the cancelled wave's staged files as above, and keep its
tags as the record of the cancelled candidate.

## Prepare documentation in Staging

Documentation is an essential part of the product and should be made available to users.
In our cases, documentation for the released versions is published in the staging S3 bucket, and the site is
kept in a separate repository - [`apache/airflow-site`](https://github.com/apache/airflow-site),
but the documentation source code and build tools are available in the `apache/airflow` repository, so
you need to run several workflows to publish the documentation. More details about it can be found in
[Docs README](../docs/README.md) showing the architecture and workflows including manual workflows for
emergency cases.

### Sync staging with main (skip if another vote is in progress)

Before publishing the staging docs, reset the `staging` branches of
[`apache/airflow-site`](https://github.com/apache/airflow-site) and
[`apache/airflow-site-archive`](https://github.com/apache/airflow-site-archive) to `main`, so the staging
site starts from the current live site rather than from whatever an earlier release left there:

```shell script
breeze workflow-run sync-staging-to-main
```

It triggers the `Reset staging to main` workflow in
[`airflow-site`](https://github.com/apache/airflow-site/actions/workflows/reset-staging.yml) and in
[`airflow-site-archive`](https://github.com/apache/airflow-site-archive/actions/workflows/reset-staging.yml).
Each force-updates its repository's `staging` branch to the current `main` commit (`main` itself is not
changed); in `airflow-site` it also rebuilds the staging site.

> [!WARNING]
> **Skip this step if a vote for any other release (Airflow, Providers, Helm Chart, airflowctl, ...) is
> in progress.** Its release candidate docs are on the `staging` branches, and resetting `staging` to `main`
> would overwrite the staging docs prepared for that vote. The command asks for confirmation before it
> does anything; answer `n` to skip it.

### Publish the docs

You usually use the `breeze` command to publish the documentation. The command does the following:

1. Triggers [Publish Docs to S3](https://github.com/apache/airflow/actions/workflows/publish-docs-to-s3.yml).
2. Triggers workflow in apache/airflow-site to refresh
3. Triggers S3 to GitHub Sync

```shell script
  breeze workflow-run publish-docs --ref providers/${RELEASE_DATE} --site-env staging all-providers
```

Or if you just want to publish a few selected providers, you can run:

```shell script
  breeze workflow-run publish-docs --ref providers/${RELEASE_DATE} --site-env staging PACKAGE1 PACKAGE2 ..
```

Pass the explicit list whenever a provider prepared at the tag is left out of the wave (`common.ai`
was skipped in the 2026-12-20 wave, for example). `all-providers` would publish staging docs for it
too, for a version that is not being voted on.

> [!WARNING]
> Make sure to NOT close the terminal while the command is running and to keep your computer from
> sleep. This command will run several (3!) workflows from your terminal and this is important to keep
> it running until completion.

<!-- -->

> [!NOTE]
> If the workflow fails because a file it references or executes is missing or has incompatible
> logic in the release tag (e.g. it was added or changed in `main` after the tag was cut), see
> [Fixing released documentation](#fixing-released-documentation) in the Misc section below for
> the `-docs` branch workaround.

<!-- -->

> [!NOTE]
> To re-publish a wave tagged before [#76575](https://github.com/apache/airflow/pull/76575) merged, add
> `--workflow-branch main`. Publishes from main add fields to the registry data on S3 that the tag's own
> registry workflow rejects, and a failed registry job also skips the docs sync. Main's workflow still
> builds the docs from the tag.

You can also run each workflow by hand from the GitHub UI, as described in
[Publishing the documentation by the release manager](../docs/README.md#publishing-the-documentation-by-the-release-manager).
This should normally not be needed unless there is some problem with the workflow automation above.

## Prepare issue in GitHub to keep status of testing

To avoid GitHub's URL length limitations when creating massive issues, and to allow local modifications (such as carrying over completed checkmarks from previous waves), the recommended workflow is to **first generate the issue body locally into a file**, edit/update it as needed, and then publish it using the GitHub CLI.

### 1. Generate the issue content locally to `files/provider_issue.md`

Generate the issue only after the [PyPI publish](#publish-the-regular-distributions-to-pypi-release-candidates)
has finished, so it links the candidates that were actually published. Each provider's `rcN` is
known only then: a provider re-cut from an earlier wave is at `rc2` or later while the rest are at
`rc1` (in the 2026-12-20 wave, `modal` was at `rc2`).

Pass the publish run's `files/packages.txt` with `--packages-file`. Each provider is then linked with
the RC version published for it, and a provider missing from the file (not published in this wave)
is left out:

```shell script
cd "${AIRFLOW_REPO_ROOT}"

breeze release-management generate-issue-content-providers --packages-file files/packages.txt \
    --output-file files/provider_issue.md --answer no
```

Without `--packages-file`, `--only-available-in-dist` takes the suffix from the filenames in `dist/`.
That works after the [token upload](#publish-with-a-pypi-token), whose `dist/` holds the `rcN`
packages, but not with the files staged for the vote, which carry no `rcN`:

```shell script
breeze release-management generate-issue-content-providers --only-available-in-dist \
    --output-file files/provider_issue.md --answer no
```

Bot accounts such as `github-actions[bot]` are left out of the "All users involved in the PRs" list
at the end, so nobody is asked to mention them.

By default, the command attempts to retrieve the GitHub token used to authenticate with `gh`. If you ran into GitHub rate limits, or do not have `gh` installed globally, you can generate a token in the GitHub web interface and pass it manually:

```shell script
breeze release-management generate-issue-content-providers --only-available-in-dist \
    --output-file files/provider_issue.md --answer no --github-token TOKEN
```

#### Filtering out noisy PRs (Optional)

Sometimes, large PRs that took place across many providers (like preparation mechanisms or boilerplate changes) create redundant noise. You can specify a comma-separated list of PRs to exclude:

```shell script
breeze release-management generate-issue-content-providers --packages-file files/packages.txt \
    --output-file files/provider_issue.md --answer no --github-token TOKEN \
    --excluded-pr-list PR_NUMBER1,PR_NUMBER2
```

To find them, look at the PRs listed under three or more providers and check which files each one
changed under `providers/` (`gh pr view <PR> --repo apache/airflow --json files`). Exclude a PR only
when it changed nothing but documentation (`.rst`, `.md`, `.txt`), such as a license-header or typo
sweep: in the 2026-12-18 wave, two such PRs added 39 of 208 entries. Keep a PR that changed
`pyproject.toml` or code, even an automated one: dependency pins are worth testing. Make sure no
provider is left without any PR after the exclusion.

This local file (`files/provider_issue.md`) is now your working source of truth. You can preview or edit it directly before posting.

### 2. Always carry over checkmarks from the previous wave's testing issue

Whenever a provider in this wave is a **re-cut** of one that already appeared in
an earlier wave's testing issue — providers held back from the previous wave and
released again at `rc2`/`rc3`, or any provider whose previous RC was cancelled —
the PRs that were already ticked `[x]` (verified) in that earlier issue must stay
ticked in the new one. Testers should not be asked to re-verify unchanged code;
only the genuinely new commits in the re-cut are left unchecked. **Do this every
time** before creating the issue.

> [!IMPORTANT]
> **Prerequisite**: You must have generated the local `files/provider_issue.md` file using the command in Step 1 before running the `sed` commands below.

Extract the checked PRs from the previous issue and carry them over to the
generated body. Note that the `sed` command behaves differently on macOS and GNU/Linux:

```shell script
# PREV_ISSUE = the previous wave's testing-status issue number
gh issue view PREV_ISSUE --repo apache/airflow --json body -q .body > /tmp/prev_issue.md
checked=$(grep -E '^\s*- \[x\]' /tmp/prev_issue.md | grep -oE '#[0-9]+' | tr -d '#' | sort -u | paste -sd '|' -)

# On macOS:
sed -i '' -E "s/- \[ \] (.*\(#(${checked})\))/- [x] \1/" files/provider_issue.md

# On GNU/Linux:
sed -i -E "s/- \[ \] (.*\(#(${checked})\))/- [x] \1/" files/provider_issue.md
```

Testers do not always tick the box: some confirm a PR in a comment instead ("tested #12345, works").
Before you extract the ticks, read the previous issue's comments and tick any PR confirmed there in
the previous issue itself, so the record is complete and the extraction picks it up. In the
2026-10-14 wave, five such PRs were confirmed only in comments.

Review the resulting `[x]` lines in `files/provider_issue.md` (PRs only present in the new wave stay
unchecked). If the issue was already created, apply the same local edit and then edit the online issue as described in Step 3.

### 3. Create the issue on GitHub

Once you are satisfied with `files/provider_issue.md` (and any checkmarks have been carried over), create the issue from the file:

```shell script
# Fill prepared-on date by hand when RELEASE_DATE is unset, since an empty date formats as *today* on GNU date.
date_cmd=(date -d); [[ "${OSTYPE}" == *darwin* ]] && date_cmd=(date -j -f "%Y-%m-%d")
PREPARED_ON="<MONTH DD, YYYY>"; [[ -n "${RELEASE_DATE:-}" ]] && PREPARED_ON=$("${date_cmd[@]}" "${RELEASE_DATE%%_*}" +'%B %d, %Y')
gh issue create --repo apache/airflow \
    --title "Status of testing Providers that were prepared on ${PREPARED_ON}" \
    --body-file files/provider_issue.md --label "testing status,kind:meta"
```

If the issue has already been created on GitHub and you only need to update its description with the carried-over checkmarks:

```shell script
gh issue edit <ISSUE_NUMBER> --repo apache/airflow --body-file files/provider_issue.md
```

### 4. Follow the test reports during the vote

Whenever you check the status of the vote, read the new comments in the testing issue too. For each
comment that confirms a change works, add a random positive reaction (👍, ❤️, 🎉 or 🚀) and tick the
boxes of the PRs it covers, since testers do not always tick them. Look into comments that report a problem before you react: they
can lead to excluding a provider.

With the `magpie-release-management` plugin, ask your agent for the status of the wave. It lists the
reactions and ticks it proposes, and applies them after you confirm. The steps are in
[`release-vote-tally.md`](../.apache-magpie-overrides/release-vote-tally.md).

## Prepare voting email for Providers release candidate

Make sure the packages are in https://dist.apache.org/repos/dist/dev/airflow/providers/

* Before sending the vote email, gate on the same completeness check the PMC verifiers run, so a
  missing artifact (e.g. the `-source.tar.gz` tarball) fails here instead of in the vote thread.
  `files/packages.txt` was already generated by the PyPI upload step ("Publish the Regular
  distributions to PyPI" above); run the check against it:

```shell script
cd "$AIRFLOW_REPO_ROOT"
breeze release-management check-release-files providers --release-date "${RELEASE_DATE}" \
  --packages-file ./files/packages.txt \
  --path-to-airflow-svn "$(cd ../asf-dist/dev/airflow && pwd -P)"
```

  It exits non-zero and lists every missing file (including `.asc`/`.sha512` variants) if anything is
  absent. Only proceed to the vote once it prints `All expected files are present!`.

Send out a vote to the dev@airflow.apache.org mailing list. Here you can prepare text of the
email.

> [!NOTE]
> If you are a non-PMC Delegate running this step under the [delegated
> process](#delegating-release-duties-to-a-non-pmc-committer), set `IS_RM_VOTE_BINDING=false` below
> — your vote is not binding under ASF policy. Ask a PMC member to reply to the vote thread with
> their own explicit `+1 (binding)` as soon as they've verified the release; the vote is not valid
> until at least 3 such binding replies are posted, regardless of who sent the `[VOTE]` email.

```shell script
export VOTE_DURATION_IN_HOURS=72
export IS_SHORTEN_VOTE=$([ $VOTE_DURATION_IN_HOURS -ge 72 ] && echo "false" || echo "true")
export SHORTEN_VOTE_TEXT="This is a shortened ($VOTE_DURATION_IN_HOURS hours vote) as agreed by policy set it https://lists.apache.org/thread/cv194w1fqqykrhswhmm54zy9gnnv6kgm"
if [[ "${OSTYPE}" == *darwin* ]]; then
  export VOTE_END_TIME=$(date -u -v "+${VOTE_DURATION_IN_HOURS}H" -v "+10M" +'%Y-%m-%d %H:%M')
else  # Linux
  export VOTE_END_TIME=$(date --utc -d "now + $VOTE_DURATION_IN_HOURS hours + 10 minutes" +'%Y-%m-%d %H:%M')
fi
export RELEASE_MANAGER_NAME="TODO:RELEASE_MANAGER_NAME"
export GITHUB_ISSUE_LINK="TODO:ISSUE_LINK"
# true if the PMC itself is running the vote, false for a non-PMC Delegate (see note above)
export IS_RM_VOTE_BINDING=true
export RM_VOTE_BINDING_TEXT=$([ "$IS_RM_VOTE_BINDING" = "true" ] && echo "binding" || echo "non-binding")
export NON_PMC_RM_TEXT=$([ "$IS_RM_VOTE_BINDING" = "true" ] && echo "" || echo "I am a non-PMC committer running this release under Airflow's delegated release process; a PMC member will cast the binding votes needed to pass it.")
```

subject:

```shell script
cat <<EOF
$([ $VOTE_DURATION_IN_HOURS -ge 72 ] && echo "[VOTE]" || echo "[ACCELERATED VOTE]") Airflow Providers, release preparation date ${RELEASE_DATE}
EOF
```

```shell script
cat <<EOF
Hey all,

I have just cut the new wave Airflow Providers packages with release preparation date ${RELEASE_DATE}. This email is calling a vote on the release,
which will last for $VOTE_DURATION_IN_HOURS hours - which means that it will end on $VOTE_END_TIME UTC and until 3 binding +1 votes have been received.
$([ "$IS_SHORTEN_VOTE" = "true" ] && echo "${SHORTEN_VOTE_TEXT}" || echo "")

Consider this my ($RM_VOTE_BINDING_TEXT) +1.
$([ -n "$NON_PMC_RM_TEXT" ] && echo "$NON_PMC_RM_TEXT" || echo "")

<ADD ANY HIGH-LEVEL DESCRIPTION OF THE CHANGES HERE!>

Airflow Providers are available at:
https://dist.apache.org/repos/dist/dev/airflow/providers/${RELEASE_DATE}

*apache_airflow_providers-${RELEASE_DATE}-source.tar.gz* is the full source tarball of airflow repo - snapshot taken at the moment of provider's release.

*apache_airflow_providers_<PROVIDER>-*.tar.gz* are the convenience python "sdist" distributions that we publish in PyPI

*apache_airflow_providers_<PROVIDER>-*.whl are the convenience Python "wheel" distributions that we publish in PyPI.

The test procedure for PMC members is described in
https://github.com/apache/airflow/blob/main/dev/README_RELEASE_PROVIDERS.md#verify-the-release-candidate-by-pmc-members

The test procedure for Contributors who would like to test this RC is described in:
https://github.com/apache/airflow/blob/main/dev/README_RELEASE_PROVIDERS.md#verify-the-release-candidate-by-contributors


Public keys are available at:
https://dist.apache.org/repos/dist/release/airflow/KEYS

Please vote accordingly:

[ ] +1 approve
[ ] +0 no opinion
[ ] -1 disapprove with the reason

Only votes from PMC members are binding, but members of the community are
encouraged to test the release and vote with "(non-binding)".

Please note that the version number excludes the 'rcX' string.
This will allow us to rename the artifact without modifying
the artifact checksums when we actually release it.

The status of testing the providers by the community is kept here:
$GITHUB_ISSUE_LINK

The issue is also the easiest way to see important PRs included in the RC candidates.
Detailed changelog for the providers will be published in the documentation after the
RC candidates are released.

You can find the RC packages in PyPI following these links:

<PASTE TWINE UPLOAD LINKS HERE. SORT THEM BEFORE!>

Cheers,
$RELEASE_MANAGER_NAME

EOF
```

Due to the nature of packages, not all packages have to be released as convenience
packages in the final release. During the voting process
the voting PMC members might decide to exclude certain packages from the release if some critical
problems have been found in some packages.

Please modify the message above accordingly to clearly exclude those packages.

Note, For RC2/3 you may refer to shorten vote period as agreed in mailing list [thread](https://lists.apache.org/thread/cv194w1fqqykrhswhmm54zy9gnnv6kgm).

### Starting the vote from ATR

When the candidate is [staged in ATR](#stage-the-candidate-in-atr-instead), ATR sends the vote email
and records the vote, so change the email above in three places:

* Replace the `dist/dev` link with the ATR vote page,
  `https://releases.apache.org/vote/airflow-providers/${RELEASE_DATE}`, and say that the files are in
  ATR instead of `dist/dev`.
* Add how to vote, after the "Only votes from PMC members are binding" paragraph. In ATR's default
  (email) vote mode, a vote cast in ATR is sent to the thread from the voter's `@apache.org` address
  and marked binding or non-binding by ATR itself:

  ```text
  How to vote:

  * PMC members and committers: either reply to this email with your vote, marked "(binding)" for
    PMC members and "(non-binding)" for committers, or vote in ATR at
    https://releases.apache.org/vote/airflow-providers/<YYYY-MM-DD> (log in with your ASF account).
    A vote cast in ATR is sent to this thread for you, from your @apache.org address, and marked
    binding or non-binding automatically. Please vote in one place only.
  * Other contributors: reply to this email with your vote, marked "(non-binding)".
  ```

* Paste the sorted links from the publish run's `files/packages.txt` instead of twine's output.

Before the vote, run the completeness check against the files in ATR instead of `dist/dev`:
[download them](#getting-the-files-from-atr) into a folder and point `--path-to-airflow-svn` at a
directory whose `providers/${RELEASE_DATE}` is a link to that folder.

Save the email as a file and start the vote in your own terminal. `--body-file` is sent as it is,
with no ATR template variables filled in. `--concerns-noted` names the check groups whose concerns you
have looked at and accepted, such as the license-header concerns described in
[Stage the candidate in ATR](#stage-the-candidate-in-atr-instead):

```shell script
atr vote start airflow-providers "${RELEASE_DATE}" -m dev@airflow.apache.org \
  --duration "${VOTE_DURATION_IN_HOURS}" \
  --subject "[VOTE] Airflow Providers, release preparation date ${RELEASE_DATE}" \
  --body-file files/vote_email_${RELEASE_DATE}.txt \
  --concerns-noted atr.tasks.checks.license.headers
```

Compute `VOTE_END_TIME` right before you start the vote, so the email states a full
`VOTE_DURATION_IN_HOURS` vote.

# Release verification

## Verify the release candidate by PMC members

Set expected release tag (the same as announced in the vote email):

```shell script
export RELEASE_DATE=<YYYY-MM-DD>
````

Go to the directory where you have airflow checked out and set AIRFLOW_REPO_ROOT variable

```shell
export AIRFLOW_REPO_ROOT=$(pwd -P)
```

### Getting the files from ATR

When the vote email links an ATR vote page instead of `dist/dev`, the candidate is in
[ATR](https://releases.apache.org/). Download it into a folder laid out like the SVN checkout, so
every check below works unchanged with `PATH_TO_AIRFLOW_SVN` pointing at it. ATR's public
`/download/urls/airflow-providers/<date>` route lists one `<url> <filename>` line per file. Its
download route answers `429 Too Many Requests` after about 120 quick requests, so fetch the files
one at a time and let `curl` retry:

```shell script
export PATH_TO_AIRFLOW_SVN="${HOME}/airflow-atr-${RELEASE_DATE}"
mkdir -p "${PATH_TO_AIRFLOW_SVN}/providers/${RELEASE_DATE}"
curl -fsS "https://releases.apache.org/download/urls/airflow-providers/${RELEASE_DATE}" |
  while read -r url name; do
    case "${name}" in */* | .* | "") continue ;; esac
    curl -fsS --retry 8 --retry-delay 15 -o "${PATH_TO_AIRFLOW_SVN}/providers/${RELEASE_DATE}/${name}" "${url}"
  done
ls "${PATH_TO_AIRFLOW_SVN}/providers/${RELEASE_DATE}" | wc -l
```

The count must match the number of files ATR shows on the vote page. Then skip the SVN checkout
below and go on from `check-release-files`.

### SVN check

The files should be present in
[Airflow dist](https://dist.apache.org/repos/dist/dev/airflow/providers/), or in ATR (see above).

The following files should be present (6 files):

* .tar.gz + .asc + .sha512 (one set of files per provider)
* -py3-none-any.whl + .asc + .sha512 (one set of files per provider)

As a PMC member, you should be able to clone the SVN repository:

```shell script
cd ..
[ -d asf-dist ] || svn checkout --depth=immediates https://dist.apache.org/repos/dist asf-dist
svn update --set-depth=infinity asf-dist/dev/airflow
```

Or update it if you already checked it out:

```shell script
svn update --set-depth=infinity asf-dist/dev/airflow
```


Set environment variables: PATH_TO_AIRFLOW_SVN to the root of folder where you have providers and RELEASE_DATE to
the release date you are verifying.

```shell script
cd asf-dist/dev/airflow
export PATH_TO_AIRFLOW_SVN=$(pwd -P)
```

Verify that all expected files are present in SVN. You can do this manually by inspecting the
directory listing against the file counts described above, but the recommended way is to run the
`breeze release-management check-release-files` command below, which checks completeness for you
(it is the same gate the release manager runs before sending the vote email). As a bonus it produces
a `Dockerfile.pmc` which helps with verifying installation of the packages.

Once you have cloned/updated the SVN repository, copy the PyPi URLs shared
in the email to a file called `packages.txt` in the `$AIRFLOW_REPO_ROOT/files`
directory (git-ignored, so it won't be accidentally committed).

```shell script
cd "$AIRFLOW_REPO_ROOT"
mkdir -p files
# Copy packages.txt extracted from the mail sent by the release manager here
breeze release-management check-release-files providers --release-date "${RELEASE_DATE}" --packages-file ./files/packages.txt --path-to-airflow-svn "${PATH_TO_AIRFLOW_SVN}"
```

After the above command completes you can build `Dockerfile.pmc` to trigger an installation of each provider
package and verify the correct versions are installed:

```shell script
docker build -f Dockerfile.pmc --tag local/airflow .
docker run --rm --entrypoint "airflow" local/airflow info
docker image rm local/airflow
```

### Reproducible package builds checks

For Provider distributions we introduced a reproducible build mechanism - which means that whoever wants
to use sources of Airflow from the release tag, can reproducibly build the same "wheel" and "sdist"
packages as the release manager and they will be byte-by-byte identical, which makes them easy to
verify - if they came from the same sources. This build is only done using released dependencies
from PyPI and source code in our repository - no other binary dependencies are used during the build
process and if the packages produced are byte-by-byte identical with the one we create from tagged sources
it means that the build has a verified provenance.

How to verify it:

1) Change directory to where your airflow sources are checked out. It must be a plain `git clone`,
not a `git worktree`: Breeze refuses to build provider sdists from a worktree, because flit does not
recognise one and would silently produce incomplete sdists.

```shell
cd "$AIRFLOW_REPO_ROOT"
```

2) Check out the ``providers/YYYY-MM-DD`` tag:

```shell
git fetch upstream --tags
git checkout providers/${RELEASE_DATE}
git verify-tag providers/${RELEASE_DATE}
```

Wave tags are protected on `apache/airflow`, so they are never moved: a re-cut wave gets a new date
and a new tag. `git verify-tag` needs the release manager's key in your keyring. GitHub's own check
of the tag signature is a quick cross-check:
`gh api "repos/apache/airflow/git/tags/$(git rev-parse providers/${RELEASE_DATE})" --jq .verification`.

3) Remove all the packages you have in dist folder

```shell
rm -rf dist/*
```

4) Check which flit version the release manager built the wheels with, and which one Breeze locks at
the tag. `flit build` runs without build isolation, so the flit installed in Breeze's environment -
not the `flit_core==` pin in the providers' `pyproject.toml` - builds the packages, and it writes its
version into the `Generator:` line of every wheel's `WHEEL` file. A different flit version produces
wheels that differ only in that line (and in its hash in `RECORD`).

```shell
for i in ${PATH_TO_AIRFLOW_SVN}/providers/${RELEASE_DATE}/*.whl
do
  unzip -p "$i" '*.dist-info/WHEEL' | grep Generator
done | sort | uniq -c
grep -A1 '^name = "flit"$' dev/breeze/uv.lock
```

5) Build the packages using checked out sources.

If the `Generator:` version matches the `flit` version in `dev/breeze/uv.lock`, build with the
`breeze` shim installed by `scripts/tools/setup_breeze` - it runs Breeze with the dependencies locked
at the checked-out tag:

```shell
breeze release-management prepare-provider-distributions --include-removed-providers --distribution-format both --version-suffix ""
breeze release-management prepare-tarball --tarball-type apache_airflow_providers --version "${RELEASE_DATE}"
```

A few providers (`edge3` and `fab` in the 2026-12-20 wave) are built with hatch, which writes its
configuration under your user directory (`~/Library/Application Support/hatch` on macOS). Where it
cannot (a locked-down account, a sandbox), their build fails. Point hatch at writable locations
first; the config file must exist, and an empty one works:

```shell
export HATCH_CONFIG="${TMPDIR:-/tmp}/hatch/config.toml" HATCH_DATA_DIR="${TMPDIR:-/tmp}/hatch/data" \
  HATCH_CACHE_DIR="${TMPDIR:-/tmp}/hatch/cache"
mkdir -p "${HATCH_DATA_DIR}" "${HATCH_CACHE_DIR}" && touch "${HATCH_CONFIG}"
```

If they differ, build with a Breeze environment pinned to the release manager's flit version.
`uv run --with flit==...` does not override the locked version, so use a separate virtualenv:

```shell
export FLIT_VERSION=4.0.2  # the version from the Generator: line
uv venv /tmp/breeze-flit
uv pip install --python /tmp/breeze-flit/bin/python -e ./dev/breeze "flit==${FLIT_VERSION}" "flit-core==${FLIT_VERSION}"
/tmp/breeze-flit/bin/breeze release-management prepare-provider-distributions --include-removed-providers --distribution-format both --version-suffix ""
/tmp/breeze-flit/bin/breeze release-management prepare-tarball --tarball-type apache_airflow_providers --version "${RELEASE_DATE}"
```

6) Switch to the folder where you checked out the SVN dev files, or downloaded them from ATR

```shell
cd ${PATH_TO_AIRFLOW_SVN}/providers/${RELEASE_DATE}
```

7) Compare the packages in SVN to the ones you just built

```shell
for i in *.tar.gz *.whl
do
  echo -n "$i:"; diff $i ${AIRFLOW_REPO_ROOT}/dist/$i && echo "No diff found"
done
```

You should see output similar to:

```
apache_airflow_providers_amazon-8.12.0.tar.gz:No diff found
apache_airflow_providers_apache_impala-1.2.1.tar.gz:No diff found
apache_airflow_providers_atlassian_jira-2.3.0.tar.gz:No diff found
apache_airflow_providers_cncf_kubernetes-7.10.0.tar.gz:No diff found
apache_airflow_providers_common_io-1.1.0.tar.gz:No diff found
apache_airflow_providers_common_sql-1.8.1.tar.gz:No diff found
apache_airflow_providers_databricks-5.0.1.tar.gz:No diff found
apache_airflow_providers_dbt_cloud-3.4.1.tar.gz:No diff found
apache_airflow_providers_docker-3.8.2.tar.gz:No diff found
apache_airflow_providers_elasticsearch-5.2.0.tar.gz:No diff found
apache_airflow_providers_google-10.12.0.tar.gz:No diff found
apache_airflow_providers_microsoft_azure-8.3.0.tar.gz:No diff found
apache_airflow_providers_odbc-4.2.0.tar.gz:No diff found
apache_airflow_providers_openai-1.0.1.tar.gz:No diff found
apache_airflow_providers_opsgenie-5.3.0.tar.gz:No diff found
apache_airflow_providers_papermill-3.5.0.tar.gz:No diff found
apache_airflow_providers_redis-3.4.1.tar.gz:No diff found
apache_airflow_providers_snowflake-5.1.2.tar.gz:No diff found
apache_airflow_providers_trino-5.4.1.tar.gz:No diff found
apache_airflow_providers_amazon-8.12.0-py3-none-any.whl:No diff found
apache_airflow_providers_apache_impala-1.2.1-py3-none-any.whl:No diff found
apache_airflow_providers_atlassian_jira-2.3.0-py3-none-any.whl:No diff found
apache_airflow_providers_cncf_kubernetes-7.10.0-py3-none-any.whl:No diff found
apache_airflow_providers_common_io-1.1.0-py3-none-any.whl:No diff found
apache_airflow_providers_common_sql-1.8.1-py3-none-any.whl:No diff found
apache_airflow_providers_databricks-5.0.1-py3-none-any.whl:No diff found
apache_airflow_providers_dbt_cloud-3.4.1-py3-none-any.whl:No diff found
apache_airflow_providers_docker-3.8.2-py3-none-any.whl:No diff found
apache_airflow_providers_elasticsearch-5.2.0-py3-none-any.whl:No diff found
apache_airflow_providers_google-10.12.0-py3-none-any.whl:No diff found
apache_airflow_providers_microsoft_azure-8.3.0-py3-none-any.whl:No diff found
apache_airflow_providers_odbc-4.2.0-py3-none-any.whl:No diff found
apache_airflow_providers_openai-1.0.1-py3-none-any.whl:No diff found
apache_airflow_providers_opsgenie-5.3.0-py3-none-any.whl:No diff found
apache_airflow_providers_papermill-3.5.0-py3-none-any.whl:No diff found
apache_airflow_providers_redis-3.4.1-py3-none-any.whl:No diff found
apache_airflow_providers_snowflake-5.1.2-py3-none-any.whl:No diff found
apache_airflow_providers_trino-5.4.1-py3-none-any.whl:No diff found
```

### Comparing the voted packages with the PyPI candidates (optional)

The `rcN` packages on PyPI are built separately from the voted ones, so they can never be
byte-identical with them. They should still hold the same code. The only intended differences are
the candidate version itself (in the file names, the `.dist-info` folder name and `METADATA`), the
`rcN` added to the minimum `apache-airflow` and provider versions in `Requires-Dist` (and in the
sdist's `pyproject.toml`), and `Project-URL` documentation links that point to
`airflow.staged.apache.org` instead of `airflow.apache.org`. To check one provider:

```shell script
PROVIDER=amazon VERSION=9.43.0 RC=rc1
# A new directory each time: files left from an earlier comparison could hide a missing file
CMP_DIR="$(mktemp -d)"
pip download --no-deps --only-binary :all: -d "${CMP_DIR}" \
  "apache-airflow-providers-${PROVIDER//_/-}==${VERSION}${RC}"
unzip -q "${PATH_TO_AIRFLOW_SVN}/providers/${RELEASE_DATE}/apache_airflow_providers_${PROVIDER}-${VERSION}-py3-none-any.whl" -d "${CMP_DIR}/voted"
unzip -q "${CMP_DIR}/apache_airflow_providers_${PROVIDER}-${VERSION}${RC}-py3-none-any.whl" -d "${CMP_DIR}/pypi"
diff -r "${CMP_DIR}/voted/airflow" "${CMP_DIR}/pypi/airflow" && echo "Same code"
```

The 2026-12-20 wave matched for all 90 packages once those differences were set aside.

### Licence check

This can be done with the Apache RAT tool.

Download the latest jar from https://creadur.apache.org/rat/download_rat.cgi (unpack the binary, the jar is inside)

You can run this command to do it for you (including checksum verification for your own security):

```shell script
# Checksum value is taken from https://downloads.apache.org/creadur/apache-rat-0.18/apache-rat-0.18-bin.tar.gz.sha512
wget -q https://archive.apache.org/dist/creadur/apache-rat-0.18/apache-rat-0.18-bin.tar.gz -O /tmp/apache-rat-0.18-bin.tar.gz
echo "315b16536526838237c42b5e6b613d29adc77e25a6e44a866b2b7f8b162e03d3629d49c9faea86ceb864a36b2c42838b8ce43d6f2db544e961f2259e242748f4  /tmp/apache-rat-0.18-bin.tar.gz" | sha512sum -c -
tar -xzf /tmp/apache-rat-0.18-bin.tar.gz -C /tmp
```

Unpack the release source archive (the `<package + version>-source.tar.gz` file) to a folder

```shell script
rm -rf /tmp/apache-airflow-providers-src && mkdir -p /tmp/apache-airflow-providers-src && tar -xzf ${PATH_TO_AIRFLOW_SVN}/providers/${RELEASE_DATE}/apache_airflow_providers-*-source.tar.gz --strip-components 1 -C /tmp/apache-airflow-providers-src
```

Run the check:

```shell script
cp ${AIRFLOW_REPO_ROOT}/.rat-excludes /tmp/apache-airflow-providers-src/.rat-excludes
java -jar /tmp/apache-rat-0.18/apache-rat-0.18.jar --input-exclude-file /tmp/apache-airflow-providers-src/.rat-excludes /tmp/apache-airflow-providers-src/ | grep -E "! |INFO: "
```

You should see no files reported as Unknown or with wrong licence and summary of the check similar to:

```
INFO: Apache Creadur RAT 0.18 (Apache Software Foundation)
INFO: Excluding patterns: .git-blame-ignore-revs, .github/*, .git ...
INFO: Excluding MISC collection.
INFO: Excluding HIDDEN_DIR collection.
SLF4J(W): No SLF4J providers were found.
SLF4J(W): Defaulting to no-operation (NOP) logger implementation
SLF4J(W): See https://www.slf4j.org/codes.html#noProviders for further details.
INFO: RAT summary:
INFO:   Approved:  15615
INFO:   Archives:  2
INFO:   Binaries:  813
INFO:   Document types:  5
INFO:   Ignored:  2392
INFO:   License categories:  2
INFO:   License names:  2
INFO:   Notices:  216
INFO:   Standards:  15609
INFO:   Unapproved:  0
INFO:   Unknown:  0
```

There should be no files reported as Unknown or Unapproved. The files that are unknown or unapproved should be shown with a line starting with `!`.

For example:

```
! Unapproved:         1    A count of unapproved licenses.
! /CODE_OF_CONDUCT.md
```

### Signature check

Make sure you have imported into your GPG the PGP key of the person signing the release. You can find the valid keys in
[KEYS](https://dist.apache.org/repos/dist/release/airflow/KEYS).

Download the KEYS file from the above link and save it locally.

You can import the whole KEYS file into gpg by running the following command:

```shell script
wget https://dist.apache.org/repos/dist/release/airflow/KEYS
gpg --import KEYS
```

You can also import the keys individually from a keyserver. The below one uses Kaxil's key and
retrieves it from the default GPG keyserver
[OpenPGP.org](https://keys.openpgp.org):

```shell script
gpg --keyserver keys.openpgp.org --receive-keys CDE15C6E4D3A8EC4ECF4BA4B6674E08AD7DE406F
```

You should choose to import the key when asked.

Note that by being default, the OpenPGP server tends to be overloaded often and might respond with
errors or timeouts. Many of the release managers also uploaded their keys to the
[GNUPG.net](https://keys.gnupg.net) keyserver, and you can retrieve it from there.

```shell script
gpg --keyserver keys.gnupg.net --receive-keys CDE15C6E4D3A8EC4ECF4BA4B6674E08AD7DE406F
```

Once you have the keys, the signatures can be verified by running this:

```shell
cd ${PATH_TO_AIRFLOW_SVN}/providers/${RELEASE_DATE}
```

```shell script
for i in *.asc
do
   echo -e "Checking $i\n"; gpg --verify $i
done
```

This should produce results similar to the below. The "Good signature from ..." is indication
that the signatures are correct. Do not worry about the "not certified with a trusted signature"
warning. Most of the certificates used by release managers are self-signed, and that's why you get this
warning. By importing the key either from the server in the previous step or from the
[KEYS](https://dist.apache.org/repos/dist/release/airflow/KEYS) page, you know that
this is a valid key already.  To suppress the warning you may edit the key's trust level
by running `gpg --edit-key <key id> trust` and entering `5` to assign trust level `ultimate`.

```
Checking apache_airflow_providers-2025-11-03-source.tar.gz.asc

gpg: assuming signed data in 'apache_airflow_providers-2025-11-03-source.tar.gz'
gpg: Signature made Mon 03 Nov 2025 09:30:25 CET
gpg:                using EDDSA key 0B63993D3B84EE3E2EBB984B2A454DAA1E6A437B
gpg:                issuer "eladkal@apache.org"
gpg: Good signature from "Elad Kalif <eladkal@apache.org>" [unknown]
gpg: WARNING: The key's User ID is not certified with a trusted signature!
gpg:          There is no indication that the signature belongs to the owner.
Primary key fingerprint: 0B63 993D 3B84 EE3E 2EBB  984B 2A45 4DAA 1E6A 437B
Checking apache_airflow_providers_edge3-1.4.1-py3-none-any.whl.asc

gpg: assuming signed data in 'apache_airflow_providers_edge3-1.4.1-py3-none-any.whl'
gpg: Signature made Mon 03 Nov 2025 09:30:24 CET
gpg:                using EDDSA key 0B63993D3B84EE3E2EBB984B2A454DAA1E6A437B
gpg:                issuer "eladkal@apache.org"
gpg: Good signature from "Elad Kalif <eladkal@apache.org>" [unknown]
gpg: WARNING: The key's User ID is not certified with a trusted signature!
gpg:          There is no indication that the signature belongs to the owner.
Primary key fingerprint: 0B63 993D 3B84 EE3E 2EBB  984B 2A45 4DAA 1E6A 437B
Checking apache_airflow_providers_edge3-1.4.1.tar.gz.asc

gpg: assuming signed data in 'apache_airflow_providers_edge3-1.4.1.tar.gz'
gpg: Signature made Mon 03 Nov 2025 09:30:24 CET
gpg:                using EDDSA key 0B63993D3B84EE3E2EBB984B2A454DAA1E6A437B
gpg:                issuer "eladkal@apache.org"
gpg: Good signature from "Elad Kalif <eladkal@apache.org>" [unknown]
gpg: WARNING: The key's User ID is not certified with a trusted signature!
gpg:          There is no indication that the signature belongs to the owner.
Primary key fingerprint: 0B63 993D 3B84 EE3E 2EBB  984B 2A45 4DAA 1E6A 437B
⌁0% [jarek:~/code/asf-dist/dev/airflow/providers] dist ‡ for i in *.sha512

```

### SHA512 check

Run this:

```shell script
for i in *.sha512
do
    echo "Checking $i"; shasum -a 512 `basename $i .sha512 ` | diff - $i
done
```

You should get output similar to:

```
Checking apache_airflow_providers-2025-11-03-source.tar.gz.sha512
Checking apache_airflow_providers_edge3-1.4.1-py3-none-any.whl.sha512
Checking apache_airflow_providers_edge3-1.4.1.tar.gz.sha512
...
```

## Verify the release candidate by Contributors

This can be done (and we encourage to) by any of the Contributors. In fact, it's best if the
actual users of Apache Airflow test it in their own staging/test installations. Each release candidate
is available on PyPI apart from SVN packages, so everyone should be able to install
the release candidate version.

Breeze allows you to easily install and run pre-release candidates by following simple instructions
described in
[Manually testing release candidate packages](https://github.com/apache/airflow/blob/main/contributing-docs/testing/testing_packages.rst)

But you can use any of the installation methods you prefer (you can even install it via the binary wheels
downloaded from the SVN).

For values for <provider>==<VERSION>rc<X>, refer to the PR/email from Release Manager. For example, in order to test keycloak provider, [PR-60496](https://github.com/apache/airflow/issues/60496) lists ""Provider keycloak: 0.5.0rc1". Hence use "apache-airflow-providers-keycloak==0.5.0rc1" in below steps.

### Testing with an AI agent

If you work with an AI agent that uses [Apache Magpie](https://github.com/apache/magpie), its
`release-verify-rc` skill follows the Airflow procedure in
[`.apache-magpie-overrides/release-verify-rc.md`](../.apache-magpie-overrides/release-verify-rc.md).
Ask it to check your own changes in the release candidate, or to test the wave: every change in the
testing issue that can run locally, whoever wrote it. The agent picks the changes it can test, downloads
the RC distributions from PyPI, writes a check for each change, and hands you one Breeze command to run.
When the checks pass, it drafts the comment for the testing issue and the ticked boxes. Nothing is posted
until you approve it. Please test and tick your own changes first. If you also tested someone else's
change, you can tick their box as well, and your comment says how you tested it.

### Installing in your local virtualenv

You have to make sure you have Airflow 3* installed in your PIP virtualenv
(the version you want to install providers with).

```shell
pip install apache-airflow-providers-<provider>==<VERSION>rc<X>
```

### Installing with Breeze

You can use any Airflow 3.X.Y version, like 3.2.0, to install specific version for testing, using breeze.

```shell
breeze start-airflow --use-airflow-version 3.1.3 --python 3.11 --backend postgres \
    --load-example-dags --load-default-connections
```

After you are in Breeze:

```shell
pip install apache-airflow-providers-<provider>==<VERSION>rc<X>
```

NOTE! After installing the provider package, restart the Airflow components so the new provider is loaded.
If you started Breeze with `breeze start-airflow`, in the terminal multiplexer (mprocs or tmux)
use the keyboard shortcuts to **stop** and then **start** each managed component:
**scheduler**, **api_server**, **triggerer**, and **dag_processor**.

### Building your own docker image

If you prefer to build your own image, you can also use the official image and PyPI packages to test
Provider distributions. This is especially helpful when you want to test integrations, but you need to install
additional tools. Below is an example Dockerfile, which installs providers for Google. Please note, these
version numbers are arbitrary. You'll need to substitute the proper version numbers when running this
yourself.

```dockerfile
FROM apache/airflow:3.1.3
RUN pip install  --user apache-airflow-providers-google==18.1.0.rc1

USER ${AIRFLOW_UID}
```

To build an image build and run a shell, run:

```shell script
docker build . --tag my-image:0.0.1
docker run  -ti \
    --rm \
    -v "$PWD/data:/opt/airflow/" \
    -v "$PWD/keys/:/keys/" \
    -p 8080:8080 \
    -e AIRFLOW__CORE__LOAD_EXAMPLES=True \
    my-image:0.0.1 bash
```

### Additional Verification

Once you install and run Airflow, you can perform any verification you see as necessary to check
that the Airflow works as you expected.


# Publish release

```shell script
export RELEASE_DATE=<YYYY-MM-DD>
export RELEASE_MANAGER_NAME="RELEASE_MANAGER_NAME"
echo "prepare release date is ${RELEASE_DATE}"
```

## Summarize the voting for the Apache Airflow release

Once the vote has been passed, you will need to send a result vote to dev@airflow.apache.org:

> [!NOTE]
> A Delegate may send this `[RESULT][VOTE]` email under the [delegated
> process](#delegating-release-duties-to-a-non-pmc-committer), but only after confirming at least 3
> binding `+1` votes from PMC members are already present in the vote thread — the email reports a
> decision the PMC has already made, it does not make that decision.

In both subject and message update DATE OF RELEASE, FIRST/LAST NAMES and numbers. List the
voters as follows:

* Binding `+1` votes are listed by name only. The heading already says they are binding, so do not
  add `(binding)` after each name.
* Non-binding `+1` votes for specific providers go in a separate list, with the providers in
  brackets after the voter's name. A vote counts for specific providers only when its vote line
  names them, for example `+1 (non-binding) for amazon and google`. A plain `+1` goes in the main
  non-binding list, even when the voter adds that they only tested their own changes.
* For every excluded provider, tally its `-1` votes, both binding and non-binding, with the voters'
  names. Leave out a part whose count is zero.

Remove each optional part of the message that does not apply. In case some providers were excluded,
explain why they were excluded and what is the plan for them. There are two options for releasing
the next RC candidates:

* They will be released as an ad-hoc release with accelerated vote
  period on their own (when there are not many changes to other providers in the meantime and when
  we have a small bugfix for the providers that we want to release quickly.

* They will be included together with the next wave of releases (our tooling
  supports automated calculation of RC version for candidates for the next wave of releases that
  already had earlier RCs.

Email subject:

```
cat <<EOF
[RESULT][VOTE] Airflow Providers - release preparation date ${RELEASE_DATE}
EOF
```

Email content:

```
cat <<EOF
Hello,

Apache Airflow Providers prepared on ${RELEASE_DATE} have been accepted.

3 "+1" binding votes received:
- FIRST LAST NAME
- FIRST LAST NAME
- FIRST LAST NAME

2 "+1" non-binding votes received:
- FIRST LAST NAME
- FIRST LAST NAME

[optional] 1 "+1" non-binding vote received for specific providers:
- FIRST LAST NAME (PROVIDER, PROVIDER)

[optional] "-1" votes received for specific providers:
- PROVIDER: 1 binding (FIRST LAST NAME), 1 non-binding (FIRST LAST NAME)
- PROVIDER: 1 binding (FIRST LAST NAME)

[optional] The providers PROVIDER, PROVIDER have been excluded from the release.
This is due to REASON HERE.
The next RC candidates for those providers will be released [in the next wave
of providers] or [as an ad-hoc release on their own with accelerated vote period].

Vote thread: https://lists.apache.org/thread/cs6mcvpn2lk9w2p4oz43t20z3fg5nl7l

I'll continue with the release process, and the release announcement will follow shortly.

Cheers,
${RELEASE_MANAGER_NAME}
EOF
```

## Publish release to SVN

> [!NOTE]
> Under the [delegated process](#delegating-release-duties-to-a-non-pmc-committer) this step is
> owned by the **PMC member** — moving artifacts into `dist/release` requires PMC write karma that a
> non-PMC Delegate does not have (see the ownership table). The Delegate should have already
> confirmed the vote passed and, if helpful, staged the exact `svn cp`/`clean-old-provider-artifacts`
> commands below for the PMC member to run.

If the candidate was [staged in ATR](#stage-the-candidate-in-atr-instead), it is not in `dist/dev`, so
follow [Publish a wave voted on in ATR](#publish-a-wave-voted-on-in-atr) instead of the commands below.

The best way of doing this is to svn cp  between the two repos (this avoids having to upload the binaries
again, and gives a clearer history in the svn commit logs.

We also need to archive older releases before copying the new ones
[Release policy](http://www.apache.org/legal/release-policy.html#when-to-archive)

```bash
cd "<ROOT_OF_YOUR_AIRFLOW_REPO>"
# Set AIRFLOW_REPO_ROOT to the path of your git repo
export AIRFLOW_REPO_ROOT="$(pwd -P)"

# Go the folder where you have checked out the release repo from SVN
# Make sure this is direct directory and a symbolic link
# Otherwise 'svn mv' errors out if it is with "E200033: Another process is blocking the working copy database
# Assuming that your `asf-dist` is checked out in the same folder as airflow:
cd ..

export ASF_DIST_PARENT="$(pwd -P)"
# make sure physical path is used, in case original directory is symbolically linked
cd "${ASF_DIST_PARENT}"

# or clone it if it's not done yet
[ -d asf-dist ] || svn checkout --depth=immediates https://dist.apache.org/repos/dist asf-dist
# Update to latest version
svn update --set-depth=infinity asf-dist/dev/airflow asf-dist/release/airflow

SOURCE_DIR="${ASF_DIST_PARENT}/asf-dist/dev/airflow/providers/${RELEASE_DATE}"

# If some packages have been excluded, remove them now
# Check the packages are there (replace <provider> with the name of the provider that you remove)
ls ${SOURCE_DIR}/*<provider>*
# Remove them
svn rm ${SOURCE_DIR}/*<provider>*

# All latest releases are kept in this providers folder without version sub-folder
cd "${ASF_DIST_PARENT}/asf-dist/release/airflow/providers"

# Copy your providers with the target name to dist directory and to SVN
rm -rf "${AIRFLOW_REPO_ROOT}"/dist/*

for file in "${SOURCE_DIR}"/*
do
 base_file=$(basename ${file})
 cp -v "${file}" "${AIRFLOW_REPO_ROOT}/dist/${base_file//rc[0-9]/}"
 svn mv "${file}" "${base_file//rc[0-9]/}"
done

# The svn mv loop empties the wave's folder in dist/dev but leaves the folder itself behind.
# Remove it, so it goes away in the same commit as the release. The ls must print nothing:
# a file left there was neither released nor removed above, so look at it before going on.
ls -A "${SOURCE_DIR}"
svn rm "${SOURCE_DIR}"

# Check which old packages will be removed using dry run
breeze release-management clean-old-provider-artifacts --directory $(pwd -P) --dry-run

# Remove those packages
breeze release-management clean-old-provider-artifacts --directory $(pwd -P)

# You need to do go to the asf-dist directory in order to commit both dev and release together
cd ${ASF_DIST_PARENT}/asf-dist
# Commit to SVN
svn commit -m "Release Airflow Providers on $(date "+%Y-%m-%d%n"): release preparation date ${RELEASE_DATE}"
```

Verify that the packages appear in
[providers](https://dist.apache.org/repos/dist/release/airflow/providers) and the (always first)
`apache_airflow_providers-RELEASE_DATE-source.tar.gz` file should have the right RELEASE_DATE.
The wave's folder should be gone from
[dist/dev](https://dist.apache.org/repos/dist/dev/airflow/providers/).

You are expected to see all latest versions of providers.
The ones you are about to release (with new version) and the ones that are not part of the current release.

Troubleshoot:
In case that while viewing the packages in dist/release you see that a provider has files from current version and release version it probably means that you wanted to exclude the new version of provider from release but didn't remove all providers files as expected in previous step.
Since you already commit to SVN you need to recover files from previous version with svn copy (svn merge will not work since you don't have copy of the file locally)
for example:

```
svn copy https://dist.apache.org/repos/dist/release/airflow/providers/apache_airflow_providers_docker-3.4.0-py3-none-any.whl@59404
https://dist.apache.org/repos/dist/release/airflow/providers/apache_airflow_providers_docker-3.4.0-py3-none-any.whl
```

Where `59404` is the revision we want to copy the file from. Then you can commit again.
You can also add  `-m "undeleted file"` to the `svn copy` to commit in 1 step.

Then remove from svn the files of the new provider version that you wanted to exclude from release.
If you had this issue you will need also to make adjustments in the next step to remove the provider from listed in twine check.
This is simply by removing the relevant files locally.

### Publish a wave voted on in ATR

How to publish depends on whether any provider was excluded during the vote. ATR can only publish
everything that was voted on
([apache/tooling-trusted-releases#2005](https://github.com/apache/tooling-trusted-releases/issues/2005)):

* No provider was excluded: [publish from ATR](#no-provider-was-excluded-publish-from-atr).
* Some providers were excluded:
  [commit the accepted files by hand](#some-providers-were-excluded-commit-the-files-by-hand).

In both cases, do this before you resolve the vote:
[download the voted files from ATR](#getting-the-files-from-atr) into an empty folder, and run the
[signature check](#signature-check) and the [SHA512 check](#sha512-check) on them. Then, from your
Airflow checkout:

```shell script
export AIRFLOW_REPO_ROOT="$(pwd -P)"
SOURCE_DIR="${PATH_TO_AIRFLOW_SVN}/providers/${RELEASE_DATE}"

# If some providers have been excluded, remove their files now. Check the list first
# (replace <provider> with the provider id, with underscores, for example apache_livy)
ls "${SOURCE_DIR}"/apache_airflow_providers_<provider>-*
rm "${SOURCE_DIR}"/apache_airflow_providers_<provider>-*

# dist/ can still hold the rcN packages from tagging the candidates. Replace them with the voted files:
# the final tags are made from the wheels in dist/
rm -rf "${AIRFLOW_REPO_ROOT}"/dist/*
cp "${SOURCE_DIR}"/* "${AIRFLOW_REPO_ROOT}/dist/"
```

#### No provider was excluded: publish from ATR

These steps follow the ATR documentation. No providers wave has been published this way yet, so check
each result.

1. Resolve the vote as passed with `atr vote resolve airflow-providers ${RELEASE_DATE} passed`. ATR
   replies to the vote thread with the result, so do not send a second `[RESULT][VOTE]` email.
2. Publish the files to `dist/release` from
   `https://releases.apache.org/finish/airflow-providers/${RELEASE_DATE}`. Before you confirm, check
   that "Publish location" is `providers` and that the full path shown below it is
   `dist/release/airflow/providers/`. ATR's own default is a new folder for each version, and a wrong
   location cannot be fixed by moving the files, because
   [ATR does not follow moved files](https://github.com/apache/tooling-trusted-releases/blob/main/atr/docs/promoting-to-release.md#choosing-the-published-layout).
3. Check the published files and remove the old packages, from your Airflow checkout, in the same
   terminal as above:

```shell script
cd ..
export ASF_DIST_PARENT="$(pwd -P)"
[ -d asf-dist ] || svn checkout --depth=immediates https://dist.apache.org/repos/dist asf-dist
svn update --set-depth=infinity asf-dist/release/airflow

cd "${ASF_DIST_PARENT}/asf-dist/release/airflow/providers"
# This must print nothing: every voted file is published and identical
diff -rq "${SOURCE_DIR}" . | grep -v '^Only in \.'

# Check which old packages will be removed using dry run, then remove them
breeze release-management clean-old-provider-artifacts --directory "$(pwd -P)" --dry-run
breeze release-management clean-old-provider-artifacts --directory "$(pwd -P)"

svn commit -m "Remove provider packages replaced by the ${RELEASE_DATE} wave"
cd "${AIRFLOW_REPO_ROOT}"
```

When you reach [Notify developers of release](#notify-developers-of-release), either announce with
`atr announce` or send the email yourself, not both: `atr announce` always sends an email.

Keep "Auto archive prior release" off, both when you start the release in ATR and when you announce it.
It
[archives the whole previous wave](https://github.com/apache/tooling-trusted-releases/blob/main/atr/docs/archiving-and-lifecycle.md#archiving-the-prior-release-automatically),
which still holds the latest version of every provider that is not in the new one.
`clean-old-provider-artifacts` removes old packages for each provider separately instead.

#### Some providers were excluded: commit the files by hand

This is how the 2026-12-20 wave was published. Once the vote has passed on the dev list and you have
downloaded the voted files, cancel the vote in ATR. Do not resolve it as passed, because ATR would then
expect to publish the whole candidate itself. Cancelling only takes the release out of ATR: the vote on
the dev list still stands, so send the `[RESULT][VOTE]` email yourself, as
[described above](#summarize-the-voting-for-the-apache-airflow-release). Then, from your Airflow
checkout, in the same terminal as above:

```shell script
cd ..
export ASF_DIST_PARENT="$(pwd -P)"
[ -d asf-dist ] || svn checkout --depth=immediates https://dist.apache.org/repos/dist asf-dist
svn update --set-depth=infinity asf-dist/release/airflow

cd "${ASF_DIST_PARENT}/asf-dist/release/airflow/providers"
cp "${SOURCE_DIR}"/* .
svn add --force .
# Both numbers must be the same
svn status | grep -c '^A'
ls "${SOURCE_DIR}" | wc -l

# Check which old packages will be removed using dry run, then remove them
breeze release-management clean-old-provider-artifacts --directory "$(pwd -P)" --dry-run
breeze release-management clean-old-provider-artifacts --directory "$(pwd -P)"

svn commit -m "Release Airflow Providers on $(date "+%Y-%m-%d"): release preparation date ${RELEASE_DATE}"
cd "${AIRFLOW_REPO_ROOT}"
```

Leave the excluded providers out of the list of distributions to publish to PyPI.

#### After publishing an ATR wave

Verify the packages in [providers](https://dist.apache.org/repos/dist/release/airflow/providers) as
above. There is no folder to remove from `dist/dev`. The rest of the release is the same as for a wave
staged in `dist/dev`.

## Publish the packages to PyPI

> [!NOTE]
> Under the [delegated process](#delegating-release-duties-to-a-non-pmc-committer) this final PyPI
> upload is owned by the **PMC member**, using the same trusted publishing identity as the RC upload
> — it is not delegated.

Once trusted publishing is set up, publish with the [PyPI publish
workflow](#publish-with-the-pypi-publish-workflow) with `release_type=final` instead: it rebuilds the
distributions from the wave tag, checks that they are identical to the voted files in SVN, and
publishes the SVN files. Then download `files/packages.txt` for the announcement as in [After the
publish run passes](#after-the-publish-run-passes), with `final` in place of `rc` in the artifact
name. Skip the download into `dist/`: the SVN step above, or its
[ATR variant](#publish-a-wave-voted-on-in-atr), already put the final files there for the final tags.
Otherwise, upload them with a token as follows.

By that time the packages should be in your dist folder.

```shell script
cd "$AIRFLOW_REPO_ROOT"
git checkout providers/${RELEASE_DATE}
```

example `git checkout providers/2025-10-31`

Note you probably will see message `You are in 'detached HEAD' state.`
This is expected, the RC tag is most likely behind the main branch.

* Remove source artifact:

```shell script
rm dist/apache_airflow_providers-${RELEASE_DATE}-source.tar.gz
```

* Verify the artifacts that would be uploaded:

```shell script
twine check ${AIRFLOW_REPO_ROOT}/dist/*.whl ${AIRFLOW_REPO_ROOT}/dist/*.tar.gz
```

* Configure a short-lived PyPI token for this upload only. **Until Trusted
  Publishing is deployed for the Airflow provider distributions on PyPI**,
  the recommended practice is:

  1. Create the token immediately before uploading, at
     [Account settings → API tokens → "Add API token"](https://pypi.org/manage/account/token/). Name
     it after the wave (e.g. `airflow-providers-2026-08-25-final`) so you can find it again to delete it.
  2. **Scope caveat:** a token can only be scoped to a single project and a wave publishes several,
     so pick "Entire account (all projects)". That is acceptable **only if** you treat it as
     single-use and delete it immediately after the upload. Never keep an all-projects token on disk
     longer than the upload itself.
  3. Copy the `pypi-...` value, PyPI shows it only once. Pass it to twine in the environment rather
     than in `~/.pypirc`, so that nothing is written to disk and any `.pypirc` you already have for
     your own projects is left alone:

     ```shell script
     export TWINE_USERNAME=__token__
     read -rs TWINE_PASSWORD && export TWINE_PASSWORD  # paste the token, press Enter
     ```

     When an agent or a script without a terminal runs the upload, use `secret-prompt` instead, as
     described in the [release candidate upload](#publish-the-regular-distributions-to-pypi-release-candidates).

  4. Run the upload (below).
  5. **Delete the token** at
     [Account settings → API tokens](https://pypi.org/manage/account/#api-tokens) and run
     `unset TWINE_USERNAME TWINE_PASSWORD`.

  This is a defence-in-depth practice: the RM machine becomes a one-time
  release vehicle, not a persistent point of compromise.

* Upload the packages to PyPI. Only the provider wheels and sdists are uploaded — the ASF
  `-source.tar.gz` tarball and the `.asc`/`.sha512` files are SVN-only. The PyPI URLs twine prints
  are extracted (sorted, de-duplicated) into `files/packages.txt` for the announcement message; both
  files land in `files/` (git-ignored):

```shell script
mkdir -p "${AIRFLOW_REPO_ROOT}/files"
# COLUMNS=200 stops rich (twine's printer) from wrapping long URLs when stdout is a pipe.
COLUMNS=200 twine upload -r pypi ${AIRFLOW_REPO_ROOT}/dist/*.whl \
  $(ls ${AIRFLOW_REPO_ROOT}/dist/*.tar.gz | grep -v -- '-source.tar.gz') 2>&1 \
  | tee "${AIRFLOW_REPO_ROOT}/files/twine-upload.log"
# Only trust packages.txt if the upload above succeeded (PIPESTATUS[0] == 0):
grep -oE 'https://pypi\.org/project/[^[:space:]]+' "${AIRFLOW_REPO_ROOT}/files/twine-upload.log" \
  | sort -u > "${AIRFLOW_REPO_ROOT}/files/packages.txt"
```

* Confirm that the packages are available under the links printed. The sorted list is saved in
  `files/packages.txt` for the announcement message.


## Add the final release tag in git

These instructions assume the standard remote naming convention
(`upstream` → `apache/airflow`, `origin` → your fork — see
[`contributing-docs/10_working_with_git.rst`](../contributing-docs/10_working_with_git.rst#git-remote-naming-conventions)).
`breeze release-management tag-providers` auto-detects which of your remotes points
at `apache/airflow`, so it also works for release-manager setups where the
apache/airflow clone is configured as `origin`. Set tags for the providers in the
repository.

By default (`--clean-tags`), the command recreates tags that already exist and force-pushes them, so
you can re-run it after a failed push. Don't re-run it after a successful push: it would replace every
published tag with a new tag object and change the tag dates that the provider metadata uses as release
dates. Pass `--no-clean-tags` (or set `CLEAN_TAGS=false`) to make it stop at the first tag that already
exists locally.

As when [pushing the RC tags](#push-the-rc-tags), check out the wave tag first — `tag-providers`
tags `HEAD`, so the final tags must be created from the wave commit and not from whatever the
checkout happens to be on. It takes the versions from the wheels in `dist/`, so `dist/` must hold the
final wheels: with the `rcN` ones it would recreate the RC tags.

```shell script
git checkout providers/${RELEASE_DATE}
# Both SHAs printed here must be identical before you tag
git rev-parse HEAD "providers/${RELEASE_DATE}^{commit}"
# This must print nothing
ls dist | grep -E 'rc[0-9]+-py3'
breeze release-management tag-providers --release-date ${RELEASE_DATE}
```

Then confirm each pushed tag resolves to the wave commit (`^{}` dereferences the annotated tag):

```shell script
git ls-remote "${APACHE_REMOTE:?set it to the remote that pushes to apache/airflow}" "refs/tags/providers-<PROVIDER>/<VERSION>^{}"
```

## Update airflow-site index for new providers

Do this before publishing the documentation of every wave that releases a provider for the first
time. This step is easy to miss: DuckDB, IBM Db2, IBM MQ and Modal were released without it and stayed
off the public index until it was fixed in
[apache/airflow-site#1690](https://github.com/apache/airflow-site/pull/1690).

The "Active providers" list on the [documentation index](https://airflow.apache.org/docs/#providers-packages)
comes from `landing-pages/site/content/en/docs/_index.md` in
[`apache/airflow-site`](https://github.com/apache/airflow-site). Nothing generates it, so a new
provider does not appear there until someone adds it by hand.

List the released providers missing from the index (run from the `apache/airflow` checkout,
with `airflow-site` cloned next to it):

```shell script
comm -23 \
  <(git ls-files 'providers/*provider.yaml' | grep -v '/src/\|/tests/' \
      | sed 's#^providers/##; s#/provider.yaml$##; s#/#-#g' | sort) \
  <(grep -o 'apache-airflow-providers-[a-z0-9-]*' ../airflow-site/landing-pages/site/content/en/docs/_index.md \
      | sed 's#^apache-airflow-providers-##' | sort -u)
```

Skip any listed provider that is not released yet (`state: not-ready` in its `provider.yaml`,
or not part of this wave). Add one entry per released provider, in alphabetical order by
the provider's `name:` from `provider.yaml`, keeping the blank line between entries:

```html
  <li><a href="/docs/apache-airflow-providers-<provider-id>/stable/index.html"><code><Provider name></code></a></li>
```

`<provider-id>` is the provider path with `/` replaced by `-` (e.g. `ibm-db2`).

Do these steps in this order:

1. **Open the PR** in `apache/airflow-site` that adds the new providers to the index. Do not merge it yet,
   or the index links to docs that are not published.
2. **Publish the documentation** ([Publish documentation](#publish-documentation)). For `--site-env live`,
   `breeze workflow-run publish-docs` fails before triggering anything when a published provider is
   neither in the index on `main` of `apache/airflow-site` nor added to it by an open PR there. When an
   open PR adds it, the command lists that PR at the end as the one to merge.
3. **Merge the PR** once the docs are published.

If you need to publish without this check (for example GitHub is unreachable from your machine), add
`--skip-site-index-check` and check the index by hand.

## Publish documentation

Documentation is an essential part of the product and should be made available to users.
In our cases, documentation for the released versions is published in the `live` S3 bucket, and the site is
kept in a separate repository - [`apache/airflow-site`](https://github.com/apache/airflow-site),
but the documentation source code and build tools are available in the `apache/airflow` repository, so
you need to run several workflows to publish the documentation. More details about it can be found in
[Docs README](../docs/README.md) showing the architecture and workflows including manual workflows for
emergency cases.

You usually use the `breeze` command to publish the documentation. The command does the following:

1. Triggers [Publish Docs to S3](https://github.com/apache/airflow/actions/workflows/publish-docs-to-s3.yml).
2. Triggers workflow in apache/airflow-site to refresh
3. Triggers S3 to GitHub Sync. For the `live` bucket, the sync does not push to `main` of
   [`apache/airflow-site-archive`](https://github.com/apache/airflow-site-archive) directly: it pushes to
   the `sync-s3-to-github` branch and opens (or updates) a pull request with auto-merge enabled, and posts
   its link to the `#release-management` channel of the Airflow Slack. Watch for that message and get the
   linked [pull request](https://github.com/apache/airflow-site-archive/pulls?q=is%3Apr+is%3Aopen+head%3Async-s3-to-github)
   approved by a maintainer; it merges itself once approved.

First - unset GITHUB_TOKEN if you have it set, this workflows reads token from your github repository
configuration if you login with `gh`, do it only once - you do not have repeat it afterwards.

```shell script
unset GITHUB_TOKEN
brew install gh
gh auth login
```

Run workflows:

```shell script
  breeze workflow-run publish-docs --ref providers/${RELEASE_DATE} --site-env live all-providers
```

If the wave releases a provider for the first time, open the `apache/airflow-site` index PR first; the
command fails otherwise, and lists the PR to merge when it completes - see
[Update airflow-site index for new providers](#update-airflow-site-index-for-new-providers).

If you need to exclude some providers from the documentation you need to add `--exclude-docs` flag
with space separated list of excluded providers.

```shell script
  breeze workflow-run publish-docs --ref providers/${RELEASE_DATE} --site-env live all-providers --exclude-docs "apprise slack"
```

Or if you just want to publish a few selected providers, you can run:

```shell script
  breeze workflow-run publish-docs --ref providers/${RELEASE_DATE} --site-env live PACKAGE1 PACKAGE2 ..
```

> [!WARNING]
> Make sure to NOT close the terminal while the command is running and to keep your computer from
> sleep. This command will run several (3!) workflows from your terminal and this is important to keep
> it running until completion.

<!-- -->

> [!NOTE]
> If the workflow fails because a file it references or executes is missing or has incompatible
> logic in the release tag (e.g. it was added or changed in `main` after the tag was cut), see
> [Fixing released documentation](#fixing-released-documentation) in the Misc section below for
> the `-docs` branch workaround.

<!-- -->

> [!NOTE]
> To re-publish a wave tagged before [#76575](https://github.com/apache/airflow/pull/76575) merged, add
> `--workflow-branch main`. Publishes from main add fields to the registry data on S3 that the tag's own
> registry workflow rejects, and a failed registry job also skips the docs sync. Main's workflow still
> builds the docs from the tag.

You can also run each workflow by hand from the GitHub UI, as described in
[Publishing the documentation by the release manager](../docs/README.md#publishing-the-documentation-by-the-release-manager).
This should normally not be needed unless there is some problem with the workflow automation above.

> [!NOTE]
> The **Provider Registry** at `airflow.apache.org/registry/` is rebuilt automatically as part of the
> `publish-docs-to-s3.yml` workflow (it calls `registry-build.yml` as a post-publish job). The registry
> extracts metadata from `provider.yaml` files and PyPI, so it picks up new/updated providers without
> manual intervention. If you need to rebuild the registry independently, trigger the `registry-build.yml`
> workflow manually. See [`registry/README.md`](../registry/README.md) for details.
>
> These workflows only build: the upload to S3 runs afterwards, in a `Publish artifacts of run <id>` run
> of [`publish-artifacts-to-s3.yml`](../.github/workflows/publish-artifacts-to-s3.yml) that starts when
> the build succeeds. `breeze workflow-run publish-docs` waits for it; when you dispatch a workflow by
> hand, check that run too.
>
> `breeze workflow-run publish-docs` runs the publishing workflows of the ref you pass. Refs created
> before the docs upload moved to the workflows of `main` (#78517), such as older tags or `-docs` fix
> branches made from them, have workflows that upload with AWS keys that are being retired. For such a
> ref, add `--workflow-branch main`. A ref old enough to lack Breeze options or scripts that the workflows
> of `main` use cannot be built that way: make a `-docs` branch from it with those backported first.

## Update providers metadata

Create PR and open it to be merged:

```shell script
cd "$AIRFLOW_REPO_ROOT"
git checkout main
git pull upstream main
current_date=$(date '+%Y-%m-%d%n')
branch="update-providers-metadata-${current_date}"
git checkout -b "${branch}"
breeze release-management generate-providers-metadata --refresh-constraints-and-airflow-releases
git add -p .
git commit -m "Update providers metadata ${current_date}"
gh pr create --title "Update providers metadata ${current_date}" --web
```

## Notify developers of release

> [!NOTE]
> Under the [delegated process](#delegating-release-duties-to-a-non-pmc-committer) the official
> post-release communications — this announcement, the [security-issue
> announcements](#send-announcements-about-security-issues-fixed-in-the-release), [social
> media](#announce-about-the-release-in-social-media), and the [committee
> report](#add-release-data-to-apache-committee-report-helper) — are made by the **PMC member**
> under the PMC's authority. The Delegate can still draft the text and hand it over.

Notify users@airflow.apache.org (cc'ing dev@airflow.apache.org) that
the artifacts have been published.

Subject:

```
cat <<EOF
[ANNOUNCE] Apache Airflow Providers prepared on ${RELEASE_DATE} are released
EOF
```

Body:

```
cat <<EOF
Dear Airflow community,

I'm happy to announce that new versions of Airflow Providers packages prepared on ${RELEASE_DATE} were just released.

Full list of PyPI packages released is added at the end of the message.

The source release, as well as the binary releases, are available here:

https://airflow.apache.org/docs/apache-airflow-providers/installing-from-sources.html

You can install the providers via PyPI: https://airflow.apache.org/docs/apache-airflow-providers/installing-from-pypi.html

The documentation index is available at https://airflow.apache.org/docs/ and documentation for individual provider versions is linked directly from PyPI.

----

Full list of released PyPI packages:

TODO: Paste the list of packages here that you put on the side. Sort them alphabetically.

Cheers,
${RELEASE_MANAGER_NAME}
EOF
```

Send the same email to announce@apache.org, except change the opening line to `Dear community,`.
It is more reliable to send it via the web ui at https://lists.apache.org/list.html?announce@apache.org
(press "c" to compose a new thread)

Note If you choose sending it with your email client make sure the email is set to plain text mode.
Trying to send HTML content will result in failure.

## Close the testing status issue

Don't forget to thank the folks who tested and close the issue tracking the testing status.

```
Thank you everyone. Providers are released.

I invite everyone to help improve providers for the next release, a list of open issues can be found [here](https://github.com/apache/airflow/issues?q=is%3Aopen+is%3Aissue+label%3Aarea%3Aproviders).
```

## Send announcements about security issues fixed in the release

The release manager should review and mark as READY all the security issues fixed in the release.
Such issues can be listed under the section `Providers {RELEASE_DATE}` in [security issues board](https://github.com/orgs/airflow-s/projects/2).
Go through the list of these issues and check for each of them the fix has been released as part of this release.
Then the release manager should announce the issues via the CVE management tool at https://cveprocess.apache.org/.

Once announced, each of the issue should be linked with a 'reference' with tag 'vendor advisory' with the
URL to the announcement published automatically by the CVE management tool.
Note that the announce@apache.org is moderated, and the link to the email thread will not be published
immediately, that's why it is recommended to add the link to users@airflow.apache.org which takes usually
few seconds to be published after the CVE tool sends them.

The ASF Security will be notified and will submit to the CVE project and will set the state to 'PUBLIC'.

## Add the security issues to the Airflow website

Every CVE fixed in the release must also be listed on the
[security pages](https://airflow.apache.org/security/) of the Airflow website.
Announcing the CVE does not add it there.

Normally you do not need to do this yourself: the security team member who runs the security
issue sync for the CVE opens the apache/airflow-site pull request once the CVE is published.
Use the steps below as a fallback, when the sync is delayed or when you want to add the CVEs
yourself. Before you start, check the
[apache/airflow-site pull requests](https://github.com/apache/airflow-site/pulls?q=is%3Apr+CVE),
open and merged, for one that already adds the CVE, so that you do not open a duplicate.

1. Wait until each CVE is published on cve.org. Open `https://www.cve.org/CVERecord?id=<CVE-ID>`:
   the record must show as published. ASF Security publishes it some time after the announcement.

2. In your clone of [apache/airflow-site](https://github.com/apache/airflow-site), download the
   record of each CVE from cve.org into `landing-pages/site/data/security/cves/`:

   ```bash
   cd landing-pages/site/data/security/cves
   for CVE_ID in CVE-YYYY-NNNNN CVE-YYYY-MMMMM; do
     curl -sSf "https://cveawg.mitre.org/api/cve/${CVE_ID}" \
       | python3 -c 'import json, sys; print(json.dumps(json.load(sys.stdin), indent=2, sort_keys=True, ensure_ascii=False))' \
       > "${CVE_ID}.json"
   done
   ```

   Use the record from cve.org, not the JSON from the CVE management tool or from the security
   tracker. Those have no publication date (`datePublished`), so the website would show the CVE as
   published on 0001-01-01 and list it last.

3. Open one pull request in apache/airflow-site with all the new files, for example
   [apache/airflow-site#1828](https://github.com/apache/airflow-site/pull/1828).
   You do not need to change any page or template.

4. After the pull request is merged, check that each CVE has its own page at
   `https://airflow.apache.org/security/<cve-id>/`, with the id in lower case
   (for example `https://airflow.apache.org/security/cve-2026-140280/`).

## Announce about the release in social media

NOTE!


As a rule we announce only new providers that were added.
If you believe there is a reason to announce in social media for another case consult with PMC
members about it.

Example for special cases:

* an exciting new capability that the community waited for and should have big impact.
* big number of providers released at once.
* bumping min airflow version (which is a special case of the above)

------------------------------------------------------------------------------------------------------------
Announcement is done from official Apache-Airflow accounts.

* LinkedIn: https://www.linkedin.com/company/apache-airflow/
* Fosstodon: https://fosstodon.org/@airflow
* Bluesky: https://bsky.app/profile/airflow.apache.org

Make sure attach the release image generated with Figma to the post.
If you don't have access to the account ask a PMC member to post.

------------------------------------------------------------------------------------------------------------

## Add release data to Apache Committee Report Helper

You should get email about it to your account that should urge you to add it, but in
case you don't, you can add it manually:
add the release data (version and date) at: https://reporter.apache.org/addrelease.html?airflow

## Remove Provider distributions scheduled for removal

If there are Provider distributions scheduler for removal, create PR and merge it to remove them.

The following places should be checked:

* `airflow/providers/PROVIDER`
* `tests/providers/PROVIDER`
* `tests/system/providers/PROVIDER`
* `tests/integration/providers/PROVIDER`
* `docs/apache-airflow-providers-PROVIDER`
* `docs/integration-logos/PROVIDER`
* `.github/boring-cyborg.yml`
* `airflow/contrib/hooks/__init__.py`
* `airflow/contrib/operators/__init__.py`
* `airflow/utils/db.py` (for default connections)
* `dev/breeze/tests/test_packages.py` (remove the providers from `removed` lists)
* `generated/provider_metadata.json`

Run `breeze setup regenerate-command-images --force`

Update test_get_removed_providers in `/dev/breeze/tests/test_packages.py` by removing the provider from the list

# Misc / Post release Helpers


Those processes are related to the release of Airflow but should be run in exceptional situations.

## Clean up dist/dev

A wave's folder in `dist/dev/airflow/providers/<RELEASE_DATE>` is needed only while its vote is
open. [Publish release to SVN](#publish-release-to-svn) removes it when the wave is released. Remove
it yourself when a wave does not reach that step: its vote failed, it was cancelled, or it was
replaced by a new wave. Its files were not released, and nobody needs them any more.

Never remove the folder of a wave whose `[VOTE]` thread is still open.

Check the whole area from time to time, for example after each release, and remove anything else
that has been left behind. First list the dated folders, with the number of files in each:

```shell script
DEV_URL="https://dist.apache.org/repos/dist/dev/airflow/providers"
svn ls "${DEV_URL}" | grep -E '^[0-9]{4}-[0-9]{2}-[0-9]{2}/$' | while read -r folder; do
  echo "${folder} $(svn ls "${DEV_URL}/${folder}" | wc -l | tr -d ' ') files"
done
```

Every folder listed can go, except those of waves whose vote is still open. An empty folder is a
released wave whose folder was not removed. A folder that still has files is a wave that was not
released, or a provider dropped from a released wave; check in
[dist/release](https://dist.apache.org/repos/dist/release/airflow/providers/) that none of its files
is the only copy of a released version before you remove it. Then remove the folders in one
commit, naming each one:

```shell script
svn rm -m "Remove the dist/dev folders of providers waves that are closed" \
  "${DEV_URL}/2026-10-29" "${DEV_URL}/2026-10-31"
```

## Fixing released documentation

This section covers two related scenarios:

1. **Post-publish fixes** — rebuilding already-published docs with changes merged to `main` after
   the release (e.g. HTML layout changes, typo fixes, formatting fixes).
2. **Failed initial publish** — the `publish-docs-to-s3.yml` workflow fails because a file it
   references or executes is missing or has incompatible logic in the release tag — e.g. it was
   added or significantly changed in `main` after the tag was cut.

In both cases the process is as follows:

* When you want to re-publish `providers-PROVIDER/X.Y.Z` docs, create (or pull if already created)
  `providers-PROVIDER/X.Y.Z-docs` branch
* Cherry-pick changes you want to add and push to the main `apache/airflow` repo
* Run the publishing workflow.

In case you are releasing latest released version of Provider (which should be most of the cases),
run this:

```bash
breeze workflow-run publish-docs --site-env live --ref providers-PROVIDER/X.Y.Z-docs \
   --skip-tag-validation \
   PROVIDER
```

In case you are releasing an older version of Provider, you should skip writing to stable folder

```bash
breeze workflow-run publish-docs --site-env live --ref providers-PROVIDER/X.Y.Z-docs \
   --skip-tag-validation \
   --skip-write-to-stable-folder \
   PROVIDER
```

Similarly you can rebuild all provider docs:

* When you want to re-publish `providers/YYYY-MM-DD` docs, create (or pull if already created)
  `providers/YYYY-MM-DD-docs` branch
* Cherry-pick changes you want to add and push to the main `apache/airflow` repo
* Run the publishing workflow.

In case you are releasing latest released version of Provider (which should be most of the cases), run this:

```bash
breeze workflow-run publish-docs --site-env live --ref providers/YYYY-MM-DD-docs \
   --skip-tag-validation \
   all-providers
```

In case you are releasing an older version of Provider, you should skip writing to stable folder

```bash
breeze workflow-run publish-docs --site-env live --ref providers/YYYY-MM-DD-docs \
   --skip-tag-validation \
   --skip-write-to-stable-folder \
   all-providers
```
