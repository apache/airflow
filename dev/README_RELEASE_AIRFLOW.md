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

- [Collect ambiguities during the release (for a follow-up doc PR)](#collect-ambiguities-during-the-release-for-a-follow-up-doc-pr)
- [Perform review of security issues that are marked for the release](#perform-review-of-security-issues-that-are-marked-for-the-release)
- [Selecting what to put into the release](#selecting-what-to-put-into-the-release)
  - [CI of the `vX-Y-test` branch](#ci-of-the-vx-y-test-branch)
  - [Beta releases: fast-forwarding `vX-Y-test` to `main`](#beta-releases-fast-forwarding-vx-y-test-to-main)
  - [i18n workflow](#i18n-workflow)
  - [Selecting what to cherry-pick](#selecting-what-to-cherry-pick)
  - [Making the cherry picking](#making-the-cherry-picking)
  - [Collapse Cadwyn Migrations](#collapse-cadwyn-migrations)
  - [Reviewing cherry-picked PRs and assigning labels](#reviewing-cherry-picked-prs-and-assigning-labels)
- [Prepare the Apache Airflow Package RC](#prepare-the-apache-airflow-package-rc)
  - [Update the milestone](#update-the-milestone)
  - [Build RC artifacts](#build-rc-artifacts)
  - [Publish release candidate documentation (staging)](#publish-release-candidate-documentation-staging)
  - [Prepare production Docker Image RC](#prepare-production-docker-image-rc)
  - [Prepare Vote email on the Apache Airflow release candidate](#prepare-vote-email-on-the-apache-airflow-release-candidate)
- [Verify the release candidate by PMC members](#verify-the-release-candidate-by-pmc-members)
  - [Reproducible package check](#reproducible-package-check)
  - [SVN check](#svn-check)
  - [Alias check](#alias-check)
  - [Licence check](#licence-check)
  - [Signature check](#signature-check)
  - [SHA512 sum check](#sha512-sum-check)
  - [Optional: Automated verification using Breeze](#optional-automated-verification-using-breeze)
- [Verify the release candidate by Contributors](#verify-the-release-candidate-by-contributors)
  - [Installing release candidate in your local virtual environment](#installing-release-candidate-in-your-local-virtual-environment)
- [Publish the final Apache Airflow release](#publish-the-final-apache-airflow-release)
  - [Release or yank the outstanding provider candidates](#release-or-yank-the-outstanding-provider-candidates)
  - [Summarize the voting for the Apache Airflow release](#summarize-the-voting-for-the-apache-airflow-release)
  - [Publish release to SVN](#publish-release-to-svn)
  - [Publish the `airflow` alias on PyPI](#publish-the-airflow-alias-on-pypi)
  - [Manually prepare production Docker Image](#manually-prepare-production-docker-image)
  - [Verify production images](#verify-production-images)
  - [Publish final documentation](#publish-final-documentation)
  - [Notify developers of release](#notify-developers-of-release)
  - [Send announcements about security issues fixed in the release](#send-announcements-about-security-issues-fixed-in-the-release)
  - [Add the security issues to the Airflow website](#add-the-security-issues-to-the-airflow-website)
  - [Add release data to Apache Committee Report Helper](#add-release-data-to-apache-committee-report-helper)
  - [Update Announcements page](#update-announcements-page)
  - [Create release on GitHub](#create-release-on-github)
  - [Close the milestone](#close-the-milestone)
  - [Close the testing status issue](#close-the-testing-status-issue)
  - [Announce the release on the community slack](#announce-the-release-on-the-community-slack)
  - [Announce about the release in social media](#announce-about-the-release-in-social-media)
  - [Update `main` with the latest release details](#update-main-with-the-latest-release-details)
  - [Update default Airflow version in the helm chart](#update-default-airflow-version-in-the-helm-chart)
  - [Update airflow/config_templates/config.yml file](#update-airflowconfig_templatesconfigyml-file)
  - [API clients](#api-clients)
- [Additional processes](#additional-processes)
  - [Fixing released documentation](#fixing-released-documentation)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

You can find the prerequisites to release Apache Airflow in [README.md](README.md).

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

# Perform review of security issues that are marked for the release

We are keeping track of security issues in the [Security Issues](https://github.com/airflow-s/airflow-s/issues)
repository currently. As a release manager, you should have access to the repository.
Please review and ensure that all security issues marked for the release have been
addressed and resolved. Ping security team (comment in the issues) if anything missing or
the issue does not seem to be addressed.

Additionally, the [dependabot alerts](https://github.com/apache/airflow/security/dependabot) and
code [scanning alerts](https://github.com/apache/airflow/security/code-scanning) should be reviewed
and security team should be pinged to review and resolve them.

# Selecting what to put into the release

The first step of a release is to work out what is being included. This differs based on whether it is a major/minor or a patch release.

- For a *major* or *minor* release, you want to include everything in `main` at the time of release; you'll turn this into a new release branch as part of the rest of the process.

- For a *patch* release, you will be selecting specific commits to cherry-pick and backport into the existing release branch.

## CI of the `vX-Y-test` branch

Release branches do not run the full CI on every push. Backports land in bursts while a release is
prepared, and a full AMD + ARM run per merged commit was mostly cancelled by the next merge. Instead:

- **Full runs** are started by
  [`release-branch-ci.yml`](../.github/workflows/release-branch-ci.yml) on every release branch whose
  HEAD has not had a successful full run yet: `Tests (AMD)` at 04:43 and 16:43 UTC, `Tests (ARM)` at
  10:43 and 22:43 UTC. A failed or cancelled run of HEAD is repeated at the next slot. They are
  `workflow_dispatch` runs of `ci-amd.yml` / `ci-arm.yml` on the branch, run the full matrix, and
  refresh the branch's constraints and image cache, as the push runs used to.
- **Incremental tests on push**: every push starts a `Tests (AMD)` run that tests only what changed
  since the last successful run of `Tests (AMD)` on the branch (push or full run), selected the same
  way as for a PR with those changes. A newer push cancels the push run still in progress, and its
  run then also covers the cancelled run's changes; changes from a failed run are tested again by
  the next one. A broken backport therefore shows up within the hour, not at the next full run.

Nothing needs to be switched on or off for a release. Branches cut from `main` after this was
introduced have it already. An older release branch only behaves this way once the change to
`ci-amd.yml` / `ci-arm.yml` that introduced it has been backported to it; until then it keeps
running the full CI on every push.

### Before cutting a beta or an RC: refresh the base images and the important CI versions

The images are built on hardened Python base images pinned to digests, and the legacy images compile
a pinned Python patch release. Only the "Upgrade important CI environment" upgrade moves those pins,
so a release ships with the latest base images, Python patch releases and their security fixes only
when the upgrade ran right before it. It is one command, which first mirrors the latest hardened base
images (a workflow run on `main`, as the mirror is shared by all branches) and waits for it. It needs
`gh` credentials that may dispatch `apache/airflow` workflows, and checks that first.

- **Beta** - before you fast-forward `vX-Y-test` to `main` for the beta (see
  [Beta releases](#beta-releases-fast-forwarding-vx-y-test-to-main)), as during the beta phase
  `vX-Y-test` takes its changes only from `main`:

  ```shell script
  breeze workflow-run upgrade-check --branch main
  ```

  It runs the upgrade check workflow for `main` and waits for it. When anything moved, the workflow
  opens (or updates) the `[main] Upgrade important CI environment` PR as a draft. Mark it ready for
  review, which starts its CI, and merge it once the CI has passed.

- **RC** - before you open the PR syncing `vX-Y-test` into `vX-Y-stable`, and before the full-run
  check in the next section:

  ```shell script
  git switch vX-Y-test
  git pull --ff-only upstream vX-Y-test
  breeze workflow-run upgrade-check --branch vX-Y-test
  ```

  It runs the upgrade in your checkout and pushes the `[vX-Y-test] CI: Upgrade important CI
  environment` commit straight to `vX-Y-test`, the head of the test-to-stable PR, so the PR's CI tests
  it. This runs locally because the release branch rules let only committers push to `vX-Y-test`
  without CI having passed. It never switches, resets or cleans your checkout: it fails and tells you
  what to do when you are not on `vX-Y-test` at the tip of `apache/airflow`, or have local changes.

### Before cutting an RC: check the full run of the branch HEAD

The incremental push runs do not replace the full run. Before you cut an RC (or open the PR syncing
`vX-Y-test` into `vX-Y-stable`), make sure both the AMD and the ARM full run of the current HEAD of
`vX-Y-test` have succeeded:

```shell script
git ls-remote https://github.com/apache/airflow.git refs/heads/vX-Y-test
gh run list --repo apache/airflow --workflow ci-amd.yml --branch vX-Y-test --event workflow_dispatch \
    --limit 1 --json headSha,status,conclusion,url
gh run list --repo apache/airflow --workflow ci-arm.yml --branch vX-Y-test --event workflow_dispatch \
    --limit 1 --json headSha,status,conclusion,url
```

The `headSha` of each run must be the SHA `git ls-remote` printed. If the last run is for an older
commit, start the full runs now instead of waiting for the next slot, and check again when they finish:

```shell script
gh workflow run release-branch-ci.yml --repo apache/airflow -f branch=vX-Y-test
```

This starts both architectures for the branch HEAD (add `-f platform=amd` or `-f platform=arm` for
one of them, and `-f force=true` to repeat a run that already succeeded for HEAD). You can also start
one directly with `gh workflow run ci-amd.yml --repo apache/airflow --ref vX-Y-test`. Starting a new
full run cancels the full run of the same workflow already in progress on the branch.

## Beta releases: fast-forwarding `vX-Y-test` to `main`

For a *major* or *minor* release, the `vX-Y-test` branch is created early (see
[Build RC artifacts](#build-rc-artifacts)), but while the beta releases (`X.Y.0b1`, `X.Y.0b2`, ...)
are being prepared nothing is cherry-picked to it yet. Instead, the release manager periodically
moves `vX-Y-test` forward to the current `main` - only the branch-specific commits (such as
`Update default branches for X.Y`) are kept on top of `main`. Each beta is cut from the branch
in that state, so everything merged to `main` lands in the next beta.

### Cutting a beta

A beta is cut with `breeze release-management start-beta-process`, not `start-rc-process`. A beta is
released from `vX-Y-test` only: there is no `vX-Y-stable` branch yet and therefore no sync PR (a sync
PR exists only to carry changes from `vX-Y-test` into `vX-Y-stable` for an `rc`/final), and there is
no vote.

1. Run the upgrade check for `main` and merge its PR, as described in
   [Before cutting a beta or an RC](#before-cutting-a-beta-or-an-rc-refresh-the-base-images-and-the-important-ci-versions),
   then fast-forward `vX-Y-test` to `main`.
2. Push the version-bump and release-notes commits to `vX-Y-test` through normal PRs, so the tip of
   `vX-Y-test` is exactly what the beta should ship.
3. Run:

   ```shell script
   breeze release-management start-beta-process \
       --version ${VERSION} \
       --task-sdk-version ${TASK_SDK_VERSION}
   ```

   It validates that `vX-Y-test` exists, checks out its tip, tags the beta there, builds and signs
   the artifacts, resolves constraints through the `release-constraints` workflow from `vX-Y-test`
   (exactly like an `rc`: provider rc waves are allowed, the result is committed onto the shared
   `constraints-X-Y` branch and tagged `constraints-X.Y.0bN`), uploads to
   SVN dev and PyPI, and pushes the tags. Everything downstream of the tag is the same as an `rc`;
   only the branch/sync/vote handling differs.

During this phase, all automation that would add commits directly to `vX-Y-test` must be paused -
any such commit makes `vX-Y-test` diverge from `main` and breaks the next fast-forward. Upgrades and
fixes land on `main` only and reach `vX-Y-test` with the next fast-forward. When you add the new
branch to the `.github/` configuration on `main` (see below), pause the following on `main` for
`vX-Y-test` at the same time (every paused place is marked with a comment pointing to this section):

- `.github/workflows/scheduled-upgrade-check-vX-Y-test.yml` - comment out the `schedule` trigger
  (keep `workflow_dispatch`), so no `[vX-Y-test] Upgrade important CI environment` PRs are opened.
- `.github/dependabot.yml` - add `open-pull-requests-limit: 0` to every `target-branch: vX-Y-test`
  entry, so Dependabot does not open version-update PRs against the branch.
- `.github/boring-cyborg.yml` - comment out the `backport-to-vX-Y-test` auto-labelling rule.
- `.github/workflows/automatic-backport.yml` - add `vX-Y-test` to `BACKPORT_PAUSED_BRANCHES`, so a
  `backport-to-vX-Y-test` label added by hand does not open a backport PR either.

Close any PR that was opened against `vX-Y-test` by this automation before it was paused - the
change reaches the branch from `main` anyway.

The fast-forward phase ends when the release manager stops taking everything from `main` - usually
just before the first release candidate (`X.Y.0rc1`), when `main` starts accepting changes meant for
the next minor release. From that point on `vX-Y-test` diverges from `main` and changes reach it
only by cherry-picking, as for a patch release. Announce the switch on the dev@airflow.apache.org
list (so contributors know they need to start adding `backport-to-vX-Y-test` labels and milestones
to the PRs they want in `X.Y.0`) and revert all the pauses listed above in a PR to `main`
(this step is also called out at the start of [Build RC artifacts](#build-rc-artifacts)).


## i18n workflow

> [!NOTE]
>
> 1. The instructions in this section should be applied only for major/minor releases.
> 2. It is recommended to delegate all operations in this task to another committer.
> 3. Except for the dev list announcements, it is recommended to communicate them via the #i18n Slack channel as well.

### Validating completeness of locale files

Before cutting the release candidate (RC), you should verify the completeness of all merged locale files.
Generate a completeness output for all locale files by following the tooling instructions in the [internationalization (i18n) policy](../airflow-core/src/airflow/ui/public/i18n/README.md#tools).

#### Patch releases (v3-X-test branch)

For patch releases, post a reminder to the dev@airflow.apache.org list to complete missing phrases against the v3-X-test branch.

Subject:

```shell script
[REMINDER] i18n phrases for Airflow ${VERSION} patch release (v${VERSION_BRANCH}-test)
```

Body (assuming delegation to another committer):

```shell script
cat <<EOF
Hey fellow Airflowers,

I'm sending this reminder on behalf of the release managers.
We plan to cut the Airflow ${VERSION} RC soon/by <RELEASE_DATE> from v${VERSION_BRANCH}-test.

After running the i18n completeness script against the v${VERSION_BRANCH}-test branch, here is the current coverage across merged locales as of <CURRENT_DATE>:

<OUTPUT_OF_I18N_COMPLETENESS_SCRIPT>

Translation owners and engaged translators are kindly asked to add missing phrases in the v3-<X>-test branch ahead of the RC.

Notes:
1. Changes merged after the final patch release won't be included, and missing terms will fall back to English.
2. Please coordinate via the #i18n Slack channel if you need assistance or expect terminology changes.
3. Keep PRs small and focused to minimize review time on the patch branch.

Thanks for your cooperation!
<your name>
EOF
```

When it is time to cut the RC:

- Regenerate the completeness output against v${VERSION_BRANCH}-test.
- Post the final completeness output on the same thread.

#### Minor/Major releases

For major and minor releases, announce the completeness status to the dev@airflow.apache.org mailing list.

Subject:

```shell script
[ANNOUNCEMENT] i18n completeness check for Airflow ${VERSION} RC
```

Body (assuming delegation to another committer):


```shell script
cat <<EOF
Hey fellow Airflowers,

I'm sending this message on behalf of the release managers.
The release managers are planning to cut the Airflow ${VERSION} RC soon/by <RELEASE_DATE>.

After running the i18n completeness script, this is the coverage state of all merged locales as of <CURRENT_DATE>:

<OUTPUT_OF_I18N_COMPLETENESS_SCRIPT>

Code owners, translation owners, and engaged translators whose locales are currently below 90% coverage are kindly asked to complete their translations prior to the RC being cut.
This will help ensure that all languages included in the upcoming release remain complete and consistent.

Contributors are also encouraged to keep PRs small and avoid introducing large sets of new English terms close to the release date, to reduce last-minute translation work.

Important notes:
1. Locales that remain incomplete for two consecutive major or minor releases may be removed from the project, according to the i18n policy.
2. Any changes merged after the release is cut won't be included, and missing terms will fall back to English.
3. Code owners are responsible for ensuring that their assigned locales reach at least 90% coverage before the RC is cut.
4. Requests for assistance, coordination, or early heads-up on expected terminology changes may be shared in the #i18n Slack channel.
5. PRs introducing translation updates may continue to be merged as usual until the RC is cut.

Thanks for your cooperation!
<your name>
EOF
```

When it is time to cut the RC, you should:

1. Generate an additional completeness output:
  a. If there are incomplete locales that were also incomplete in the previous major/minor release, please contact the code owner and ask them to act according to the [Relinquishing translation/code ownership procedure](../airflow-core/src/airflow/ui/public/i18n/README.md#relinquishing-translationcode-ownership) in the i18n policy.
  b. If there are other incomplete locales, please write it as a reminder for the next major/minor release.
2. Post the final completeness output on the same thread.

> [!NOTE]
> The release process should not be blocked solely because some locales remain incomplete at RC cut time. Missing translations fall back to English, and incomplete locales should be followed up after the release.

## Selecting what to cherry-pick

For obvious reasons, you can't cherry-pick every change from `main` into the release branch -
some are incompatible without a large set of other changes, some are brand-new features, and some just don't need to be in a release.

In general only security fixes, data-loss bugs and regression fixes are essential to bring into a patch release;
also changes in dependencies (pyproject.toml) resulting from releasing newer versions of packages that Airflow depends on.
Other bugfixes can be added on a best-effort basis, but if something is going to be very difficult to backport
(maybe it has a lot of conflicts, or heavily depends on a new feature or API that's not being backported),
it's OK to leave it out of the release at your sole discretion as the release manager -
if you do this, update the milestone in the issue to the "next" minor release.

Many issues will be marked with the target release as their Milestone; this is a good shortlist
to start with for what to cherry-pick.

For a patch release, find out other bug fixes that are not marked with the target release as their Milestone
and mark those as well. You can accomplish this by running the following command:

```
./dev/airflow-github needs-categorization 2.3.2 HEAD
```

To find documentation changes to consider for backporting, run these commands from
the repository root. Replace `vX-Y-test` in both commands with your target release
test branch.

```shell
git fetch upstream
git log --oneline upstream/vX-Y-test | sed -n 's/.*\((#[0-9]*)\)$/\1/p' > /tmp/merged
git log --oneline --decorate upstream/vX-Y-test..upstream/main -- \
  airflow-core/docs/ docker-stack-docs/ task-sdk/docs/ | grep -vf /tmp/merged
```

Those changes that are "doc-only" changes should be marked with `type:doc-only` label so that they
land in documentation part of the changelog. The tool to review and assign the labels is described below.

## Making the cherry picking

It is recommended to clone Airflow from `apache/airflow` directly (not your fork) into a
dedicated release-manager checkout and run the commands on the relevant test branch there.
This repo follows the standard convention that `upstream` → `apache/airflow` and `origin`
→ your fork (see
[`contributing-docs/10_working_with_git.rst`](../contributing-docs/10_working_with_git.rst#git-remote-naming-conventions)),
so in this release-manager clone add `apache/airflow` as `upstream`:

```shell
git remote add upstream https://github.com/apache/airflow.git
git fetch upstream
```

All the commands in this document assume `upstream` is the remote that tracks
`apache/airflow`. If you previously set this up under a different name (e.g. `apache`),
either rename it with `git remote rename apache upstream` or pass the alternative name
via the `--remote-name` option where the commands accept it.

To see cherry picking candidates (unmerged PR with the appropriate milestone), from the test
branch you can run:

```shell
./dev/airflow-github compare 3.1.3 --unmerged
```

You can start cherry picking from the bottom of the list. (older commits first)

When you cherry-pick, pick in chronological order onto the `vX-Y-test` release branch.
You'll move them over to be on `vX-Y-stable` once the release is cut. Use the `-x` option
to keep a reference to the original commit we cherry picked from. ("cherry picked from commit ...")

```shell
git cherry-pick <hash-commit> -x
```

## Collapse Cadwyn Migrations

Before cutting an RC, bump the HEAD date of Cadwyn versioned API (execution api for now: `airflow-core/src/airflow/api_fastapi/execution_api`)
to reflect the tentative release date of Airflow. All the Cadwyn migrations in between the tentative release date and last release date
should be collapsed.

Refer https://github.com/apache/airflow/pull/49116 as a good example.


## Reviewing cherry-picked PRs and assigning labels

We have the tool that allows to review cherry-picked PRs and assign the labels
[./assign_cherry_picked_prs_with_milestone.py](./assign_cherry_picked_prs_with_milestone.py)

It allows to manually review and assign milestones and labels to cherry-picked PRs:

```shell
./dev/assign_cherry_picked_prs_with_milestone.py assign-prs --previous-release v2-2-stable --current-release upstream/v2-2-test --milestone-number 48
```

It summarises the state of each cherry-picked PR including information whether it is going to be
excluded or included in changelog or included in doc-only part of it. It also allows to re-assign
the PRs to the target milestone and apply the `changelog:skip` or `type:doc-only` label.

You can also add `--skip-assigned` flag if you want to automatically skip the question of assignment
for the PRs that are already correctly assigned to the milestone. You can also avoid the "Are you OK?"
question with `--assume-yes` flag.

You can review the list of PRs cherry-picked and produce a nice summary with `--print-summary` (this flag
assumes the `--skip-assigned` flag, so that the summary can be produced without questions:

```shell
./dev/assign_cherry_picked_prs_with_milestone.py assign-prs --previous-release v2-2-stable \
  --current-release upstream/v2-2-test --milestone-number 48 --skip-assigned --assume-yes --print-summary \
  --output-folder /tmp
```

This will produce summary output with nice links that you can use to review the cherry-picked changes,
but it also produces files with list of commits separated by type in the folder specified. In the case
above, it will produce three files that you can use in the next step:

```
Changelog commits written in /tmp/changelog-changes.txt

Doc only commits written in /tmp/doc-only-changes.txt

Excluded commits written in /tmp/excluded-changes.txt
```

You can see for example which files have been changed by "doc-only" or "excluded" changes, to make sure
that no "sneaky" changes were by mistake classified wrongly.

```shell
git show --format=tformat:"" --stat --name-only $(cat /tmp/doc-only-changes.txt) | sort | uniq
```

Then if you see suspicious file (example airflow/sensors/base.py) you can find details on where they came from:

```shell
git log upstream/v3-2-test --format="%H" -- airflow/sensors/base.py | grep -f /tmp/doc-only-changes.txt | xargs git show
```

And the URL to the PR it comes from:

```shell
git log upstream/v3-2-test --format="%H" -- airflow/sensors/base.py | grep -f /tmp/doc-only-changes.txt | \
    xargs -n 1 git log --oneline --max-count=1 | \
    sed s'/.*(#\([0-9]*\))$/https:\/\/github.com\/apache\/airflow\/pull\/\1/'
```

# Prepare the Apache Airflow Package RC

## Update the milestone

Before cutting an RC, we should look at the milestone and merge anything ready, or if we aren't going to include it in the release we should update the milestone for those issues. We should do that before cutting the RC so the milestone gives us an accurate view of what is going to be in the release as soon as we know what it will be.

## Build RC artifacts

The Release Candidate artifacts we vote upon should be the exact ones we vote against, without any modification other than renaming – i.e. the contents of the files must be the same between voted release candidate and final release. Because of this the version in the built artifacts that will become the official Apache releases must not include the rcN suffix.

**Before you build the artifacts**, run the upgrade check, as described in
[Before cutting a beta or an RC](#before-cutting-a-beta-or-an-rc-refresh-the-base-images-and-the-important-ci-versions).

> [!IMPORTANT]
> When you start the release candidates of a major/minor release that went through beta releases
> (`X.Y.0rc1`), `vX-Y-test` stops being fast-forwarded to `main` and changes reach it only by
> cherry-picking from now on. Before cutting `X.Y.0rc1`, re-enable the `vX-Y-test` automation that
> was paused for the betas in a PR to `main`: uncomment the `schedule` in
> `.github/workflows/scheduled-upgrade-check-vX-Y-test.yml` and the `backport-to-vX-Y-test` rule in
> `.github/boring-cyborg.yml`, remove `open-pull-requests-limit: 0` from the `vX-Y-test` entries in
> `.github/dependabot.yml`, and remove `vX-Y-test` from `BACKPORT_PAUSED_BRANCHES` in
> `.github/workflows/automatic-backport.yml`. See
> [Beta releases: fast-forwarding `vX-Y-test` to `main`](#beta-releases-fast-forwarding-vx-y-test-to-main).

- Set environment variables

```shell script

# You can avoid repeating this command for every release if you will set it in .zshrc
# see https://unix.stackexchange.com/questions/608842/zshrc-export-gpg-tty-tty-says-not-a-tty
export GPG_TTY=$(tty)

# Set Version
export VERSION=3.1.3
export VERSION_SUFFIX=rc1
export VERSION_RC=${VERSION}${VERSION_SUFFIX}
export VERSION_BRANCH=3-1
export TASK_SDK_VERSION=1.1.3
export TASK_SDK_VERSION_RC=${TASK_SDK_VERSION}${VERSION_SUFFIX}
export PREVIOUS_VERSION=3.1.2
export SYNC_BRANCH=changes-3.1.2rc1 # sync branch, if different from the test branch

# Set AIRFLOW_REPO_ROOT to the path of your git repo
export AIRFLOW_REPO_ROOT=$(pwd)


# Example after cloning
git clone https://github.com/apache/airflow.git airflow
cd airflow
export AIRFLOW_REPO_ROOT=$(pwd)
```

- Install `breeze` command (recommended — installs a shim at `~/.local/bin/breeze` that runs
  breeze via `uv run --locked` from the current git worktree's `dev/breeze`; see
  [ADR 0017](breeze/doc/adr/0017-use-uvx-to-run-breeze-from-local-sources.md)):

```shell script
./scripts/tools/setup_breeze
```

The legacy global install (`uv tool install -e ./dev/breeze` or `pipx install -e ./dev/breeze`)
still works but is no longer recommended.

- Verify your GPG signing key is ready.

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

- For major/minor version release, run the following commands to create the 'test' and 'stable' branches.

    ```shell script
    breeze release-management create-minor-branch --version-branch ${VERSION_BRANCH}
    ```

- Check out the 'test' branch

    ```shell script
    git checkout v${VERSION_BRANCH}-test
    git reset --hard upstream/v${VERSION_BRANCH}-test
    ```

- Create a new branch from v${VERSION_BRANCH}-test

    ```shell script
    git checkout -b ${SYNC_BRANCH}
    ```

    We sync this new branch to the stable branch so that people would continue to backport PRs to the test branch
    while the RC is being voted. The new branch must be in sync with where you cut it off from the test branch.

- Switch to the new branch in .github/workflows/ci-notification.yml `workflow-status` matrix
- Set the Airflow version in `airflow-core/src/airflow/__init__.py` (without the RC tag).
- Set the Task SDK version in `task-sdk/src/airflow/sdk/__init__.py` (without the RC tag)
- Those two steps below are temporary - until we finally split task-sdk and airflow-core:
  - Update the Task SDK version `>=` part in `airflow-core/pyproject.toml` to `==` TASK_SDK_VERSION without RC
  - Update the Task SDK version `>=` part in `pyproject.toml` to `==` TASK_SDK_VERSION without RC
- Run `git commit` without a message to update versions in `docs`. The same hook run keeps the `airflow` alias
  (`airflow-alias/pyproject.toml`) at the version of `airflow-core` with an exact `apache-airflow-core==` pin;
  never edit it by hand - the `check-version-consistency` hook fails when the alias drifts from core.
- Add supported Airflow version to `./scripts/ci/prek/supported_versions.py` and let prek do the job again.
  The `update-supported-versions` hook also rewrites the "Stable version" header and the installation
  `pip install` / constraints pins in `README.md`, and the latest published version constant in
  `airflow-core/src/airflow/utils/docs.py` and
  `airflow-core/src/airflow/ui/src/constants/latestPublishedAirflowVersion.ts` - verify that
  installation instructions work fine, and commit those files too.
- Update the build status badge in `README.md` to point to the new `vX-Y-test` branch (the `3.x` row in the
  build status table). The `uv run dev/update_github_branch_config.py X Y` script does this automatically.
- Add entry for default python version to `PROVIDERS_COMPATIBILITY_TESTS_MATRIX` in `src/airflow_breeze/global_constants.py`
  with the new Airflow version, and empty exclusion for providers. This list should be updated later when providers
  with minimum version for the next version of Airflow will be added in the future.
- Check `Apache Airflow is tested with` (stable version) in `README.md` has the same tested versions as in the tip of
  the stable branch in `dev/breeze/src/airflow_breeze/global_constants.py`
- Create `backport-to-vX-Y-test` label:

    ```shell script
    gh label create 'backport-to-vX-Y-test' --repo apache/airflow --description 'Backport to vX-Y-test' --color 0e8a16
    ```

- Update `.github/boring-cyborg.yml` and add `backport-to-vX-Y-test` auto-assignment for the new branch.
- Update the `DEFAULT_BRANCHES` list in `dev/sync_fork.sh` to replace the previous `vX-Y-test` entry
  with the newly cut `vX-Y-test` branch so contributors using the helper sync the current release branch
  by default.
- Update `.github/` configuration on `main` to add the new `vX-Y-test` branch (you can use the
  `uv run dev/update_github_branch_config.py X Y` helper script for this). The following files need updating:
  - `.github/dependabot.yml` — add `target-branch: vX-Y-test` entries for github-actions, pip, and npm ecosystems.
  - `.github/workflows/milestone-tag-assistant.yml` — add `vX-Y-test` to the push branches list.
  - `.github/workflows/basic-tests.yml` — update the release-management dry-run commands to test the new version.
  - `.github/workflows/ci-notification.yml` — switch the `workflow-status` matrix branch to the new branch.

  If the new branch is going through beta releases first, pause the automation that adds commits to
  `vX-Y-test` in the same PR, as described in
  [Beta releases: fast-forwarding `vX-Y-test` to `main`](#beta-releases-fast-forwarding-vx-y-test-to-main).
- Commit the above changes with the message `Update version to ${VERSION}`.
- Build the release notes:

  Preview with:

    ```shell script
    towncrier build --draft --version=${VERSION} --date=2021-12-15 --dir airflow-core --config airflow-core/newsfragments/config.toml
    ```


  Then remove the `--draft` flag to have towncrier build the release notes for real.

  If no significant changes were added in this release, add the header and put "No significant changes." (e.g. `2.1.4`).

  This will partly generate the release note based on the fragments (adjust to rst format). All PRs does not necessarily
  create a fragment to document its change, to generate the body of the release note based on the cherry picked commits:

  ```
  ./dev/airflow-github changelog v2-3-stable v2-3-test
  ```

- Commit the release note change.

- PR from the 'test' branch to the 'stable' branch

  Before you open it, run `breeze workflow-run upgrade-check --branch vX-Y-test`, which pushes the
  upgrade onto `vX-Y-test`, as described in
  [Before cutting a beta or an RC](#before-cutting-a-beta-or-an-rc-refresh-the-base-images-and-the-important-ci-versions),
  so the release is built on the latest base images.

  Cherry-picked commits often include provider dependency bumps (changes to `>=` constraints on
  `apache-airflow-providers-*` packages in `pyproject.toml`). CI blocks such changes by default —
  only Release Managers should perform them. To allow the PR to pass, add the
  `allow provider dependency bump` label (and `skip common compat check` if common.compat files
  changed). For example:

  ```shell script
  gh pr create \
    --base v3-2-stable \
    --head v3-2-test \
    --title "Airflow ${VERSION}: test to stable" \
    --label "allow provider dependency bump" \
    --label "skip common compat check" \
    --body "Sync v3-2-test into v3-2-stable for Airflow ${VERSION} release." \
    --web
  ```

> [!TIP]
> **Shortcut for first RC candidates:** When preparing the first RC candidate for a new minor release
> (e.g., 3.2.0rc1), it is unlikely to be approved on the first attempt — bugs are typically found during
> RC testing. In this case, the release manager can prepare the RC directly from the `v3-X-test` branch
> without opening a PR to `v3-X-stable`. This saves the overhead of creating and managing a PR that will
> likely need additional changes before GA. However, when using this shortcut, the release manager **must**
> verify that the full CI runs ("Tests (AMD)" and "Tests (ARM)" workflows) of the `v3-X-test` HEAD have
> succeeded before cutting the RC, as described in
> [Before cutting an RC: check the full run of the branch HEAD](#before-cutting-an-rc-check-the-full-run-of-the-branch-head).
> You can see them at:
> https://github.com/apache/airflow/actions/workflows/ci-amd.yml?query=event%3Aworkflow_dispatch+branch%3Av3-2-test
> (adjust the branch filter for the relevant `v3-X-test` branch, and check `ci-arm.yml` the same way).

- When the PR is approved (or when using the shortcut above), install `dev/breeze` in a virtualenv:

    ```shell script
    uv pip install -e ./dev/breeze
    ```

- Set `GITHUB_TOKEN` environment variable. Needed in patch release for generating issue for testing of the RC.
    You can generate the token by following [this link](https://github.com/settings/tokens/new?description=Read%20sssues&scopes=repo:status)

    ```shell script
    export GITHUB_TOKEN="my_token"
    ```

- Configure a short-lived PyPI token for this upload only. **Until Trusted
  Publishing is deployed for apache-airflow on PyPI**, the recommended
  practice is:

  1. Log in to https://pypi.org and create an API token right before the
     upload step. **Scope caveat:** you would ideally create a
     project-scoped token for `apache-airflow` alone, but PyPI only
     allows project-scoped tokens for projects you already own/maintain on
     that account. Most Airflow release managers do not have per-project
     owner rights on `apache-airflow`, so in practice you will need to
     create an account-wide ("all projects") token. That is acceptable
     **only if** you treat it as single-use and delete it immediately
     after the upload (step 4 below). Never keep an all-projects token on
     disk longer than the upload itself.
  2. Put it in `~/.pypirc` (or export as `TWINE_USERNAME=__token__`
     `TWINE_PASSWORD=pypi-...`).
  3. Run the `start-rc-process` command (below) — it uploads to PyPI under
     the hood.
  4. **Immediately delete the token** from the PyPI web UI after the upload
     completes. Do not keep long-lived release-manager tokens on disk.

  This is a defence-in-depth practice: the RM machine becomes a one-time
  release vehicle, not a persistent point of compromise.

- Start the release candidate process by running the below command (If you have not generated a key yet, generate it by following instructions on
    http://www.apache.org/dev/openpgp.html#key-gen-generate-key):

    ```shell script
    git checkout main
    git pull # Ensure that the script is up-to-date
    breeze release-management start-rc-process \
        --version ${VERSION_RC} \
        --previous-version ${PREVIOUS_VERSION} \
        --task-sdk-version ${TASK_SDK_VERSION_RC} \
        --sync-branch ${SYNC_BRANCH}
   ```

   Note: when it reaches the constraints step, `start-rc-process` triggers the `Release
   constraints` workflow and waits. The candidate resolves constraints of its own rather than
   tagging the `constraints-X-Y` branch tip, and it resolves them **allowing pre-releases for the
   providers** — the providers of the wave being voted on exist on PyPI only as `rcN` versions, so
   constraints that refused them could not describe what a tester is asked to install. The
   allowance is scoped to `apache-airflow-providers-*`; no other package can resolve to a
   pre-release, so a beta of some third-party library cannot slip into what the candidate ships.

   The result is committed onto the shared `constraints-X-Y` branch and tagged
   `constraints-${VERSION_RC}`. There is no `constraints-${VERSION_RC}` branch — a branch with the
   same name as the tag would make the name ambiguous, so the workflow fails if it finds one.

   The regular constraints generation for the `vX-Y-test` branch, which runs without
   pre-releases, keeps the `rcN` provider pins it finds on `constraints-X-Y` for as long as PyPI
   serves them, so it does not undo the candidate's constraints while the vote is on. A pinned
   candidate gives way once its final is published, and is dropped if it is yanked.

   **Testing the start-rc-process command:**
   Before running the actual release command, you can safely test it using:

   ```shell script
   # Test with dry-run (shows what would be executed without doing it).
   # --remote-name defaults to "upstream" per the project convention, so only
   # pass it explicitly if you set apache/airflow up under a different name.
   breeze release-management start-rc-process \
       --version ${VERSION_RC} \
       --previous-version ${PREVIOUS_VERSION} \
       --task-sdk-version ${TASK_SDK_VERSION_RC} \
       --sync-branch ${SYNC_BRANCH} \
       --dry-run
   ```

- Create issue in github for testing the release using this subject:

  ```shell script
  cat <<EOF
  Status of testing of Apache Airflow ${VERSION_RC}
  EOF
  ```

- Generate the body of the issue using the below command:

  ```shell script
    breeze release-management generate-issue-content-core --previous-release ${PREVIOUS_VERSION} --current-release ${VERSION_RC}
    ```

## Publish release candidate documentation (staging)

Documentation is an essential part of the product and should be made available to users.
In our cases, documentation for the pre-release versions is published in `staging` S3 bucket.
The documentation source code and build tools are available in the `apache/airflow` repository, so
you need to run several workflows to publish the documentation. More details about it can be found in
[Docs README](../docs/README.md) showing the architecture and workflows including manual workflows for
emergency cases.

We have two options publishing the documentation 1. Using breeze commands 2. Manually using GitHub Actions.:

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

### Using breeze commands

You can use the `breeze` command to publish the documentation.
The command does the following:

1. Triggers [Publish Docs to S3](https://github.com/apache/airflow/actions/workflows/publish-docs-to-s3.yml).
2. Triggers workflow in apache/airflow-site to refresh
3. Triggers S3 to GitHub Sync

```shell script
breeze workflow-run publish-docs --ref <tag> --workflow-branch main --site-env <staging/live/auto> apache-airflow docker-stack task-sdk

# Example for RC
breeze workflow-run publish-docs --ref ${VERSION_RC} --workflow-branch main --site-env staging apache-airflow docker-stack task-sdk
```

The `--ref` parameter should be the tag of the release candidate you are publishing.

The `--workflow-branch main` parameter is required: Airflow is tagged on a `v3-*-test` branch, which has
no publishing workflows of its own, so its docs are built and published by the workflows of `main`.
These workflows build refs from Airflow 3.4 onwards. Refs of older releases, including `-docs` branches
made from them, lack Breeze options and scripts that the workflows use, so they cannot be republished
this way unless those are backported to the ref first.

The `--site-env` parameter should be set to `staging` for pre-release versions or `live` for final releases. the default option is `auto`
if the tag is rc it publishes to `staging` bucket, otherwise it publishes to `live` bucket.

Other available parameters can be found with:

```shell script
breeze workflow-run publish-docs --help
```

In case you publish the documentation from branch, you can specify `--airflow-version` and `--airflow-base-version`
parameters to specify which version of airflow you want to build the documentation for - as it cannot
be automatically derived from tag name. Normally both are automatically derived from the tag name.

One of the interesting features of publishing this way is that you can also rebuild historical version of
the documentation with patches applied to the documentation (if they can be applied cleanly).

You should specify the `--apply-commits` parameter with the list of commits you want to apply
separated by commas and the workflow will apply those commits to the documentation before
building it. (don't forget to add --skip-write-to-stable-folder if you are publishing
previous version of the distribution). Example:

```shell script
breeze workflow-run publish-docs --ref 3.4.0 --workflow-branch main --site-env staging \
  --apply-commits <commit-sha-1>,<commit-sha-2> \
  --skip-write-to-stable-folder \
  apache-airflow docker-stack task-sdk
```

### Manually using GitHub Actions

There are two steps to publish the documentation:

1. Publish the documentation to the `staging` S3 bucket.

The release manager publishes the documentation using GitHub Actions workflow
[Publish Docs to S3](https://github.com/apache/airflow/actions/workflows/publish-docs-to-s3.yml). By default `auto` selection should publish to the `staging` bucket - based on
the tag you use - pre-release tags go to staging. But you can also override it and specify the destination
manually to be `live` or `staging`.

You should specify 'apache-airflow docker-stack task-sdk' passed as packages to be
built.

After that step, the provider documentation should be available under https://airflow.stage.apache.org//
URL (RC PyPI packages are build with the staging urls) but stable links and drop-down boxes are not updated yet.

2. Invalidate Fastly cache, update version drop-down and stable links with the new versions of the documentation.

In order to do it, you need to run the [Build docs](https://github.com/apache/airflow-site/actions/workflows/build.yml)
workflow in `airflow-site` repository - but make sure to use `staging` branch.

After that workflow completes, the new version should be available in the drop-down list and stable links
should be updated, also Fastly cache will be updated

## Prepare production Docker Image RC

Production Docker images should be manually prepared and pushed by the release manager or another committer
who has access to Airflow's DockerHub. Note that we started releasing a multi-platform build, so you need
to have an environment prepared to build multi-platform images. You can achieve it with:

* GitHub Actions Manual Job (easiest)
* Emulation (very slow)
* Hardware builders if you have both AMD64 and ARM64 hardware locally

Building the image is triggered by running the
[Release PROD Images](https://github.com/apache/airflow/actions/workflows/release_dockerhub_image.yml) workflow.

Run it from ``main`` or from the release line's ``vX-Y-stable`` branch, never from ``vX-Y-test``: the
Docker Hub credentials are only available to runs from ``main`` and the ``vX-Y-stable`` branches.

The workflow builds the images in a staging repository in GitHub Container Registry
(``ghcr.io/apache/airflow/release-staging``), without the Docker Hub credentials. Once all of them are
built, its "Publish" jobs copy them to Docker Hub. Those jobs wait for the approval of another release
manager: ask one to open the workflow run and approve the ``dockerhub-release`` deployment. Nothing is
published to Docker Hub before that.

When you trigger it you need to pass Airflow Version (including the right `rc` suffix). The workflow will
normalize and verify version passed. When you are testing or want to release image faster you can also
select the check-box to limit the build to only AMD platform. This will speed up the build significantly.

![Release prod image](images/release_prod_image_rc.png)

The manual building is described in [MANUALLY_BUILDING_IMAGES.md](MANUALLY_BUILDING_IMAGES.md).

## Prepare Vote email on the Apache Airflow release candidate

- Send out a vote to the dev@airflow.apache.org mailing list:

Subject:

```shell script
cat <<EOF
[VOTE] Release Airflow ${VERSION} from ${VERSION_RC} & Task SDK ${TASK_SDK_VERSION} from ${TASK_SDK_VERSION_RC}
EOF
```

Body:

```shell script
cat <<EOF
Hey fellow Airflowers,

The release candidates for Apache Airflow ${VERSION_RC} and Task SDK ${TASK_SDK_VERSION_RC} are now available for testing!

This email is calling for a vote on the release, which will last at least 72 hours, from Friday, October 8, 2021 at 4:00 pm UTC
until Monday, October 11, 2021 at 4:00 pm UTC, and until 3 binding +1 votes have been received.

https://www.timeanddate.com/worldclock/fixedtime.html?msg=8&iso=20211011T1600&p1=1440

Status of testing of the release is kept in TODO:URL_OF_THE_ISSUE_HERE

Consider this my +1 binding vote.

Airflow ${VERSION_RC} is available at:
https://dist.apache.org/repos/dist/dev/airflow/${VERSION_RC}/

"apache-airflow" Meta package:
- *apache-airflow-${VERSION}-source.tar.gz* is a source release that comes with INSTALL instructions.
- *apache-airflow-${VERSION}.tar.gz* is the binary Python "sdist" release.
- *apache_airflow-${VERSION}-py3-none-any.whl* is the binary Python wheel "binary" release.

"apache-airflow-core" package:
- *apache_airflow_core-${VERSION}.tar.gz* is the binary Python "sdist" release.
- *apache_airflow_core-${VERSION}-py3-none-any.whl* is the binary Python wheel "binary" release.

"airflow" alias package (depends only on apache-airflow-core==${VERSION}):
- *airflow-${VERSION}.tar.gz* is the binary Python "sdist" release.
- *airflow-${VERSION}-py3-none-any.whl* is the binary Python wheel "binary" release.

Task SDK ${TASK_SDK_VERSION} is available at:
https://dist.apache.org/repos/dist/dev/airflow/task-sdk/${TASK_SDK_VERSION}/

"apache-airflow-task-sdk" package:
- *apache_airflow_task_sdk-${TASK_SDK_VERSION}.tar.gz* is the binary Python "sdist" release.
- *apache_airflow_task_sdk-${TASK_SDK_VERSION}-py3-none-any.whl* is the binary Python wheel "binary" release.

Public keys are available at:
https://dist.apache.org/repos/dist/release/airflow/KEYS

Please vote accordingly:

[ ] +1 approve
[ ] +0 no opinion
[ ] -1 disapprove with the reason

Only votes from PMC members are binding, but all members of the community
are encouraged to test the release and vote with "(non-binding)".

The test procedure for PMC members is described in:
https://github.com/apache/airflow/blob/main/dev/README_RELEASE_AIRFLOW.md#verify-the-release-candidate-by-pmc-members

The test procedure for contributors and members of the community who would like to test this RC is described in:
https://github.com/apache/airflow/blob/main/dev/README_RELEASE_AIRFLOW.md#verify-the-release-candidate-by-contributors

Please note that the version number excludes the 'rcX' string, so it's now
simply ${VERSION} for Airflow package and ${TASK_SDK_VERSION} for Task SDK. This will allow us to rename the artifact without modifying
the artifact checksums when we actually release.

Docs (for preview):
https://airflow.staged.apache.org/docs/apache-airflow/${VERSION}

Release Notes:
- https://github.com/apache/airflow/blob/${VERSION_RC}/RELEASE_NOTES.rst
- https://airflow.staged.apache.org/docs/apache-airflow/${VERSION}/release_notes.html (Rendered HTML)

Testing Instructions using PyPI:
You can build a virtualenv that installs this and other required packages (e.g. task sdk), like this:

uv venv
uv pip install -U \\
  apache-airflow==${VERSION_RC} \\
  apache-airflow-core==${VERSION_RC} \\
  apache-airflow-task-sdk==${TASK_SDK_VERSION_RC}

Constraints files are at https://github.com/apache/airflow/tree/constraints-${VERSION_RC}

Cheers,
<your name>
EOF
```

Note, For RC2/3 you may refer to shorten vote period as agreed in mailing list [thread](https://lists.apache.org/thread/cv194w1fqqykrhswhmm54zy9gnnv6kgm).

# Verify the release candidate by PMC members

PMC members should perform the manual verification steps below.

Optionally, you can also run the automated Breeze verification via `breeze release-management verify-rc-by-pmc` as a
cross-check after completing the manual steps (see
[Optional: Automated verification using Breeze](#optional-automated-verification-using-breeze)).

> [!NOTE]
> `verify-rc-by-pmc` is **experimental** and can change without notice. If you choose to use it, treat it only as an
> additional validation step after completing the manual verification below, and compare the results. Do not use it
> as the sole verification method.

PMC members should verify the releases in order to make sure the release is following the
[Apache Legal Release Policy](http://www.apache.org/legal/release-policy.html).

At least 3 (+1) votes should be recorded in accordance to
[Votes on Package Releases](https://www.apache.org/foundation/voting.html#ReleaseVotes)

The legal checks include:

* verifying if packages can be reproducibly built from sources
* checking if the packages are present in the right dist folder on svn
* verifying if all the sources have correct licences
* verifying if release manager signed the releases with the right key
* verifying if all the checksums are valid for the release

## Reproducible package check

Airflow supports reproducible builds, which means that the packages prepared from the same sources should
produce binary identical packages in reproducible way. You should check if the packages can be
binary-reproduced when built from the sources.

Checkout airflow sources and build packages in dist folder (replace X.Y.Zrc1 with the version
you are checking):

```shell script
VERSION=X.Y.Z
VERSION_SUFFIX=rc1
VERSION_RC=${VERSION}${VERSION_SUFFIX}
TASK_SDK_VERSION=X.Y.Z
TASK_SDK_VERSION_RC=${TASK_SDK_VERSION}${VERSION_SUFFIX}
git fetch upstream --tags
git checkout ${VERSION_RC}
export AIRFLOW_REPO_ROOT=$(pwd)
rm -rf dist/*
breeze release-management prepare-airflow-distributions --distribution-format both --version-suffix ""
breeze release-management prepare-task-sdk-distributions --distribution-format both --version-suffix ""
breeze release-management prepare-tarball --tarball-type apache_airflow --version ${VERSION} --version-suffix ${VERSION_SUFFIX}
```

The `prepare-*-distributions` by default will use Dockerized approach and building of the packages
will be done in a docker container.  However, if you have  `hatch` installed locally you can use
`--use-local-hatch` flag and it will build and use  docker image that has `hatch` installed.

```bash
breeze release-management prepare-airflow-distributions --distribution-format both --use-local-hatch --version-suffix ""
breeze release-management prepare-task-sdk-distributions --distribution-format both --use-local-hatch --version-suffix ""
breeze release-management prepare-tarball --tarball-type apache_airflow --version ${VERSION} --version-suffix ${VERSION_SUFFIX}
```

This is generally faster and requires less resources/network bandwidth. Note that you have to
do it before preparing the tarball as preparing packages cleans up dist folder from
apache-airflow artifacts as it uses hatch's `-c` build flag.

The `prepare-*-distributions` commands (no matter if docker or local hatch is used) should produce the
reproducible `.whl`, `.tar.gz` packages in the dist folder. `prepare-airflow-distributions` builds the
`airflow` alias (`airflow-X.Y.Z.tar.gz`, `airflow-X.Y.Z-py3-none-any.whl`) together with `apache-airflow` and
`apache-airflow-core`, so the comparison loop below covers it.

The `prepare-tarball` command should produce reproducible `-source.tar.gz` tarball of sources.

Change to the directory where you have the packages from svn:

```shell script
# First clone the repo if you do not have it
cd ..
[ -d asf-dist ] || svn checkout --depth=immediates https://dist.apache.org/repos/dist asf-dist
svn update --set-depth=infinity asf-dist/dev/airflow

# Then compare the packages
cd asf-dist/dev/airflow/${VERSION_RC}
for i in *.whl *.tar.gz
do
  echo "Checking if $(basename $i) is the same as ${AIRFLOW_REPO_ROOT}/dist/$(basename $i)"
  diff "$(basename $i)" "${AIRFLOW_REPO_ROOT}/dist/$(basename $i)" && echo "OK"
done
cd ../task-sdk/${TASK_SDK_VERSION_RC}
for i in *.whl *.tar.gz
do
  echo "Checking if $(basename $i) is the same as ${AIRFLOW_REPO_ROOT}/dist/$(basename $i)"
  diff "$(basename $i)" "${AIRFLOW_REPO_ROOT}/dist/$(basename $i)" && echo "OK"
done
```

The output should be empty (files are identical).
In case the files are different, you should see:

```
Binary files apache_airflow-2.9.0.tar.gz and .../apache_airflow-2.9.0.tar.gz differ
```



## SVN check

The files should be present in the sub-folder of
[Airflow dist](https://dist.apache.org/repos/dist/dev/airflow/)

The following files should be present (each with its `.asc` and `.sha512`):

* `apache-airflow-X.Y.Z-source.tar.gz`
* `apache_airflow-X.Y.Z.tar.gz`, `apache_airflow-X.Y.Z-py3-none-any.whl`
* `apache_airflow_core-X.Y.Z.tar.gz`, `apache_airflow_core-X.Y.Z-py3-none-any.whl`
* `airflow-X.Y.Z.tar.gz`, `airflow-X.Y.Z-py3-none-any.whl` (the `airflow` alias, from 3.5.0 on)

As a PMC member, you should be able to clone the SVN repository
or update it if you already checked it out:

```shell script
cd ${AIRFLOW_REPO_ROOT}
cd ..
[ -d asf-dist ] || svn checkout --depth=immediates https://dist.apache.org/repos/dist asf-dist
svn update --set-depth=infinity asf-dist/dev/airflow
```

Set an environment variable: PATH_TO_AIRFLOW_SVN to the root of folder where you clone the SVN repository:

```shell scrupt
cd asf-dist/dev/airflow
export PATH_TO_AIRFLOW_SVN=$(pwd -P)
```

Optionally you can use the `breeze release-management check-release-files` command to verify that all expected files are
present in SVN. This command may also help with verifying installation of the packages.

```shell script
breeze release-management check-release-files airflow --version ${VERSION_RC} --path-to-airflow-svn=${PATH_TO_AIRFLOW_SVN}
```

You will see commands that you can execute to check installation of the distributions in containers.

```shell script
breeze release-management check-release-files task-sdk --version ${TASK_SDK_VERSION_RC} --path-to-airflow-svn=${PATH_TO_AIRFLOW_SVN}
```

You will see commands that you can execute to check installation of the distributions in containers.

## Alias check

The `airflow` alias is a wheel without code that depends on `apache-airflow-core==X.Y.Z` and declares the same
`airflow` command as core, so that `pip install airflow` and `uvx airflow` work. It is voted on together with
core. Besides the usual checks (reproducible build, signature, checksum), verify that the artifacts of this
vote work together. The script builds nothing: it installs the candidate from the release directory in a
throw-away `uv` environment, runs `uvx airflow bootstrap demo` and checks that `uv run pipeline.py` prints
`total: 12`, and that `uv run pipeline.py --task total` adds a try to the same Dag run without touching the
tries of the upstream tasks.

```shell script
cd ${AIRFLOW_REPO_ROOT}
uv run dev/verify_airflow_alias.py \
    --find-links ${PATH_TO_AIRFLOW_SVN}/${VERSION_RC} \
    --find-links ${PATH_TO_AIRFLOW_SVN}/task-sdk/${TASK_SDK_VERSION_RC}
```

Everything that is not part of the vote (third-party dependencies, providers) comes from PyPI.

## Licence check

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
rm -rf /tmp/apache-airflow-src && mkdir -p /tmp/apache-airflow-src && tar -xzf ${PATH_TO_AIRFLOW_SVN}/${VERSION_RC}/apache_airflow*-source.tar.gz --strip-components 1 -C /tmp/apache-airflow-src
```

Run the check:

```shell script
cp ${AIRFLOW_REPO_ROOT}/.rat-excludes /tmp/apache-airflow-src/.rat-excludes
java -jar /tmp/apache-rat-0.18/apache-rat-0.18.jar --input-exclude-file /tmp/apache-airflow-src/.rat-excludes /tmp/apache-airflow-src/ | grep -E "! |INFO: "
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


## Signature check

Make sure you have imported into your GPG the PGP key of the person signing the release. You can find the valid keys in
[KEYS](https://dist.apache.org/repos/dist/release/airflow/KEYS).

You can import the whole KEYS file:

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

Once you have the keys, the signatures can be verified after switching to the directory where you have the
release packages:

```shell script
cd ${PATH_TO_AIRFLOW_SVN}/${VERSION_RC}
echo
echo "Checking Airflow ${VERSION_RC} Signatures"
echo
for i in *.asc
do
   echo -e "Checking $i\n"; gpg --verify $i
done
cd ../task-sdk/${TASK_SDK_VERSION_RC}
echo
echo "Checking TaskSDK ${TASK_SDK_VERSION_RC} Signatures"
echo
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
Checking Airflow 3.1.8rc1 Signatures

Checking apache_airflow-3.1.8-py3-none-any.whl.asc

gpg: assuming signed data in 'apache_airflow-3.1.8-py3-none-any.whl'
gpg: Signature made Fri 06 Mar 2026 11:13:05 AM CET
gpg:                using EDDSA key 5055919906242571E5B0CC5A1846E140F733C4B2
gpg: Good signature from "Rahul Vats <rah.sharma11@gmail.com>" [unknown]
gpg: WARNING: This key is not certified with a trusted signature!
gpg:          There is no indication that the signature belongs to the owner.
Primary key fingerprint: 5055 9199 0624 2571 E5B0  CC5A 1846 E140 F733 C4B2
Checking apache_airflow-3.1.8-source.tar.gz.asc

gpg: assuming signed data in 'apache_airflow-3.1.8-source.tar.gz'
gpg: Signature made Fri 06 Mar 2026 11:13:06 AM CET
gpg:                using EDDSA key 5055919906242571E5B0CC5A1846E140F733C4B2
gpg: Good signature from "Rahul Vats <rah.sharma11@gmail.com>" [unknown]
gpg: WARNING: This key is not certified with a trusted signature!
gpg:          There is no indication that the signature belongs to the owner.
Primary key fingerprint: 5055 9199 0624 2571 E5B0  CC5A 1846 E140 F733 C4B2
Checking apache_airflow-3.1.8.tar.gz.asc

gpg: assuming signed data in 'apache_airflow-3.1.8.tar.gz'
gpg: Signature made Fri 06 Mar 2026 11:13:06 AM CET
gpg:                using EDDSA key 5055919906242571E5B0CC5A1846E140F733C4B2
gpg: Good signature from "Rahul Vats <rah.sharma11@gmail.com>" [unknown]
gpg: WARNING: This key is not certified with a trusted signature!
gpg:          There is no indication that the signature belongs to the owner.
Primary key fingerprint: 5055 9199 0624 2571 E5B0  CC5A 1846 E140 F733 C4B2
Checking apache_airflow_core-3.1.8-py3-none-any.whl.asc

gpg: assuming signed data in 'apache_airflow_core-3.1.8-py3-none-any.whl'
gpg: Signature made Fri 06 Mar 2026 11:13:05 AM CET
gpg:                using EDDSA key 5055919906242571E5B0CC5A1846E140F733C4B2
gpg: Good signature from "Rahul Vats <rah.sharma11@gmail.com>" [unknown]
gpg: WARNING: This key is not certified with a trusted signature!
gpg:          There is no indication that the signature belongs to the owner.
Primary key fingerprint: 5055 9199 0624 2571 E5B0  CC5A 1846 E140 F733 C4B2
Checking apache_airflow_core-3.1.8.tar.gz.asc

gpg: assuming signed data in 'apache_airflow_core-3.1.8.tar.gz'
gpg: Signature made Fri 06 Mar 2026 11:13:05 AM CET
gpg:                using EDDSA key 5055919906242571E5B0CC5A1846E140F733C4B2
gpg: Good signature from "Rahul Vats <rah.sharma11@gmail.com>" [unknown]
gpg: WARNING: This key is not certified with a trusted signature!
gpg:          There is no indication that the signature belongs to the owner.
Primary key fingerprint: 5055 9199 0624 2571 E5B0  CC5A 1846 E140 F733 C4B2

Checking TaskSDK 1.1.8rc1 Signatures

Checking apache_airflow_task_sdk-1.1.8-py3-none-any.whl.asc

gpg: assuming signed data in 'apache_airflow_task_sdk-1.1.8-py3-none-any.whl'
gpg: Signature made Fri 06 Mar 2026 11:13:05 AM CET
gpg:                using EDDSA key 5055919906242571E5B0CC5A1846E140F733C4B2
gpg: Good signature from "Rahul Vats <rah.sharma11@gmail.com>" [unknown]
gpg: WARNING: This key is not certified with a trusted signature!
gpg:          There is no indication that the signature belongs to the owner.
Primary key fingerprint: 5055 9199 0624 2571 E5B0  CC5A 1846 E140 F733 C4B2
Checking apache_airflow_task_sdk-1.1.8.tar.gz.asc

gpg: assuming signed data in 'apache_airflow_task_sdk-1.1.8.tar.gz'
gpg: Signature made Fri 06 Mar 2026 11:13:05 AM CET
gpg:                using EDDSA key 5055919906242571E5B0CC5A1846E140F733C4B2
gpg: Good signature from "Rahul Vats <rah.sharma11@gmail.com>" [unknown]
gpg: WARNING: This key is not certified with a trusted signature!
gpg:          There is no indication that the signature belongs to the owner.
Primary key fingerprint: 5055 9199 0624 2571 E5B0  CC5A 1846 E140 F733 C4B2
```

## SHA512 sum check

Run this:

```shell script
cd ${PATH_TO_AIRFLOW_SVN}/${VERSION_RC}
echo
echo "Checking Airflow ${VERSION_RC} Checksums"
echo
for i in *.sha512
do
    echo "Checking $i"; shasum -a 512 `basename $i .sha512 ` | diff - $i
done
cd ../task-sdk/${TASK_SDK_VERSION_RC}
echo
echo "Checking TaskSDK ${TASK_SDK_VERSION_RC} Checksums"
echo
for i in *.sha512
do
    echo "Checking $i"; shasum -a 512 `basename $i .sha512 ` | diff - $i
done
```

You should get output similar to:

```
Checking Airflow 3.1.8rc1 Checksums

Checking apache_airflow-3.1.8-py3-none-any.whl.sha512
Checking apache_airflow-3.1.8-source.tar.gz.sha512
Checking apache_airflow-3.1.8.tar.gz.sha512
Checking apache_airflow_core-3.1.8-py3-none-any.whl.sha512
Checking apache_airflow_core-3.1.8.tar.gz.sha512

Checking TaskSDK 1.1.8rc1 Checksums

Checking apache_airflow_task_sdk-1.1.8-py3-none-any.whl.sha512
Checking apache_airflow_task_sdk-1.1.8.tar.gz.sha512
```

## Optional: Automated verification using Breeze

If you want to run the automated cross-check, use `breeze release-management verify-rc-by-pmc`.

What the automation does (high level):

* Validates expected SVN files, signatures, checksums, Apache RAT licenses, and reproducible builds.
* Uses a detached git worktree for reproducible builds so it can build from the release tag without
  changing your current checkout (and still use the latest Breeze code).
* Fails early if the SVN working copy is locked (to avoid hanging on `svn` commands).

If the automation output disagrees with your manual verification, treat the manual results as authoritative and
report the discrepancy.

For the full command documentation see
[Breeze Command to verify RC](breeze/doc/09_release_management_tasks.rst).

Example (run all checks):

```shell script
breeze release-management verify-rc-by-pmc \
  --distribution airflow \
  --version ${VERSION_RC} \
  --task-sdk-version ${TASK_SDK_VERSION_RC} \
  --path-to-airflow-svn ~/asf-dist/dev/airflow \
  --verbose
```

Example (only signatures + checksums):

```shell script
breeze release-management verify-rc-by-pmc \
  --distribution airflow \
  --version ${VERSION_RC} \
  --task-sdk-version ${TASK_SDK_VERSION_RC} \
  --path-to-airflow-svn ~/asf-dist/dev/airflow \
  --checks signatures,checksums
```


# Verify the release candidate by Contributors

This can be done (and we encourage to) by any of the Contributors. In fact, it's best if the
actual users of Apache Airflow test it in their own staging/test installations. Each release candidate
is available on PyPI apart from SVN packages, so everyone should be able to install
the release candidate version.

But you can use any of the installation methods you prefer (you can even install it via the binary wheels
downloaded from the SVN).

## Installing release candidate in your local virtual environment

```shell script
pip install apache-airflow==<VERSION>rc<X>
```

Optionally it can be followed with constraints

```shell script
pip install apache-airflow==<VERSION>rc<X> \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-<VERSION>rc<X>/constraints-3.11.txt"
```

Note that the constraints contain python version that you are installing it with.

You can use any of the installation methods you prefer (you can even install it via the binary wheel
downloaded from the SVN).

There is also an easy way of installation with Breeze if you have the latest sources of Apache Airflow.
Running the following command will use tmux inside breeze, create `admin` user and run Webserver & Scheduler:

```shell script
breeze start-airflow --use-airflow-version 3.1.3rc1 --python 3.11 --backend postgres
```

You can also choose different executors and extras to install when you are installing airflow this way. For
example in order to run Airflow with CeleryExecutor and install celery, google and amazon provider (as of
Airflow 2.7.0, you need to have celery provider installed to run Airflow with CeleryExecutor) you can run:

```shell script
breeze start-airflow --use-airflow-version 3.1.3rc1 --python 3.11 --backend postgres \
  --executor CeleryExecutor --airflow-extras "celery,google,amazon"
```


Once you install and run Airflow, you should perform any verification you see as necessary to check
that the Airflow works as you expected.

Breeze also allows you to easily build and install pre-release candidates including providers by following
simple instructions described in
[Manually testing release candidate packages](https://github.com/apache/airflow/blob/main/contributing-docs/testing/testing-packages.rst)

# Publish the final Apache Airflow release

## Release or yank the outstanding provider candidates

The constraints of the final release cannot pin a provider release candidate, and they will not
silently pass over one either. If the candidate's constraints pinned providers at `rcN` versions
(see the `start-rc-process` note above), every one of them must be cleared before `start-release`
reaches its constraints step:

* **release it** - the provider vote passed and its final version is published on PyPI, or
* **yank it** on PyPI - it is not going to be released; yanked versions are skipped.

Until then, the `Release constraints` workflow for the final version fails, listing every
provider whose newest version on PyPI is a candidate that is neither released nor yanked. To see
which providers the candidate pinned:

```shell script
curl -s "https://raw.githubusercontent.com/apache/airflow/constraints-${VERSION_RC}/constraints-3.13.txt" \
  | grep -E '^apache-airflow-providers-.*(a|b|rc)[0-9]+$'
```

Agree with the providers' release manager on the decision early in the vote, so the final
release does not wait on it.

If the provider wave is independent of this release and you deliberately want to ship the final
against the currently-released providers - for example an accelerated core release that overlaps a
wave carrying breaking provider majors the release was not tested against - you can override the
guard. ``start-release`` checks for pending provider candidates before anything is uploaded and
asks whether to proceed; answer ``y`` to pin the currently-released providers, or ``n`` to stop the
release until the candidates are released or yanked. The standalone workflow takes the same override:

```shell script
breeze workflow-run release-constraints --version ${VERSION} --ref v3-1-stable \
  --fail-on-pending-provider-candidates false
```

The constraints still never pin a release candidate; the override only lets the run pin the newest
*final* of each provider instead of stopping. The pending candidates are simply left out, exactly
as they were before they were cut.

## Summarize the voting for the Apache Airflow release

Once the vote has been passed, you will need to send a result vote to dev@airflow.apache.org:

Subject:

```
[RESULT][VOTE] Release Airflow 3.1.3 from 3.1.3rc1 & Task SDK 1.1.3 from 1.1.3rc1
```

Message:

```
Hello,

The vote to release Apache Airflow version 3.1.3 based on 3.1.3rc3 & Task SDK 1.1.3 from 1.1.3rc3 is now closed.

The vote PASSED with 6 binding "+1", 4 non-binding "+1" and 0 "-1" votes:

"+1" Binding votes:
- Kaxil Naik
- Jens Scheffler
- Jarek Potiuk
- Ash Berlin-Taylor
- Hussein Awala
- Amogh Desai

"+1" non-Binding votes:
- Wei Lee
- Pavankumar Gopidesu
- Ankit Chaurasia
- Rahul Vats

Vote thread: https://lists.apache.org/thread/f72gglg5vdxnfmjqtjlhwgvn2tnh4gx4

I will continue with the release process, and the release announcement will follow shortly.

Cheers,
<your name>
```

## Publish release to SVN

You need to migrate the RC artifacts that passed to this repository:
https://dist.apache.org/repos/dist/release/airflow/
(The migration should include renaming the files so that they no longer have the RC number in their filenames.)

The best way of doing this is to svn cp between the two repos (this avoids having to upload the binaries again, and gives a clearer history in the svn commit logs):

Before running `start-release`, configure a short-lived PyPI token for this
upload only. **Until Trusted Publishing is deployed for apache-airflow on
PyPI**, the recommended practice is:

1. Log in to https://pypi.org and create an API token right before the
   upload step. **Scope caveat:** you would ideally create a project-scoped
   token for `apache-airflow` alone, but PyPI only allows project-scoped
   tokens for projects you already own/maintain on that account. Most
   Airflow release managers do not have per-project owner rights on
   `apache-airflow`, so in practice you will need to create an account-wide
   ("all projects") token. That is acceptable **only if** you treat it as
   single-use and delete it immediately after the upload (step 4 below).
   Never keep an all-projects token on disk longer than the upload itself.
2. Put it in `~/.pypirc` (or export as `TWINE_USERNAME=__token__`
   `TWINE_PASSWORD=pypi-...`).
3. Run the `start-release` command below — it uploads to PyPI under the hood.
4. **Immediately delete the token** from the PyPI web UI after the upload
   completes. Do not keep long-lived release-manager tokens on disk.

This is a defence-in-depth practice: the RM machine becomes a one-time
release vehicle, not a persistent point of compromise.

```shell script
export VERSION=3.1.3
export TASK_SDK_VERSION=1.1.3
export PREVIOUS_RELEASE=3.1.2
# cd to the airflow repo directory and set the environment variable below
export AIRFLOW_REPO_ROOT=$(pwd)
# start the release process by running the below command
breeze release-management start-release \
    --version ${VERSION} \
    --task-sdk-version ${TASK_SDK_VERSION}
```

Note: The `--task-sdk-version` parameter is optional. If you are releasing Airflow without a corresponding Task SDK release, you can omit this parameter.

Note: When it reaches the constraints step, `start-release` resolves the constraints again rather
than promoting the ones the RC was cut with. The RC constraints deliberately pin pre-releases -
that wave's providers exist on PyPI only as `rcN` versions at candidate time - so they can never
become the released constraints by retagging. The regeneration runs without pre-releases against
the same providers now published as finals, commits the result onto the `constraints-X-Y` branch,
pushes it, and tags it `constraints-${VERSION}`. That commit is what makes the released
constraints the new baseline, so refreshing the branch beforehand (see
[MANUALLY_GENERATING_IMAGE_CACHE_AND_CONSTRAINTS.md](MANUALLY_GENERATING_IMAGE_CACHE_AND_CONSTRAINTS.md))
is no longer necessary.

The resolution runs on CI runners through the `Release constraints` workflow, so the release
manager's machine does not need a CI image for every supported Python. `start-release` triggers it
and waits. You can also run it on its own - to redo a candidate's constraints, or to produce them
for a release cut before this existed:

```shell script
breeze workflow-run release-constraints --version ${VERSION} --ref v3-1-stable
```

The workflow derives the stage from `--version` alone, so there is no separate switch that could
disagree with the version:

| `--version` | Provider pins | Lands on | Tagged |
|---|---|---|---|
| `3.3.1rc1` | newest in PyPI, `rcN` included | `constraints-3-3` (commit) | `constraints-3.3.1rc1` |
| `3.3.1` | newest final in PyPI | `constraints-3-3` (commit) | `constraints-3.3.1` |

The providers are pinned rather than resolved: every `apache-airflow-providers-*` is named with
`==` at the newest version PyPI can install, so the constraints record what is actually published
instead of whatever the resolver settles on. A candidate takes the wave's `rcN` versions along with
it - a pre-release only wins by sorting above every final release, by being uploaded after the
provider's last final release, and by being the provider's most recently uploaded candidate that
has no final release of its own. So a provider without a candidate in the wave keeps its release,
and an abandoned candidate (say `2.0.0rc1`, left behind while `1.22.0` or `1.23.0rc1` was
uploaded after it) is passed over even though its version sorts higher - and it does not count as
pending for a final either. A final never pins a candidate, which is what makes it
impossible for a released constraints file to carry an `rc` pin - and it fails instead of passing
one over: a provider whose newest version on PyPI is a candidate must be released or yanked first
(see [Release or yank the outstanding provider candidates](#release-or-yank-the-outstanding-provider-candidates)).
Yanked versions are skipped. Nothing else in the dependency graph can resolve to a pre-release,
since no other requirement mentions one.

Re-running the workflow for the same candidate adds another commit onto `constraints-X-Y` and
re-creates the candidate's tag on it, so redoing a candidate's constraints just works. If a
leftover `constraints-${VERSION}` branch exists (from when candidates had a branch of their own),
the workflow stops and asks for it to be deleted first.


4. Make sure to update Airflow version in ``v3-*-test`` branch after cherry-picking to X.Y.1 in
   ``airflow/__init__.py``


## Publish the `airflow` alias on PyPI

> [!IMPORTANT]
> **Pending PMC authorization.** Nothing in this section may be run until the PMC has decided to claim the
> `airflow` name on PyPI and holds it. Until then, answer **no** to the prompts about the alias in
> `start-rc-process` and `start-release`: the artifacts are still built, voted on, and copied to SVN, they are
> just not uploaded.
>
> **Pending PMC decision on the uninstall.** The AIP lets the alias ship only after release tests of install,
> upgrade and uninstall show that the remaining command runs core. The uninstall test does not show that yet:
> `pip uninstall airflow`, `uv pip uninstall airflow` and `uv sync` in a project that no longer lists `airflow`
> remove the `airflow` command that core still needs (the strict xfails of
> `test_command_survives_uninstalling_the_alias` and `test_command_survives_dropping_the_alias_from_a_project`
> in `airflow-alias/tests/test_lifecycle.py`). The PMC decides whether to accept the recovery described in
> [airflow-alias/README.md](../airflow-alias/README.md) or to change the alias. Do not upload the alias before
> that decision.

The `airflow` distribution (`airflow-alias/`) is voted on and released together with `apache-airflow-core` at
the same version, and it depends on exactly that core version. Do not publish it on its own or at another
time than core: `pip install airflow` would resolve to an alias whose core does not exist yet.

1. **Obtain the PyPI name** (PMC). `airflow` on PyPI is held by a placeholder from 2018 that the project does
   not own. The PMC requests the transfer of the name to the Apache Airflow PyPI organization through the
   PyPI name-transfer process ([PEP 541](https://peps.python.org/pep-0541/)). Do not continue before the
   project owns the name.
2. **Publish the alias with core.** `breeze release-management start-release` (and `start-rc-process` for
   release candidates) asks, in a prompt of its own, whether to upload the `airflow` alias right after it
   uploaded `apache-airflow` and `apache-airflow-core`. Answer yes only when step 1 is done and the PMC has decided about the uninstall (see the note above). The token must be allowed to upload to the
   `airflow` project: a project-scoped `apache-airflow` token is not enough, so use the same single-use
   account-wide token as for the other packages and delete it right after the upload. To upload by hand:

    ```shell script
    # in the directory that holds the released files
    twine upload -r pypi airflow-*.whl airflow-${VERSION}.tar.gz
    ```

3. **Run the smoke test against PyPI**, from a machine that only has `uv`:

    ```shell script
    cd ${AIRFLOW_REPO_ROOT}
    uv run dev/verify_airflow_alias.py --pypi --version ${VERSION}
    ```

    It runs `uvx airflow bootstrap demo`, `uv run pipeline.py` (expects `total: 12`) and
    `uv run pipeline.py --task total` (expects one more try of `total` in the same Dag run and unchanged
    tries of the tasks upstream of it). PyPI may need a few minutes to serve the new files.
4. **Yank the placeholder releases** (PMC, on the project page of `airflow` on PyPI: *Manage* -> *Releases* ->
   *Options* -> *Yank*, reason: "Superseded by the Apache Airflow `airflow` distribution"). The alias requires
   Python 3.11+, so without the yank `pip install airflow` on an older Python would still fall back to the
   placeholder. Do this after step 3 succeeded; a yanked release stays installable through an exact `==` pin.

Users who remove the alias with `pip uninstall airflow`, `uv pip uninstall airflow` or `uv sync` while keeping
core lose the `airflow` command, because the alias and core install the same script.
[airflow-alias/README.md](../airflow-alias/README.md) lists the one-line recovery for each.

## Manually prepare production Docker Image

Building the image is triggered by running the
[Release PROD Images](https://github.com/apache/airflow/actions/workflows/release_dockerhub_image.yml) workflow.

When you trigger it you need to pass:

* Airflow Version
* Optional "true" in skip latest field if you do not want to re-tag the latest image

Run the workflow from ``main`` or from the release line's ``vX-Y-stable`` branch, never from ``vX-Y-test``.

As for the release candidates, the images are published to Docker Hub only once another release manager
approves the ``dockerhub-release`` deployment of the run.

![Release prod image](images/release_prod_image.png)

Note that by default the `latest` images tagged are aliased to the just released image which is the usual
way we release. For example when you are releasing 2.3.N image and 2.3 is our latest branch the new image is
marked as "latest".

In case we are releasing (which almost never happens so far) a critical bugfix release in one of
the older branches, you should set the "skip" field to true.

## Verify production images

```shell script
for PYTHON in 3.11 3.12 3.13 3.14
do
    docker pull apache/airflow:${VERSION}-python${PYTHON}
    breeze prod-image verify --image-name apache/airflow:${VERSION}-python${PYTHON}
done
docker pull apache/airflow:${VERSION}
breeze prod-image verify --image-name apache/airflow:${VERSION}
```

## Publish final documentation

Documentation is an essential part of the product and should be made available to users.
In our cases, documentation for the released versions is published in the `live` S3 bucket, and the site is
kept in a separate repository - [`apache/airflow-site`](https://github.com/apache/airflow-site),
but the documentation source code and build tools are available in the `apache/airflow` repository, so
you need to run several workflows to publish the documentation. More details about it can be found in
[Docs README](../docs/README.md) showing the architecture and workflows including manual workflows for
emergency cases.

We have two options publishing the documentation 1. Using breeze commands 2. Manually using GitHub Actions.:

### Using breeze commands

You can use the `breeze` command to publish the documentation.
The command does the following:

1. Triggers [Publish Docs to S3](https://github.com/apache/airflow/actions/workflows/publish-docs-to-s3.yml).
2. Triggers workflow in apache/airflow-site to refresh
3. Triggers S3 to GitHub Sync. For the `live` bucket, the sync does not push to `main` of
   [`apache/airflow-site-archive`](https://github.com/apache/airflow-site-archive) directly: it pushes to
   the `sync-s3-to-github` branch and opens (or updates) a pull request with auto-merge enabled, and posts
   its link to the `#release-management` channel of the Airflow Slack. Watch for that message and get the
   linked [pull request](https://github.com/apache/airflow-site-archive/pulls?q=is%3Apr+is%3Aopen+head%3Async-s3-to-github)
   approved by a maintainer; it merges itself once approved.

```shell script
# Example for final release
breeze workflow-run publish-docs --ref ${VERSION} --workflow-branch main --site-env live apache-airflow docker-stack task-sdk
```

The `--ref` parameter should be the tag of the final version you are publishing. As for the release
candidate, `--workflow-branch main` is required.

The `--site-env` parameter should be set to `staging` for pre-release versions or `live` for final releases. the default option is `auto`
if the tag is rc it publishes to `staging` bucket, otherwise it publishes to `live` bucket.

Other available parameters can be found with:

```shell
breeze workflow-run publish-docs --help
```

### Manually using GitHub Actions

There are two steps to publish the documentation:

1. Publish the documentation to S3 bucket.

The release manager publishes the documentation using GitHub Actions workflow
[Publish Docs to S3](https://github.com/apache/airflow/actions/workflows/publish-docs-to-s3.yml). By
default `auto` selection should publish to the `live` bucket - based on
the tag you use - pre-release tags go to staging. But you can also override it and specify the destination
manually to be `live` or `staging`.

After that step, the provider documentation should be available under the https://airflow.apache.org/ URL
(also linked directly from the PyPI packages) but stable links and drop-down boxes should not be yet updated.
That allows the Release Manager to verify if the documentation is published.

2. Invalidate Fastly Cache, update version drop-down and stable links with the new versions of the documentation.

In order to do it, you need to run the [Build docs](https://github.com/apache/airflow-site/actions/workflows/build.yml)
workflow in `airflow-site` repository. Make sure to use `main` as the branch to run the workflow.

After that workflow completes, the new version should be available in the drop-down list and stable links
should be updated, also Fastly cache will be invalidated.

## Notify developers of release

- Notify users@airflow.apache.org (cc'ing dev@airflow.apache.org) that
the artifacts have been published:

Subject:

```shell script
cat <<EOF
[ANNOUNCE] Apache Airflow ${VERSION} Released
EOF
```

Body:

```shell script
cat <<EOF
Dear Airflow community,

I'm happy to announce that Airflow ${VERSION} was just released.

The released sources and packages can be downloaded via https://airflow.apache.org/docs/apache-airflow/${VERSION}/installation/installing-from-sources.html

Other installation methods are described in https://airflow.apache.org/docs/apache-airflow/stable/installation/

We also made this version available on PyPI for convenience:
\`pip install apache-airflow\`
https://pypi.org/project/apache-airflow/${VERSION}/

The documentation is available at:
https://airflow.apache.org/docs/apache-airflow/${VERSION}/

Find the release notes here for more details:
https://airflow.apache.org/docs/apache-airflow/${VERSION}/release_notes.html

Container images are published at:
https://hub.docker.com/r/apache/airflow/tags/?page=1&name=${VERSION}

Cheers,
<your name>
EOF
```

Send the same email to announce@apache.org, except change the opening line to `Dear community,`.
It is more reliable to send it via the web ui at https://lists.apache.org/list.html?announce@apache.org
(press "c" to compose a new thread)

## Send announcements about security issues fixed in the release

The release manager should review and mark as READY all the security issues fixed in the release.
Such issues are marked as affecting `< <JUST_RELEASED_VERSION>` in the CVE management tool
at https://cveprocess.apache.org/. Then the release manager should announced the issues via the tool.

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

## Add release data to Apache Committee Report Helper

Add the release data (version and date) at: https://reporter.apache.org/addrelease.html?airflow

## Update Announcements page

Update "Announcements" page at the [Official Airflow website](https://airflow.apache.org/announcements/)

## Create release on GitHub

Create a new release on GitHub with the release notes and assets from the release svn.

## Close the milestone

Before closing the milestone on GitHub, make sure that all PR marked for it are either part of the release (was cherry picked) or
postponed to the next release, then close the milestone. Create the next one if it hasn't been already (it probably has been).
Update the new milestone in the [*Currently we are working on* issue](https://github.com/apache/airflow/issues/10176)
make sure to update the last updated timestamp as well.

## Close the testing status issue

Don't forget to thank the folks who tested and close the issue tracking the testing status.

## Announce the release on the community slack

Post this in the #announce channel:

```shell
cat <<EOF
We've just released Apache Airflow $VERSION 🎉

📦 PyPI: https://pypi.org/project/apache-airflow/$VERSION/
📚 Docs: https://airflow.apache.org/docs/apache-airflow/$VERSION/
🛠 Release Notes: https://airflow.apache.org/docs/apache-airflow/$VERSION/release_notes.html
🐳 Docker Image: "docker pull apache/airflow:$VERSION"
🚏 Constraints: https://github.com/apache/airflow/tree/constraints-$VERSION

Thanks to all the contributors who made this possible.
EOF
```

## Announce about the release in social media

------------------------------------------------------------------------------------------------------------
Announcement is done from official Apache-Airflow accounts.

```shell
cat <<EOF
We've just released Apache Airflow $VERSION 🎉

📦 PyPI: https://pypi.org/project/apache-airflow/$VERSION/
📚 Docs: https://airflow.apache.org/docs/apache-airflow/$VERSION/
🛠 Release Notes: https://airflow.apache.org/docs/apache-airflow/$VERSION/release_notes.html
🐳 Docker Image: "docker pull apache/airflow:$VERSION"

Thanks to all the contributors who made this possible.
EOF
```

Post on social media about the release:

* LinkedIn: https://www.linkedin.com/company/apache-airflow/
* Fosstodon: https://fosstodon.org/@airflow
* Bluesky: https://bsky.app/profile/airflow.apache.org

Make sure to attach the release image generated with Figma to the post.
If you don't have access to the account ask a PMC member to post.

------------------------------------------------------------------------------------------------------------

## Update `main` with the latest release details

This includes:

- Modify `./scripts/ci/prek/supported_versions.py` and let prek do the job (it also updates the stable
  version pins in the `README.md` installation instructions and the latest published version constant
  in `airflow-core/src/airflow/utils/docs.py` and
  `airflow-core/src/airflow/ui/src/constants/latestPublishedAirflowVersion.ts`; commit them all).
- For major/minor release, update version in `airflow/__init__.py` and `docker-stack-docs/` to the next likely major version release.
  - New version should be, current major release + 1.0
- Sync `RELEASE_NOTES.rst` (including deleting relevant `newsfragments`) and `README.md` changes.
- Updating `Dockerfile` with the new version.
- Updating `1-airflow_bug_report.yml` issue template in `.github/ISSUE_TEMPLATE/` with the new version.
- Update `PROVIDERS_COMPATIBILITY_TESTS_MATRIX` in `src/airflow_breeze/global_constants.py` so that latest
  compatibility check uses the latest released version of Airflow.

## Update default Airflow version in the helm chart

Update the values of `airflowVersion`, `defaultAirflowTag` and `appVersion` in the helm chart so the next helm chart release
will use the latest released version. You'll need to update `chart/values.yaml`, `chart/values.schema.json` and
`chart/Chart.yaml`.

Add or adjust already existing significant `chart/newsfragments` to express that the default version of Airflow
has changed.

In `chart/Chart.yaml`, make sure the screenshot annotations are still all valid URLs.

Add `backport-to-chart/v1-2x-test` for automatic backport PR creation for Helm Chart 1.2x release line. Manual backport is required when automatic one will fail.

## Update airflow/config_templates/config.yml file

File `airflow/config_templates/config.yml` contains documentation on all configuration options available in Airflow. The `version_added` fields must be updated when a new Airflow version is released.

- Get a diff between the released versions and the current local file on `main` branch:

    ```shell script
    ./dev/validate_version_added_fields_in_config.py
    ```

- Update `airflow/config_templates/config.yml` with the details, and commit it.


## API clients

After releasing airflow core, we need to check if we have to follow up with API clients release.

Clients are released in a separate process, with their own vote.

Clients can be found here:

- [Python client](https://github.com/apache/airflow-client-python)
- [Go client](https://github.com/apache/airflow-client-go)

### API Clients versioning policy

Clients and Core versioning are completely decoupled. Clients also follow SemVer and are updated when core introduce changes relevant to the clients.
Most of the time, if the [openapi specification](https://github.com/apache/airflow/blob/main/airflow-core/src/airflow/api_fastapi/core_api/openapi/v2-rest-api-generated.yaml) has
changed, clients need to be released.

To determine if you should release API clients, you can run from the airflow repository:

```shell
./dev/airflow-github api-clients-policy 2.3.2 2.4.0
```

> All clients follow SemVer and you should check what the appropriate new version for each client should be. Depending on the current
> client version and type of content added (feature, fix, breaking change etc.) appropriately increment the version number.

### Releasing the clients

According to the policy above, if we have to release clients:

- Follow the specific release process for each API client:

    - [Python client](https://github.com/apache/airflow/blob/main/dev/README_RELEASE_PYTHON_CLIENT.md)
    - [Go client](https://github.com/apache/airflow-client-go/blob/main/dev/README_RELEASE_CLIENT.md)

### Remove dependabot workflows for previous minor release

In case you release a new minor version, you should remove the dependabot workflow for the previous minor
version to avoid confusion and unnecessary updates. For example, if you release 3.3.0,
you should remove the dependabot workflows for v3-2-test from `.github/workflows/dependabot.yml`

# Additional processes

Those processes are related to the release of Airflow but should be run in exceptional situations.

## Fixing released documentation

Sometimes we want to rebuild the documentation with some fixes that were merged in main or `v3-X-stable`
branch, for example when there are html layout changes or typo fixes, or formatting issue fixes.

In this case the process is as follows:

* When you want to re-publish `3.X.Y` docs, create (or pull if already created) `3.X.Y-docs` branch
* Cherry-pick changes you want to add and push to the main `apache/airflow` repo
* Run the publishing workflow.

In case you are releasing latest released version of Airflow (which should be most of the cases), run this:

```bash
breeze workflow-run publish-docs --site-env live --ref 3.X.Y-docs --workflow-branch main \
   --skip-tag-validation --airflow-version 3.X.Y \
   apache-airflow
```

In case you are releasing an older version of Airflow, you should skip writing to the stable folder

```bash
breeze workflow-run publish-docs --site-env live --ref 3.X.Y-docs --workflow-branch main \
   --skip-tag-validation --airflow-version 3.X.Y \
   --skip-write-to-stable-folder \
   apache-airflow
```
