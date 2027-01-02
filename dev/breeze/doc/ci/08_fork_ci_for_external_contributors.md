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

- [Fork CI for external contributors (AIP-120)](#fork-ci-for-external-contributors-aip-120)
  - [Goals and non-goals](#goals-and-non-goals)
  - [Overview](#overview)
  - [Configuration](#configuration)
  - [Eligibility](#eligibility)
  - [Project CI gate](#project-ci-gate)
  - [Fork mode CI](#fork-mode-ci)
  - [Reconciler](#reconciler)
  - [Monitor workflow](#monitor-workflow)
  - [`breeze ci audit`](#breeze-ci-audit)
  - [Documentation changes](#documentation-changes)
  - [Rollout and rollback](#rollout-and-rollback)
  - [Security considerations](#security-considerations)
  - [Known limitations](#known-limitations)
  - [Testing](#testing)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Fork CI for external contributors (AIP-120)

> **Note:** This is the maintainer and design reference for fork CI. If you are a contributor
> setting up CI in your fork or working out what the bot's comment, labels and statuses on your
> pull request mean, read
> [CI in your fork](../../../../contributing-docs/18_contribution_workflow.rst#ci-in-your-fork)
> instead. Maintainers triaging gated pull requests also see
> [Pull requests gated to fork CI](../../../../contributing-docs/25_maintainer_pr_triage.md#pull-requests-gated-to-fork-ci).

This document is the design of the CI changes implementing
[AIP-120: Run CI for external contributions in contributor forks](https://cwiki.apache.org/confluence/spaces/AIRFLOW/pages/451974711/AIP-120+Run+CI+for+external+contributions+in+contributor+forks).
The policy itself and its rationale live in the AIP and in the dev list discussions
([first](https://lists.apache.org/thread/w74655o8y1jzrzcnygntyyovocf7zmzj),
[second](https://lists.apache.org/thread/ky392mrrcmj312y1r276r30p584n804c), which agreed to
start with an opt-in pilot).
This document describes how the policy is mechanised.

## Goals and non-goals

Goals:

- External contributors get CI feedback from a plain `git push` to their fork. No pull request
  against their own fork, no manual workflow dispatch, no sorting through workflow files.
- Project CI (`apache/airflow` runners) does not run for gated pull requests. The decision is
  made by one function with one configuration file.
- A single reconciler, run on a schedule and for each push to a gated pull request, owns the
  lifecycle of gated pull requests: labelling, drafting, undrafting, the state comment, the nudge
  after workflows are enabled, closing after inactivity, and closing a pull request that tampered
  with the gate to get project CI. It is idempotent, so missed or duplicated runs are harmless.
- Maintainers and contributors see the fork CI state where they already look: a commit status
  on the pull request head, red / yellow / green, linking to the run in the fork.
- A contributor can verify their whole setup locally with `breeze ci audit` before pushing.
- Everything ships dormant and is switched on by a one-line configuration change.
- Before it is switched on for everyone, the whole flow can be piloted on real traffic by
  committers on single pull requests and by volunteer external contributors on all their new
  pull requests, without affecting anyone else.

Non-goals:

- The one-time reset of the open pull request backlog (AIP-120 §9.1). The design makes it a
  configuration change, but it is decided separately.
- Any change to how committer, collaborator or exempted-organisation pull requests are tested.
- Writes decided from a pull request event. Nothing in this design uses `pull_request_target`. A
  push starts a targeted run of the reconciler early through `workflow_run` and `workflow_dispatch`
  (see "Targeted runs"), which runs `main`'s workflow and gate script and no pull request code. The
  reconciler then decides every write from the current state of GitHub, as on a schedule.

## Overview

![Fork CI architecture](images/diagram_fork_ci_architecture.svg)

Four pieces, in dependency order:

1. **Eligibility** — `dev/breeze/src/airflow_breeze/utils/fork_ci_gate.py`, one pure function
   and one configuration file. Used by the gate job and by the reconciler.
2. **Project CI gate** — a `gate` job at the head of `ci-amd.yml`.
3. **Fork mode CI** — a push trigger plus fork-aware selective checks.
4. **Reconciler** — `breeze ci fork-ci-reconcile`, run by `fork-ci-monitor.yml` on a schedule and
   for each push to a gated pull request.

Plus `breeze ci audit` for the contributor's local setup, and documentation.

The diagrams in this document are SVG files in [`images/`](images/), generated from their
`diagram_fork_ci_*.py` Graphviz sources by the `generate-airflow-diagrams` prek hook whenever a
source changes. The ADIP-12 wiki page embeds the same files. Edit the source, not the SVG.

### Pull request lifecycle

What a gated pull request shows, and who acts next, from the moment it is opened until it is merged
or closed. The [state machine](#state-machine) below is the reconciler's view of the same flow; this
diagram is the contributor's and the maintainer's view. Pull requests of committers, collaborators
and exempted organisations are not gated and follow the usual project CI flow.

![Pull request lifecycle](images/diagram_fork_ci_lifecycle.svg)

- **Draft** is used only while the pull request waits for its author to set up fork CI or push. A
  failed run leaves the draft state unchanged and removes `ready for maintainer review`, so a flaky
  test after a rebase cannot draft an approved pull request or cancel its auto-merge. A pull
  request its author opened as a draft, or converted to one, stays a draft when fork CI passes and
  gets no `ready for maintainer review`: the author marks it ready for review next.
- **`CI passed`** is what merging waits for, by hand or with auto-merge. A green fork run sets it
  only on a current base ([Tested base](#tested-base)). Otherwise project CI sets it.
- **`needs project ci`** is added as soon as the head commit changes CI-defining files, whatever
  fork CI is doing: a fork run of such a commit can never count, so the pull request waits for a
  maintainer to review the CI change and add `use project ci`
  ([Trusting a green fork run](#trusting-a-green-fork-run)).
- **`use project ci`** moves a single pull request to project CI at any point; `use fork ci` moves
  it back ([Override labels](#override-labels)). A label added by someone with write permission
  or higher explicitly authorizes project CI: the monitor approves an original held
  `action_required` run, or reruns an eligible completed gate-only run. Unauthorized
  labels are removed with an explanatory comment. If no eligible run is available,
  project CI starts on the next push through the ordinary workflow approval path.


## Configuration

One file, `.github/fork-ci-gate.toml`, parsed with the standard library `tomllib`:

```toml
# Fork CI gate (AIP-120). See dev/breeze/doc/ci/08_fork_ci_for_external_contributors.md

# Master switch. When false the gate job lets every pull request run project CI, except
# pull requests labelled `use fork ci` and pull requests of [pilot] participants. Push
# filtering for apache/airflow branches applies regardless.
enabled = false

# Pull requests created before this instant are never gated, whatever their author.
# Moving the date back is how the backlog reset (AIP-120 §9.1) would be applied.
enabled_since = 2026-01-01T00:00:00Z

# Days without any fork CI activity after which a gated pull request is closed.
close_after_days = 30

# Organisations exempted under AIP-120 §2.2. Keys are display names used in comments,
# values are GitHub logins. Changes go through a reviewed pull request.
[allowlist]
# "Example Org" = ["login-one", "login-two"]

# Opt-in pilot participants. Keys are GitHub logins, values are the instant they joined.
# Their pull requests created at or after that instant are gated whether or not `enabled`
# is set. Contributors opt in and out with a pull request editing this table.
[pilot]
# "login-three" = 2026-10-20T00:00:00Z
```

The file lives in the repository rather than in an Actions variable because ASF projects
cannot self-serve Actions variables, and because exemption changes should be reviewed like
any other change. The gate job reads it from the pull request's *base* branch, never from
the pull request's own tree, so a pull request cannot change its own eligibility.

## Eligibility

`fork_ci_gate.decide(event, config) -> Decision` is a pure function. `event` carries the
fields both callers have: event name, repository, ref, head repository, author login,
author association, pull request creation time and the pull request's current labels.
`Decision` is `run` (a bool) plus a `reason` from a fixed set, used in logs, comments and by
the reconciler.

The rules, first match wins. The push rules are independent of `enabled` because the `'**'`
push trigger exists whether or not the gate is on, and today no CI runs for pushes to
`main` or to ad-hoc branches in `apache/airflow` (post-merge coverage is the cron canary).
The label and pilot rules are also independent of `enabled`; see "Override labels" and
"Contributor pilot" below.

The `fork_schedule` rule exists because enabling `ci-amd.yml` in a fork also enables its
cron trigger, and selective checks force the full matrix for `schedule` events. Without it
every enabled fork would run the full canary matrix twice a day on the contributor's
concurrency cap. A manual `workflow_dispatch` in a fork still runs.

The same applies to every other workflow with a `schedule` trigger: a fork that enables
Actions gets all of their crons too. Their jobs carry a job-level
`if: github.repository == 'apache/airflow'` guard, combined with
`github.event_name != 'schedule'` when the workflow has other triggers that should still run
in a fork. A new scheduled workflow needs the same guard, which the
`check-scheduled-workflows-skip-forks` prek hook enforces. The guard skips the jobs but not
the run itself, so the frequent crons still leave an empty run in every enabled fork. Check 8 of
`breeze ci audit` offers to disable these workflows in the fork.

| Rule | Decision | Reason |
|---|---|---|
| Event is `schedule` and repository is not `apache/airflow` | skip | `fork_schedule` |
| Event is `schedule` or `workflow_dispatch` | run | `scheduled` |
| Event is `push` and repository is not `apache/airflow` | run | `fork_push` |
| Event is `push` to `apache/airflow` and the branch matches the pre-existing push patterns (`v*-test`, `providers-*/v*`, `chart/v*x-test`, `airflow-ctl/v*-test`) | run | `canonical_branch` |
| Event is `push` to `apache/airflow`, any other branch | skip | `adhoc_branch` |
| Pull request carries `use project ci` | run | `label_project_ci` |
| Pull request head repository is `apache/airflow` | run | `head_is_upstream` |
| Pull request carries `use fork ci` | skip | `label_fork_ci` |
| Author login is in `[pilot]` and the pull request was created, or its `ci-amd.yml` run was created, at or after that login's join instant | skip | `pilot` |
| `enabled` is false | run | `gate_disabled` |
| Pull request created before `enabled_since` | run | `before_enabled_since` |
| Author association is `MEMBER`, `OWNER` or `COLLABORATOR` (see below for private membership) | run | `trusted_author` |
| Author login is in `[allowlist]` | run | `allowlisted` |
| Anything else | skip | `external` |

The table applies once the base branch carries the gate. When the base branch has neither
`.github/fork-ci-gate.toml` nor `fork_ci_gate.py` (the pull request that introduces the gate,
or a release branch cut before it), the job runs project CI with reason `base_without_gate`,
as it did before the gate existed. A base branch with only one of the two files fails the job.

`head_is_upstream` comes before the label and pilot rules because a branch of `apache/airflow`
has no fork to run CI in, and its pushes are `adhoc_branch` skips: `use fork ci` on such a pull
request would otherwise leave it with no CI at all.

GitHub reports an author whose membership of the `apache` organisation is private as
`CONTRIBUTOR`, so a committer with private membership looks external and is gated. Neither the
gate nor the reconciler can look up the author's permission instead: that endpoint needs push
access, which the read-only token of a fork `pull_request` run and the monitor's token do not
have. A committer who is gated this way makes their `apache` membership public
(<https://github.com/orgs/apache/people>) or is added to `[allowlist]`.

"Gated" throughout this document means a pull request whose decision reason is `external`,
`pilot` or `label_fork_ci`. The reconciler labels exactly those; an `adhoc_branch` skip is
not a pull request and is never labelled.

Logins are compared case-insensitively in `[allowlist]` and `[pilot]`, as GitHub does.

### Override labels

Two labels override the automatic decision for one pull request.
The monitor requires repository write permission or higher for the actor applying
`use project ci`, unless the actor is the pull request's own author with a `MEMBER`, `OWNER` or
`COLLABORATOR` association: such an author's pull request runs project CI anyway unless they opted
it into fork CI themselves (`[pilot]` or `use fork ci`), so the label only undoes their own
opt-in. `use fork ci` remains available to users with triage rights.

| Label | Effect |
|---|---|
| `use project ci` | Project CI runs for a pull request that would otherwise be gated. Reasons: the change needs the full matrix, self-hosted runners or secrets, or a maintainer has adopted the pull request. |
| `use fork ci` | The fork regime applies to a pull request that would otherwise run on project CI. Reasons: a committer testing the machinery on their own pull request, or a large pull request from an allowlisted organisation that should be verified in the fork first. |

Because both rules sit before the `enabled` switch, `use fork ci` works while
`enabled = false`. That is the committer pilot: label a handful of pull requests and the
gate, the fork run, the reconciler and the commit status all operate for those only.

Consequences for the other components:

- The gate job reads the pull request's labels live from the API (one read-only call)
  rather than from the event payload. A committer adding `use project ci` authorizes
  the monitor to approve a held original run or rerun its original gate-only run;
  contributors no longer need to close and reopen the pull request for this purpose.
- Discovery in the reconciler also picks up open pull requests carrying `use fork ci`
  without `fork ci required`, regardless of `enabled`.
- A pull request carrying both `fork ci required` and `use project ci` is *released*: the
  reconciler removes `fork ci required`, undrafts it if the bot drafted it, edits the state
  comment to say project CI is in use, and posts a `success` status with the description
  "No action needed: moved to project CI". When an eligible gated workflow run exists,
  the reconciler can rerun project CI for the current head without requiring another push.
  Approval or rerun requires the latest `use project ci` label actor to have repository
  write permission or higher, or to be the pull request's trusted author (see above). Any other
  label applied by a user with triage or read permission is removed by the monitor, which
  comments that a committer must apply the label.
  If no eligible run is available, project CI requires a new run.
  Reruns use the original workflow event payload, so labels controlling selective checks
  may require a new workflow run to take effect.
  Until project CI has passed on the head commit, the pull request cannot merge:
  its `CI passed` status is `pending` (see "The `CI passed` check").
- Both override labels on one pull request resolve to project CI and are reported to Slack as
  a conflict.

### Contributor pilot

The committer pilot exercises the machinery but not the experience it is meant for: an
external contributor setting up their fork from the instructions, waiting for their own
fork run and being drafted and undrafted by the reconciler. The `use fork ci` label does not
work for that. It is set after the pull request is opened, so the first `pull_request` run
has already used project CI, and a maintainer would have to label every pull request the
volunteer opens.

The `[pilot]` table covers it. A contributor opts in with a pull request that adds their
login and a join instant to `[pilot]`; any committer can merge it. Once the entry is on the
base branch, every pull request they open is gated from its first run, whether or not
`enabled` is set, and goes through exactly the flow described in this document: setup
comment, draft, fork run, commit status, undraft, close after inactivity, gate tampering
check. Pull requests they opened before the join instant keep project CI until their first
`ci-amd.yml` run created at or after it -- the run of a push, a rebase, a reopen or marking the
pull request ready for review -- and are gated from then on. A re-run of an earlier run keeps
that run's creation time, so it does not switch the pull request.

The gate reads the creation time of its own run (`GET /repos/apache/airflow/actions/runs/<id>`,
hence `actions: read` on the gate job) and fails, to be re-run, when it cannot; the event's
`updated_at` would not do, because discovery cannot read it back for the same decision.
Discovery reads the same time back for such a pull request: the latest `ci-amd.yml`
`pull_request` run of its head commit created at or after the join instant, one REST call per
pull request, made only for a `[pilot]` author's pull request created before they joined. Once
discovery labelled it, the reconciler takes the `fork ci required` label as the evidence instead,
because it deletes the gated run that discovery saw. The gate tampering check applies to the pull
request from then on and, when project CI was allowed for it before the join instant (not, for
example, when it was already gated as `external`), leaves out its runs from before that instant.

The gate reads the table from the base branch, so the entry takes effect when it merges,
while the join instant is compared with pull request creation. The join instant must
therefore not be earlier than the merge: pull requests opened in between ran project CI,
are labelled on the next reconciler run, and one of them that changes `.github/workflows/`
would be closed for gate tampering. The `check-fork-ci-gate-config` prek hook rejects a newly
added `[pilot]` instant, an `enabled_since` moved later, or `enabled` switched on while
`enabled_since` is still in the past; contributors use the next day at 00:00 UTC. Moving
`enabled_since` earlier is the backlog reset and is allowed. A base branch without the file,
such as a release branch the file is backported to, has no gate yet, so its entries are not
checked against it. The hook fetches a pull request's base branch to compare with. When fork CI
merges a push with its upstream base, the hook compares with that exact base commit. For a
fork push without that merge or a local run, Breeze's `AIRFLOW_BRANCH` identifies the upstream
branch to compare with. When a comparison revision is required and unavailable, the hook fails.
Push, scheduled, and manual runs in `apache/airflow` validate the checked-out configuration and
its agreement with `.asf.yaml`. A merge after the configured instant still leaves the window
open. The closure is reported to Slack as an attention item, and the maintainer reopens the pull
request with `use project ci`.

Leaving is a pull request that removes the line. Pull requests already labelled
`fork ci required` stay in the state machine until a maintainer adds `use project ci`, as
for any other gated pull request. A maintainer can also release a single pull request with
`use project ci` at any time.

Opting in only ever takes project CI away from the contributor, so the opt-in pull request
needs no more review than checking that the login is the author's own. The table is read
from the base branch like the rest of the file, so adding oneself in the same pull request
that should be gated has no effect on that pull request.

`[pilot]` is meant to be short-lived: it is emptied when `enabled = true` is set, because
from then on the participants are gated as `external` anyway.

`MEMBER` means a member of the `apache` GitHub organisation, which every ASF committer is.
`COLLABORATOR` is the triage role granted through `.asf.yaml`. The static `COMMITTERS` list in
`global_constants.py` is not consulted; it drives runner selection only and drifts from
reality.

The module has no imports from `airflow_breeze` so that the gate job can execute the file
directly with the runner's `python3` without installing breeze. The reconciler imports it.

## Project CI gate

`ci-amd.yml` gets a first job, `gate`, on the smallest RunsOn runner in `apache/airflow` and on
`ubuntu-slim` in forks (see "Runners" in [05_workflows.md](05_workflows.md)):

1. Sparse checkout of `.github/fork-ci-gate.toml` and
   `dev/breeze/src/airflow_breeze/utils/fork_ci_gate.py` from the base branch
   (`github.base_ref` for pull requests, the default branch for pushes in `apache/airflow`,
   `github.ref` otherwise), `fetch-depth: 1`. A push in `apache/airflow` has no base branch and
   its decision depends only on the pushed ref, so it takes the gate from the default branch:
   taking it from the pushed branch would make a push to a branch without the gate files, such as
   a release branch cut before it, look like `base_without_gate` and run project CI where it never
   ran before. A push in a fork keeps the pushed commit's gate, checked out by `github.sha`. The
   fork's default branch is the contributor's to change outside the pull request, and so is the
   pushed branch's later tip, which a re-run of an earlier push would check out by `github.ref`; a
   gate there that skips every job would produce a green run for a commit nothing in the pull
   request shows. A gate change in the pushed commit is in the pull request's files and puts the
   pull request in `needs_project_ci`, so its fork run is not used. While the default branch has no
   gate yet, which is the case until the gate merges, a push in `apache/airflow` takes the gate
   from the pushed commit instead. Only committers can push there, and otherwise every pushed
   branch would run the full project CI as `base_without_gate`.
2. For pull requests, one read-only API call for the current labels
   (`gh api repos/apache/airflow/pulls/<n> --jq '.labels[].name'`), so override labels added
   after the event are seen on a re-run. If that call fails, the gate job fails and nothing
   after it runs; re-running the job decides again. It falls back neither to running project
   CI, since anyone able to exhaust the shared token quota would otherwise switch the gate off
   for every pull request, nor to the labels of the event payload, since runs started before
   `use fork ci` was added are approved automatically (see "Approving gated runs").
3. `python3 dev/breeze/src/airflow_breeze/utils/fork_ci_gate.py` with the event payload
   fields and the labels passed as environment variables. It writes `project-ci=true|false`
   and `reason=...` to `GITHUB_OUTPUT`. A base branch with neither file skips the script and
   writes `project-ci=true` with `reason=base_without_gate`.
4. For a gated pull request, the PR title check of `ci-image-checks.yml`
   (`scripts/ci/prek/check_no_conventional_commit_message.py`, from the same sparse checkout).
   Project CI is skipped and the fork run is a `push` event without a title, so this is the
   only place the title is checked.

`build-info` gains `needs: [gate]` and `if: needs.gate.outputs.project-ci == 'true'`. Every
other job already depends on `build-info`, so a gated pull request produces a run in which the
gate job succeeds in seconds and everything else is skipped. No red status is attached to the
pull request; the reconciler's comment explains what to do.

`ci-arm.yml` keeps its triggers: `schedule` and `workflow_dispatch`, with no `pull_request`
or `push` trigger. A fork that enables Actions gets its cron too, so the `check-run-needed` step
shared by both workflows reports `run-needed=false` for a scheduled run outside apache/airflow
and the fork's canary skips everything. Its `notify-slack` condition matches `ci-amd.yml`'s.
`CANONICAL_PUSH_BRANCH_FILTERS` in `fork_ci_gate.py` are the `pull_request` branch filters of
`ci-amd.yml` without `main` and the `-stable` branches (compiled with GitHub's filter semantics,
where `*` is any characters except `/`).
The `check-ci-workflows-in-sync` prek hook allowlist is extended to permit the `gate` job and
the `build-info` dependency to exist only in the AMD workflow.

### Approving gated runs

GitHub holds the `pull_request` runs of a fork pull request in `action_required` until someone with
write access approves them, for the contributors the repository's approval setting covers. Until
then the gate job does not run either. A gated pull request would stay in the maintainers' approval
queue even though its project CI run only executes the gate, and the reconciler could not delete a
gated run that never ran.

`breeze ci approve-workflow-runs`, run every 15 minutes by `auto-approve-workflow-runs.yml` (see
[CI workflows](05_workflows.md#approval-of-pull-request-runs)), handles them. For a pull request to
`main` it calls `fork_ci_gate.decide` with the configuration of its own `main` checkout and the
pull request's author, association, creation time, head repository and current labels, the inputs
the gate job of the waiting run uses. When the reason is gated (`external`, `pilot` or
`label_fork_ci`), the rules for pull requests that run project CI (estimated job-minutes, lines of
source code, dependency files, full tests) do not apply, because none of those jobs run. A pilot's
pull request created before they joined counts as gated from the join instant: its waiting runs
created after it are approved this way, while earlier ones, whose gate ran project CI, are left to a
maintainer. Once a maintainer approves the pull request's head commit in a review, its waiting
runs are approved whatever it changes, CI-defining files included, unless another maintainer's
request for changes stands (see [CI workflows](05_workflows.md#approval-of-pull-request-runs)).
Otherwise one rule applies:

- The waiting runs of the head commit are approved when the pull request's merge commit changes no
  file that the reconciler counts as CI-defining: `.github/` except its exempt files,
  `dev/breeze/src/`, `dev/breeze/pyproject.toml`, `dev/breeze/uv.lock`, `scripts/ci/install_breeze.sh`
  and `scripts/ci/prek/` (see "Trusting a green fork run"). The approved `ci-amd.yml` run executes only the gate, and the other
  `pull_request` workflows (CodeQL for the changed languages, the newsfragment check, dependency
  review) run on GitHub-hosted runners.
- Otherwise the runs wait for a maintainer, its head commit gets a pending `Workflow approval`
  status naming the CI files (as for every pull request whose runs wait). The workflow posts no
  comment: the reconciler's state comment for `needs_project_ci` already says that the change
  needs a maintainer and lists the CI files, so a second bot comment would only repeat it. Pull
  requests from before this have a comment starting with `<!-- workflow-approval: ci-change -->`,
  which is left as it is. The monitor automatically approves eligible held runs created before the
  authorized label was applied. A change to `.github/` can remove the gate or add a
  workflow that does run, so such a run must not start without a review. The pull request does
  not get the `need workflow approval` label, and loses it if it has it. Approving its runs does
  not start project CI. A maintainer adds `use project ci` for that.
- A pull request that changes other files CI uses (the exempt files of `.github/`, the rest of
  `dev/breeze/` and `scripts/ci/`, `scripts/docker/`, `scripts/in_container/`, `Dockerfile*` or
  `.pre-commit-config.yaml`) is not
  held for them, but gets one comment listing them, so the reviewer checks the CI change with the
  rest of the diff. It starts with the marker `<!-- workflow-approval: ci-modification -->` and is
  posted once per pull request, for pull requests that run project CI as well. Like the rest of
  this workflow, it only reaches pull requests whose runs waited for approval.

A run started before `use fork ci` or `use project ci` was last added or removed is approved too,
so a committer can add `use fork ci` after the PR's first runs were created and before they are
approved. The gate decides from the labels the PR has when the run starts, never from those of the
run's event, and fails when it cannot read them.

Both rules use the same list as "Trusting a green fork run", so a gated pull request whose runs are
approved automatically is also one whose green fork run is trusted, and one that changes CI is both
left waiting for approval and labelled `needs project ci` on the first monitor run that sees its
head commit, unless its author keeps it a draft. The gate
tampering check still applies to every run a maintainer approves by hand.

The approval reads only API metadata and the git objects of the merge commit; it never checks out or
runs the pull request's code. Pull requests to other branches keep the rules for project CI, which
leave them to a maintainer.

## Fork mode CI

### Trigger

`ci-amd.yml` `push.branches` becomes `'**'`; the previous explicit patterns move into the
eligibility function as the canonical set. In a fork every push therefore triggers the
workflow and the gate lets it run. In `apache/airflow` the gate skips pushes to `main` and to
ad-hoc branches exactly as the old trigger list did, so the only observable change there is a
gate-only run (seconds on a small runner, no other jobs) for such pushes. The workflow's
concurrency group includes the event name for runs that are not pull requests, so such a
push run on `main` does not cancel the scheduled canary running on the same ref.

Pushes to `main` in a fork (for example `gh repo sync`) run too. The compare against
upstream yields no changed files, so such a run performs basic checks only.

### Selective checks in fork mode

`SelectiveChecks` gains `is_fork_push`: event is `push` and repository is not
`apache/airflow`. In fork mode:

- **Changed files** come from the cross-repository compare API,
  `GET /repos/apache/airflow/compare/<base>...<fork-owner>:<sha>`, three-dot semantics, so
  the set equals what a pull request against upstream would show. The fork's `main` is never
  used as a base, so a stale fork does not inflate the change set. `<base>` is the branch line
  of the pushed code, breeze's default branch at that commit (`main`, or the release branch it
  was cut from), because a branch name such as `backport-<sha>-v3-1-test` cannot be trusted to
  tell. A renamed file counts under both paths. The API caps the file list at 300; at the cap,
  and when the compare fails, the run falls back to a local git diff against upstream to avoid
  truncation; if local git diff is unavailable, it falls back to running everything rather than failing.
- **Previous versions** of changed files, for the `pyproject.toml` and provider dependency
  bump checks, are read at the compare's merge base in `apache/airflow`
  (`GET /repos/apache/airflow/contents/<path>?ref=<merge-base>`), or directly from local git via
  `git show` when the merge-base commit is present locally. The pushed commit's parent
  would be the contributor's own previous tip after they merge upstream `main`, so a release
  manager's bump from `main` would count as theirs. A file missing at the merge base is new; any
  other read failure fails the run rather than letting the check pass unseen.
- **Early conflict check and merge base**: before the test matrix runs, `build-info` verifies that
  the pushed commit merges cleanly with upstream's target branch using `git merge-tree`. It fetches
  the upstream target branch and deepens history in increments of 200 commits up to 1,000 commits if
  needed to resolve the merge base; if a merge conflict is detected, the workflow fails early with
  clear rebase instructions rather than spending runner hours on conflicting code. Otherwise it
  outputs the target branch commit and the merge base as `merge-with`, which every later job uses to
  test the pushed commit merged with that commit (see "Testing the merged result").
- **Labels** come from the open `apache/airflow` pull request whose head is
  `<fork-owner>:<branch>`, since a push event carries none. `full tests needed`,
  `allow provider dependency bump`, `skip common compat check` and the other labels work as on
  a pull request; a label added later takes effect on the next fork run.
- `_should_run_all_tests_and_versions` treats a fork push like a pull request. Today any
  `push` runs the full matrix, which would cost a contributor ~220 minutes per push.
- `is_committer_build` is always false. Forks have no self-hosted runners; a committer pushing
  to their own fork must get public runners or the jobs would queue forever once AIP-118
  lands.
- Canary detection is unchanged and already false outside `apache/airflow`.

### Testing the merged result

A `pull_request` run of project CI tests GitHub's merge commit of the pull request into its base
branch. A fork run is a `push` run of the pushed commit, so every job that checks out the pull
request's sources turns that checkout into the same kind of merge before it builds or tests
anything, with the `merge-with-base` action (`.github/actions/merge-with-base`):

- `build-info` fixes the merge for the whole run: the target branch commit it fetched for the
  conflict check and the merge base with the pushed commit, output as `merge-with`. Every job
  therefore merges with the same commit, even when the target branch moves during the run.
- Each job fetches those two commits from `apache/airflow` at depth 1 and builds the merge with
  `git merge-tree --write-tree --merge-base`, which needs the three commits and none of the history
  between them, so the shallow checkouts the jobs already use are enough. `git commit-tree` turns the
  tree into a commit with the target branch commit as its first parent and the pushed commit as its
  second, as in GitHub's `refs/pull/<n>/merge`, so `<merge>^..<merge>` is what the pull request
  changes; the basic static checks diff exactly that. The author, committer and dates are fixed,
  so every job makes the same merge commit, which is then checked out in place of the pushed commit.
- The merge needs no write access: nothing is pushed, and fork runs keep a read-only token.
- `merge-with` is passed to every reusable workflow a fork run calls, and is empty in every run in
  `apache/airflow`. Each merge step runs only when it is set: the action is read from the checkout,
  and a checkout of an older ref, such as a release a constraints run builds from, or a checkout a
  matrix entry skips, has no such action. A workflow whose checkout takes another ref
  (`checkout-ref`, such as a target branch to build an image from) merges only when it checks out
  the pushed commit; `ci-image-build.yml` reads the action from its sparse checkout of the
  workflow's own version, as it reads its other local actions, so no code of that ref runs as one.
- The `check-fork-ci-tests-merge` prek hook keeps it that way: in `ci-amd.yml`, `ci-arm.yml` and every
  workflow they call, each call passes `merge-with`, and each job that checks out the pushed commit
  into the workspace merges after its last such checkout, in a step whose `if:` checks `merge-with`.
  `gate`, `build-info`, `notify-slack` and
  `summarize-warnings` are exempt: they read the pushed commit or only report on the run.
- `build-info` names the merge in a step, "Test merged with apache/airflow
  `<branch>`@`<commit>`, merge base `<commit>`", from which the reconciler learns what the run
  tested (see "Tested base"). The step also writes that commit of the target branch, with a link,
  to the summary page of the run, for the contributor whose job fails because of the target
  branch. When the conflict check cannot fetch the target branch or find the merge base,
  `merge-with` is empty, the jobs test the pushed commit as it is, and the step is skipped.

`breeze ci selective-check` gets the compare result through a new `--changed-files-from-api`
path taken automatically when `is_fork_push` holds; the `git diff-tree` path stays for every
other event. The `GITHUB_TOKEN` of the fork run is sufficient: the compare reads public data.

Images, caches and registries already work per repository (`GITHUB_REPOSITORY` is the fork),
which is how contributors run CI in forks today via pull requests against their own `main`.

## Reconciler

`breeze ci fork-ci-reconcile` is the only writer. A scheduled run reconciles every gated pull
request, and a targeted run, started for a push, only the pull requests it names (see "Targeted
runs"). Both are idempotent: their inputs are the current state of GitHub, their outputs are the
minimal set of mutations to reach the desired state. Neither depends on having seen an earlier
event.

### Discovery

Each scheduled run performs two passes. A targeted run reads only its pull requests, by number, and
labels the ones that are newly gated as pass 1 would.

**Pass 1, discovery.** GraphQL search for open pull requests in `apache/airflow` updated in
the last 24 hours without the `fork ci required` label, plus any open pull request carrying
`use fork ci` without `fork ci required`, fetching `authorAssociation`, `author.login`,
`createdAt`, `headRepository`, `baseRefName` and `labels`. Each is classified with
`fork_ci_gate.decide` against the gate configuration of its base branch, the one its gate job
reads too: the default branch's comes from the reconciler's checkout, any other base branch's
from the contents API once per run. Those with a gated reason get the label. A base branch with
neither gate file is never gated, as its gate job runs project CI (`base_without_gate`), and
one with only one of the two files is reported as unknown. The search index lists a pull
request some minutes after it is opened or pushed to, so pass 1 also reads the 30 most recently
updated open pull requests from the REST pull request list, which has them at once, and reads by
number those updated in the window without the label that the search did not list. This is what
lets the scheduled run a push's dispatch job leaves a pull request to (see "Targeted runs") label
it. When that list cannot be read, the search's candidates are still discovered and the others are
left to the next run. The
24-hour window overlaps many monitor cadences, so a lost scheduled run changes nothing. A
pull request whose author later becomes a committer keeps the label until a maintainer
removes it or adds `use project ci`; the reconciler does not un-gate on its own.

**Pass 2, reconcile.** GraphQL search for open pull requests with the `fork ci required`
label, 25 per page, fetching for each: number, `isDraft`, labels, `authorAssociation`,
`author.login`, `createdAt`, `headRefName`, `headRefOid`, `headRepository { nameWithOwner }`,
the last `ConvertToDraftEvent` actor, the last `UnlabeledEvent` for `use project ci` and the
last `ReopenedEvent` from `timelineItems`, the current `Fork CI / Tests (AMD)` commit status
on the head commit (`commits(last: 1) { nodes { commit { status { context(name: ...) {
state targetUrl description } } } } }`), and the reconciler's own state comment
(`comments(first: 100)`, the earliest comment by `github-actions` with the marker, paging
through the remaining comments of the rare pull request with more). The reconciler creates that
comment on first contact and only edits it afterwards, so a marker posted by anyone else, or
echoed later by another workflow, is ignored. The search index can take minutes to list a pull
request under the label pass 1 has just added, so the pull requests pass 1 labelled that the
search does not list yet are read by number with the same fields, 25 per query, and reconciled in
the same run. If that read fails, they are left for the next run. The fork state is then
fetched in batches of 50 with one GraphQL query per batch using aliases. Owner and name come
from the pull request's
`headRepository { nameWithOwner }`, never a fixed `airflow`, because a fork can be renamed or
created as `airflow-1` on a name collision:

```graphql
pr123: repository(owner: "<fork-owner>", name: "<fork-name>") {
  object(oid: "<headRefOid>") { ... on Commit {
    checkSuites(first: 30) { nodes {
      createdAt status conclusion
      workflowRun { url workflow { resourcePath } }
    } }
  } }
}
```

The latest suite of the workflow file `ci-amd.yml` whose run was triggered by `push` is the one
that matters. It is matched by file, not by the workflow's display name, which a pull request can
change, and only `push` runs count because only they execute the workflow from the head commit
itself; a `pull_request` run inside the fork, into the fork's own `main`, runs a merge the
contributor controls. For pull requests
with no fork run for the head commit, one REST call per pull request reads
`GET /repos/<fork>/actions/workflows/ci-amd.yml` to distinguish "workflows disabled" from
"enabled but not yet pushed". It is read on every run, including for pull requests already
recorded as `awaiting_push`: a workflow can be disabled after it was enabled, by the
contributor or by GitHub after 60 days without activity in the fork, and the pull request
would otherwise keep waiting for a push that never runs CI. This is bounded by the number of
pull requests without a fork run for their head commit, not by the total.

### State machine

![Fork CI reconciler states](images/diagram_fork_ci_states.svg)

The draft state and the two review labels depend only on the state and on whether the pull
request is the author's draft: a draft whose last convert-to-draft event was not by
`github-actions[bot]`, or a pull request opened as a draft. `compute_projection` in
`fork_ci_reconcile.py` holds this table, and `test_projection_table` checks it. The table follows
one rule: a draft waits for the author, `ready for maintainer review` waits for a maintainer
review, and `needs project ci` waits for a maintainer to review the CI change and add
`use project ci`. `needs_project_ci` is decided from the head commit's changed files, and from
whether another gated pull request to a different base has the same head commit, before the fork
is looked at, so it holds whatever fork CI is doing (see "Trusting a green fork run"). Drafts do
not count towards the open pull request limit, so marking a draft ready needs a free slot: GitHub
refuses it for an author at the limit, whoever tries, maintainers included. The state comment of
a green author's draft therefore tells the author to close or finish one of their other open pull
requests first.

The "Turn" column is the first line of the state comment and the `Fork CI / Tests (AMD)`
description (see "State comment").

| State | Turn | Draft | `ready for maintainer review` | `needs project ci` |
|---|---|---|---|---|
| setup_required | Author's turn: enable CI in your fork | draft | remove | remove |
| awaiting_push | Author's turn: push a new commit | draft | remove | remove |
| failed | Author's turn: fix the failed jobs | unchanged | remove | remove |
| failed, the run could not start | Author's turn: check your fork's Actions settings | unchanged | remove | remove |
| failed, the run was cancelled before any job failed or timed out | Author's turn: re-run or push | unchanged | remove | remove |
| running | No action needed: CI is running in the fork | unchanged | remove | remove |
| green | Maintainers' turn: review | undraft | add | remove |
| green, base too old | Author's turn: rebase and push | undraft | add | remove |
| green, author's draft | Author's turn: mark it ready for review (on a base too old: rebase and push) | unchanged | remove | remove |
| needs_project_ci | Maintainers' turn: review and add `use project ci` | undraft | remove | add |
| needs_project_ci, author's draft | Author's turn: mark it ready for review | unchanged | remove | remove |
| released | No action needed: moved to project CI | undraft, except the author's draft | unchanged | remove |
| ungated | No action needed: the base branch uses project CI | undraft, except the author's draft | unchanged | remove |
| closed | Author's turn: enable CI in your fork, then reopen | unchanged | remove | remove |
| gate_modified | Author's turn: remove the change to the fork CI gate | unchanged | remove | remove |
| gate_bypassed | Maintainers' turn: check the project CI run that should not have run | unchanged | remove | remove |

The reconciler never undrafts the author's draft. It does not draft a closed pull request either,
since the draft-state job runs after the close and GitHub refuses to draft a closed pull request.

| Observed fork state | Commit status | Comment |
|---|---|---|
| **setup_required**: workflow state is `disabled_fork`, `disabled_manually` or `disabled_inactivity`, or the fork has no `ci-amd.yml` | `error` (red), link to the fork's Actions page for `ci-amd.yml` | create or update: the exact `gh repo sync <fork> --branch main` and `gh workflow enable ci-amd.yml -R <fork>` lines followed by `git commit --allow-empty --only -m "Trigger CI"` and `git push`, and under "More" the browser alternative and `breeze ci audit`; on transition from any other state but `closed` or `needs_project_ci` (the workflow stopped running after it worked): also post a **new** comment, "Author's turn: enable CI in your fork again", saying why it stopped |
| **awaiting_push**: enabled, no run for the head SHA | `pending` (yellow), link to the fork's Actions page | update: names the head commit and gives the lines that push an empty commit, since a push without a new commit starts no run; on transition from setup_required: post a **new** comment, "Author's turn: push a new commit" (an edit would not notify) |
| **running**: run in progress | `pending` (yellow), link to the run | update: names the head commit; the run link is under "More" |
| **failed**: conclusion is failure, cancelled, timed out or startup failure | `failure` (red), link to the run | update with the jobs that did not pass and `gh run rerun <run id> --failed -R <fork>` for a flaky test; for a failure that comes from the target branch, merge or rebase once it is fixed, with a link to the contributor documentation on telling such a failure apart; for a startup failure the text says no job ran and points to the fork's Actions settings; for a run cancelled before any of its jobs failed or timed out it says the run has no result and asks to re-run the cancelled jobs or push; a run cancelled after a job failed or timed out is reported as failed. When the state comment already existed and did not show this run as failed, post a **new** comment with the same turn as the state comment ("Author's turn: fix the failed jobs", or "Author's turn: check your fork's Actions settings" for a startup failure), a link to the run and the re-run command (an edit would not notify); not for a run cancelled before any job failed, which nobody needs to be told about. To tell the two cancelled runs apart, the jobs of a cancelled run are read on every monitor run while it is the latest; while they cannot be read, the state comment is left as it is, so the notice is not lost to a comment that already records the run |
| **green**: conclusion success and the pull request does not change CI-defining files | `success` (green), link to the run | update: maintainers review; on a base too old, the author rebases with the exact commands and maintainers can review meanwhile; on the author's draft: the author marks it ready for review when it is |
| **needs_project_ci**: the head commit changes CI-defining files, or another gated pull request to a different base has the same head commit, whatever the fork shows (see "Trusting a green fork run") | `pending` (yellow), link to the pull request's changed files | update: says why fork CI cannot verify the pull request (its CI-defining change, or for a shared head commit the one fork CI result it holds for two bases) and that the fork run's job checks show for information only, and under "More" lists the CI-defining files it changes (see "Trusting a green fork run"); a maintainer reviews it, adds `use project ci`; the reconciler requests an eligible rerun when authorized, otherwise a new push or close and reopen is needed; on the author's draft: the author marks it ready for review first |
| **closed**: setup_required or awaiting_push for `close_after_days` without human comments | unchanged | close with a new comment, "Author's turn: enable CI in your fork, then reopen"; reopening restarts the clock |
| **released**: the pull request carries `use project ci` | `success` (green), link to the pull request's checks | update: the reconciler requests an eligible gated rerun when authorized; otherwise a new push or maintainer close and reopen is required; `fork ci required` is removed |
| **ungated**: the base branch has no gate, for example after retargeting to an older release branch | `success` (green), link to the pull request's checks | update: project CI is in use and starts on the next push, or when a maintainer closes and reopens; `fork ci required` is removed |
| **gate_modified**: the pull request changes the fork CI gate (see "Gate protection") | `error` (red), link to the pull request's changed files | post a **new** comment, "Author's turn: remove the change to the fork CI gate, then reopen", explaining why, then close; checked after gate tampering, before the fork state |
| **gate_bypassed**: a recorded project CI run of the pull request's branch bypassed the gate (see "Gate tampering") | `error` (red), link to the project CI run that should not have happened | post a **new** comment, "Maintainers' turn: check the project CI run that should not have run", explaining why, then close; takes precedence over every row above |

Rules that sit under the table:

- **Gate tampering wins.** The `gate_bypassed` check is evaluated first for every pull
  request whose eligibility reason is `external` or `pilot`; when it holds, the fork state is not
  consulted at all. A pull request that was already `green` loses the review label and is
  closed on the same run.

- **A new push resets the row.** The head SHA is recorded in the state comment. A push to a
  green pull request is observed as `running` or `awaiting_push` on the next run, which removes
  the review label, so maintainers never see an unverified push in the queue. `awaiting_push`
  also drafts it. `running` and `failed` leave the draft state alone, so a rebase of an approved
  pull request that hits a flaky test does not draft it and cancel its auto-merge.
- **Author drafts are respected.** "draft" in the table means the reconciler converts to draft
  if the pull request is not already one. On `green` it undrafts only when GitHub's timeline
  shows the last convert-to-draft actor was `github-actions[bot]`. A pull request the author
  drafted stays a draft until the author marks it ready, and is then treated like any other
  on the next run. This is derived from GitHub's own record, not from the reconciler's
  memory, so it survives missed runs.
- **`use project ci` is the escape hatch.** Only pull requests carrying `fork ci required`
  are touched, and adding `use project ci` takes a pull request out of the state machine on the
  next run (see "Override labels"). Removing `fork ci required` by hand is not enough: it updates
  the pull request, so discovery finds it again and labels it back while it is still gated.
- **Deleted head repository** is verified via the GitHub REST API to rule out transient API
  errors. If confirmed unavailable, it is reported as unknown (see below) and otherwise left alone.
- **The close clock** starts at the `since` timestamp recorded for the current state and
  resets on any state change, new commit push or retarget. Before closing after `close_after_days` (in
  `setup_required` or `awaiting_push`), the reconciler checks for recent human activity
  (including issue comments, reviews, inline diff comments, and suggestions); closure is deferred
  as long as human discussion has occurred within `close_after_days`. Closing for inactivity records
  `closed` in the marker, so the first run after a reopen sees a state change from `closed` and starts
  a fresh clock rather than closing the pull request again at once. Only a reopen recorded in the timeline
  after the marker counts: an open pull request with a `closed` marker and no such reopen is one whose
  closing comment or close failed, and the next run finishes the closure. The same holds for a
  `gate_bypassed` marker, where only a reopen by someone other than the author counts, so the
  closure is finished even after the offending run has left the tampering check's window.
- **New comments go first.** A nudge, a "fork CI stopped running" notice, a failure notice, a
  closing explanation or a tampering notice is posted before the state comment records the new state, so when
  posting fails the next run sees the old state and posts it again; a repeat is preferred to a
  lost notice.
- **`fork ci required` goes last.** When a run removes the label (on release, or for an
  ungated base branch), it does so after every other change, so a failure on the way leaves
  the label in place and the next run retries the rest.

### Trusting a green fork run

The fork run executes the workflow files and the breeze sources of the pushed commit, and the
`build-info` job decides from them which jobs run and on which runners. A pull request that
changes them decides what its own fork CI checks, and could make it pass trivially. CI-defining
files are those that can change the `build-info` outputs: `.github/` with the workflows, the actions
and the gate configuration, the breeze sources whose selective checks compute the outputs, the files
that install breeze, and `scripts/ci/prek/`. Selective checks runs `scripts/ci/prek/update_providers_dependencies.py` to
generate the gitignored `generated/provider_dependencies.json`, and the script runs with its
directory first on `sys.path`, so any module added there would run as well. Other CI
scripts, Dockerfiles and prek configuration change only what a selected job does, so they are
reviewed with the rest of the diff and do not hold the pull request back.

A run of such a commit can never be trusted, so the reconciler does not wait for it. For each new
head commit, after the gate tampering and gate protection checks and before it looks at the fork,
it lists the pull request's changed files (`GET /repos/apache/airflow/pulls/<n>/files`) and then
reads the pull request again: the files endpoint lists the current head and base, so when either
moved meanwhile nothing is decided or recorded, and the next run decides for the new ones. One
listing serves both this check and gate protection when both need it in the same run. If any file
is under `.github/` and not exempt, is under `dev/breeze/src/` or `scripts/ci/prek/`, is
`dev/breeze/pyproject.toml`, `dev/breeze/uv.lock` or `scripts/ci/install_breeze.sh`, or the list reaches GitHub's 3000-file cap
so the rest cannot be seen, the state is `needs_project_ci`, whatever the fork shows. The fork result
is not used for that head commit, and the fork run's job statuses still show for information only:
the pull request is not drafted for missing fork CI setup or a
missing push (a draft the reconciler made earlier is undone, as for `green`), it is never closed for
inactivity, and the reconciler reports no `CI run started` from the fork run for it. A
`CI run started` it reported before the commit entered this state stays. `CI passed` fails, saying
that a maintainer adds `use project ci` after review (see "The `CI passed` check"). It gets no review
label, the status is pending and links the changed files, and it is labelled `needs project ci` so
maintainers can list these pull requests, review the change and add `use project ci`. A draft the
author made gets no label until the author marks it ready for review. With `CI passed` failing it
cannot be merged until then. It is not posted to Slack: the label already lists these pull requests, and a
post for every new commit would bury the CI breakages that channel is for.
The reconciler removes `needs project ci` as soon as the state is anything else, for example after
a push that no longer changes these files. A renamed file counts with both its old and its new path,
so moving a workflow out of `.github/` is a change to `.github/` too.

The exempt files of `.github/` are listed in `NOT_CI_DEFINING_PREFIXES` and `NOT_CI_DEFINING_FILES`:
`ISSUE_TEMPLATE/`, `instructions/`, `skills/`, `AGENTS.md`, `CODEOWNERS`, `PULL_REQUEST_TEMPLATE.md`,
`SECURITY.md`, `boring-cyborg.yml`, `dependabot.yml`, `mergeable.yml` and `zizmor.yml`. They do not
decide which jobs run and are reviewed like any other file. A new file there that is not in the lists
holds the pull request, so a script a workflow starts to read is held without anyone remembering to
add it.

The answer is recorded in the state comment's marker with the head commit (`"changes_ci": true` or
`false`), the way `gate_checked` is, so the files are listed once per head commit. The changed files
depend on the base branch as well, so an answer recorded before the pull request was last retargeted
(a `BaseRefChangedEvent` in the timeline newer than the marker's `since`) is listed again, and the
state starts again with a new `since`, so later runs reuse the new answer. Only the earliest bot
comment with a marker counts (see "Discovery"). Still, a green fork run counts only on the word of
the `Fork CI / Tests (AMD)` status, which only `apache/airflow`'s own tokens write, never of a
comment: unless that status already records `green` for the head commit, written after the last
retarget, the files are listed again before the state becomes `green`. For `needs_project_ci` the
marker also keeps the first 10 CI-defining files (`ci_files`) and how many more there are
(`ci_files_more`), which the state comment lists, so later runs show them without listing the files
again. A path longer than 200 characters is kept as its last 197, after `...`, so that the
comment, which holds each listed path twice, stays within GitHub's 65,536-character limit. The
names are the contributor's, so `>` is written as `\u003e` in the marker, which keeps a
name from ending the HTML comment it is in, and the comment shows them sanitized. A marker written
before the field existed lists the files once, and the answer is recorded with the next state
comment the reconciler writes; a failed run whose jobs cannot be read keeps the old comment, so the files are
listed again on the next run. A green run's tested base is compared again after a retarget too
("Tested base"), and the status is written again to date that. A commit status belongs to the
commit, so it cannot hold one result per base: when another gated pull request with a different
base has the same head commit, both are `needs_project_ci` whatever their fork runs show and wait
for a maintainer, reported to Slack once.

This is a guard against the cheapest way to fake a green run, not a guarantee. Any change can
weaken the tests it ships with (a `conftest.py` that skips tests, for example), exactly as it
can for a pull request that runs project CI. A green fork run tells a maintainer the pull
request is worth reviewing; the review remains what decides whether it is merged.

### Gate tampering

`pull_request` runs use the workflow files of the pull request's merge commit, so a gated
pull request can edit `ci-amd.yml` to drop the `gate` job or its `if` on `build-info`, or add
a workflow file with a `pull_request` trigger, and get project CI anyway. The gate job cannot
prevent this (see "Security considerations"); the reconciler detects it after the fact and
closes the pull request, which also stops further pushes from triggering `pull_request` runs
in `apache/airflow`.

The check applies only to pull requests whose `fork_ci_gate.decide` reason is `external` or
`pilot`, recomputed from the pass 2 fields. A pilot participant's pull request is gated from
its creation, or from its first run after the join instant, so it never ran project CI
legitimately since unless `use project ci` was on it, which is accounted for below, or it was
opened before the `[pilot]` entry merged (see "Contributor pilot"). Committers piloting with `use fork ci` are excluded:
their pull request legitimately ran project CI before the label was added.

The check works from the runs `apache/airflow` recorded, not from the head commit. Once per
reconciler run, paginated REST calls list the workflow runs created in the last 6 hours for
every event that runs the workflow files of a pull request's merge commit: `pull_request`,
`pull_request_review` and `pull_request_review_comment`
(`GET /repos/apache/airflow/actions/runs?event=<event>&created=>=...`). They are matched to pull
requests by head repository and branch. Looking at every recent run of
the branch, rather than only at the head commit, is what stops a contributor from pushing a
tampered commit and then a clean one to hide the tampered run. The 6-hour window spans many
monitor cadences. Runs created before the most recent removal of `use project ci` are
ignored, because they ran legitimately while the label was on. So are runs created before the
most recent reopen of the pull request by someone other than its author, which is how a
maintainer brings back a pull request closed for tampering; reopening one whose gate is still
missing triggers a new run, which is caught again. A reopen by the author does not count, so
closing and reopening one's own pull request cannot hide a tampered run. Runs are listed per
fork branch, because GitHub records no pull request on runs from forks. A run made while the
pull request targeted a base branch without the gate, known from its retargets in the
timeline, is project CI by design and ignored; its changes are compared with that base. When
another pull request from the same branch was open within the window, a matching run could be
that one's, so it is reported to Slack as an attention item rather than closing the pull
request. A run counts as a bypass when both signals hold:

1. **The run did project CI work.** Either the default branch's version of the run's workflow
   is not triggered by the run's event, which covers an injected workflow and a trigger the
   pull request added to an existing one (for example `pull_request` on `ci-arm.yml`, which
   has no gate), and one of its jobs started and was not skipped (judged as for `ci-amd.yml`
   below when it is that workflow, and counted as work when the jobs cannot be listed), so a
   fork-only workflow the pull request adds and guards off in `apache/airflow` does not count;
   or it is a `ci-amd.yml` run that has run for more than 5 minutes, finished or still running,
   and whose jobs (`GET .../actions/runs/<id>/jobs`) show more than the gate: a started job that
   was not skipped, other than `Fork CI gate` and the jobs that run in every gated run
   (`Check if the run is needed`, which has no steps for pull requests, and the `CI passed` job,
   named `CI passed (project CI not run)` when project CI was skipped and, when a newer push
   cancelled the run before `Build info` started, `CI passed (run cancelled)` -- or `CI passed`
   from a `ci-amd.yml` that does not use that name yet), a missing or duplicated gate job, one
   of those jobs appearing twice (every `CI passed` name counts as the same job), or one of them
   running for more than 5 minutes. The last two cases catch project CI work done in jobs
   renamed to one of their names. A job counts as started only when a runner picked it up (a
   non-zero `runner_id`, or steps): a queued job reports its creation as `started_at`, and a run
   cancelled by a newer push marks its never-started jobs `completed` and `cancelled`, so a gate
   waiting for a runner would otherwise look like project CI work. A running run is judged as it
   goes, so one tampered to outlast the 6-hour window is still caught. A gate-only run finishes
   in about a minute, so jobs are listed only for the rare long runs. The triggers are read from
   the monitor's own checkout of `main`, so no API call is needed; a pull request into a release
   branch is judged by `main`'s workflows.
2. **The run's own commit changes workflow files.** The compare of the base branch with that
   commit (`GET /repos/apache/airflow/compare/<base>...<fork-owner>:<sha>`, first page only:
   the API returns `files` on the first page and lists commits on the others) must show a path
   under `.github/workflows/`. It is the run's commit, not the pull request's current head,
   so a later push that reverts the workflow change does not clear the signal. A change set
   at the compare API's 300-file cap counts as changing workflows, so padding a tampered
   commit with files cannot hide the change.

GitHub lists at most 1000 runs for such a query. When more were created in the window, the
reconciler reports on Slack that the tampering check was incomplete for that run.

Signal 2 exists so that project CI runs with a legitimate cause do not close pull requests that
leave `.github/workflows/` alone: a pull request created before an `enabled_since` that was
later moved back for the backlog reset, or one that was released with `use project ci` and
later re-gated, has full runs but does not touch workflows. Only the removal of
`use project ci` and a maintainer's reopen bound which runs count, so a workflow-editing pull
request that becomes gated any other way (the backlog reset, a removed allowlist entry, a
contributor losing their collaborator association) with full runs in the last six hours
(`TAMPER_WINDOW`) is closed. Signal 1 exists so that an external pull request that edits
`ci-amd.yml` legitimately, and leaves the gate intact, is not closed for touching the file.

When both hold the reconciler records `gate_bypassed` in the state comment marker, removes
`ready for maintainer review`, posts an `error` status whose
`target_url` is the project CI run that should not have happened, posts a new comment and
closes. The comment says which run was observed, that changes to `.github/workflows/` from a
gated pull request cannot be verified in `apache/airflow` without a maintainer, and that a
maintainer can reopen the pull request with `use project ci` if the workflow change is
wanted. The closure is also reported to Slack as an attention item, with the pull request
number, the author login and the run link.

Reopening without a change triggers a new `pull_request` run that bypasses the gate again,
and the pull request is closed again. Reopening after a push that restores the gate
triggers a fresh `pull_request` run in `apache/airflow` in which only `gate` executes, so
signal 1 no longer holds and the pull request re-enters the fork state machine. `use project
ci` releases it like any other gated pull request; a maintainer who wants to keep an external
workflow change has to leave that label on.

### Gate protection

The gate decides where a pull request's CI runs, so a pull request whose CI runs in a fork must
not change it: the change would decide where its own CI runs, and a maintainer reviewing it later
would be reviewing a pull request that already escaped the gate. For every pull request the
tampering check applies to (`external` and `pilot`), the reconciler lists the changed files once
per head commit, with the listing the CI-defining files check uses, counting a renamed file under
both paths, and closes the pull request
with a comment explaining why when it changes any of:

- `dev/breeze/src/airflow_breeze/utils/fork_ci_gate.py`, the reconciler modules
  `fork_ci_reconcile.py`, `fork_ci_github.py` and `fork_ci_messages.py`, or
  `.github/workflows/fork-ci-monitor.yml`;
- `.github/fork-ci-gate.toml`, other than adding, changing or removing the author's own
  `[pilot]` entry, which is how contributors join and leave the pilot (the configuration is
  parsed from the head commit and compared with its version at the pull request's merge base,
  so comments and later changes on the base branch do not count);
- the `gate` job of `.github/workflows/ci-amd.yml`, the `needs` and `if` that make `build-info`
  depend on it, the whole definition of every job that runs when the gate skips `build-info`
  (one whose `if` calls `always()`, `success()`, `failure()` or `cancelled()`, in any case, or
  all of whose `needs` run, such as `ci-passed`, which reports the `CI passed` check the merge
  ruleset requires), including whether such jobs are added or removed, the `name` of any job,
  with its `strategy` when the name is an expression (GitHub treats a skipped required check as
  passed, so a job skipped in a gated run and renamed to `CI passed` would satisfy the merge
  ruleset), or the workflow-level `on`, `defaults`, `env`, `permissions` and `concurrency` (the
  head and merge-base versions are parsed and those parts compared, so other changes to the
  workflow are left to the CI-defining files check of "Trusting a green fork run"; a head version
  that does not parse as a workflow, uses YAML aliases, or cannot be compared counts as a change).

A changed-file listing at GitHub's 3000-file cap may leave out a gate file, so such a pull
request is closed as one whose gate change cannot be checked.

The state comment's marker records `"gate_checked": true` with the head commit only when this
check ran for it, so a marker written before the check existed, or while `use fork ci` exempted
the pull request, does not count, and a retarget since the state began makes it check again.
The changed files are listed for the pull request as it is when listed, so the head commit and
the base branch are read again afterwards: if either changed, nothing is recorded and the next
run checks the pull request again, with the gate configuration of its new base. Otherwise a
retarget to a base without the gate in between could close a pull request that should be
released to project CI.

The state is `gate_modified`: the pull request loses `ready for maintainer review`
and `needs project ci`, gets an `error` status linking its changed files, and the closure is
reported to Slack as an attention item. Gate tampering is checked first and wins. When closed for `gate_modified`,
the author can revert or remove the gate change and reopen the pull request; if reopened with the
gate change still present, it is closed again on the next run. A maintainer who wants the
change adds `use project ci`, which releases the pull request before any of these checks. Each
of these files carries a comment saying so.

### State comment

One comment per pull request, created on first contact and edited afterwards. It starts with
an HTML marker the reconciler parses:

```
<!-- fork-ci-gate: {"state": "awaiting_push", "sha": "abc123", "since": "2026-09-19T10:00:00Z"} -->
```

followed by the human text for the current state. Its first line says whose turn it is, in bold:
"Author's turn", "Maintainers' turn" or "No action needed", a colon and the one thing to do. Then
come a paragraph for the author, with the exact command when there is one, and one for
maintainers. The rest (setup alternatives, the tested base, the run link and, while CI runs in the
fork, why it does) is under a collapsed "More", and the AI-attribution footer follows it. `TURNS` in
`fork_ci_messages.py` holds the first line and both paragraphs for every state, the author's draft
and a base too old for `CI passed`; `find_turn_case` picks the entry, and the state comment, the
`Fork CI / Tests (AMD)` description and the `pending` `CI passed` asking to rebase all read it, so
they agree. A `pending` `CI passed` of a green run on an old base is rewritten when its description
differs, for example after a failed re-run revoked it. The new comments and the notes on CI file
changes open with the same kind of line.

The reconciler does not edit the state comment of a `released` or `ungated` pull request again, since
it no longer carries `fork ci required`. Its first line therefore states where CI runs, not a step,
and the paragraphs say how project CI starts if it has not.

Editing does not notify, which is the point: state churn is silent. The moments that need the
author's attention, such as the nudge after enabling workflows, a fork run that failed, the close
after inactivity and the close for gate tampering, are new comments. A failure notice is posted
once per failed run: when the state comment showed another state, another head commit, or an
earlier attempt of the run as failed. The first state comment of a pull request notifies by
itself, so a run that has already failed when it is posted gets no notice. GitHub's own
notifications for failed workflow runs in the fork (Notification settings, System > Actions,
"Only notify for failed workflows") reach the author too, if they turned them on.

A commit status belongs to the commit, not the pull request. When two gated pull requests have the
same head commit and different turns, `Fork CI / Tests (AMD)` shows the turn of the one reconciled
last, and the state comment of each shows its own turn.

All comment texts live in `dev/breeze/src/airflow_breeze/utils/fork_ci_messages.py` as
templates so wording can be reviewed in one place. Every comment ends with the AI-attribution
footer required by `contributing-docs/25_maintainer_pr_triage.md`. The texts must say that CI
is free for the contributor and finite for the project, must not characterise the recipient,
and must give the exact command to run. They link the contributor documentation
(`contributing-docs/18_contribution_workflow.rst#ci-in-your-fork`) rather than this document,
which that section links for maintainers.

A fork run that ends in `startup_failure` never ran a job: GitHub rejected the workflow before
running it, most often because the fork's Actions settings do not allow the actions or reusable
workflows it uses, sometimes because the workflow file is invalid. The run has no jobs, so there
are no job statuses either, and GitHub's error is only on the run page. It is handled as `failed`,
but `Fork CI / Tests (AMD)` says "Author's turn: check your fork's Actions settings", and the state
comment explains what to check instead of asking to fix failures.

For a failed run that started, the state comment lists the jobs that did not pass, each linking
to the job in the fork, at most 10 of them, failed jobs before timed-out and cancelled ones; the
job statuses list them all. The jobs come from
`GET /repos/<fork>/actions/runs/<id>/jobs?filter=latest`, reused from the job statuses when they
read them in the same run. A finished run's jobs do not change, so the marker records the run and
attempt the list belongs to (`failed_run`), and later runs do not read the jobs again while the
comment would otherwise stay the same: a failed pull request costs one jobs read per fork run, not
one per reconciler run. Job names come from the contributor's workflow, so each is shown in a code
span with backticks and line breaks replaced. When the jobs cannot be read and the state comment
already shows this head commit as `failed`, it is left as it is until the next run, rather than
dropping the list; otherwise the `failed` state is posted without the list, so the comment does
not keep describing a running or earlier run, and the next run tries the read again. With the list
the comment gives `gh run rerun <run id> --failed -R <fork>`: a re-run keeps its check suite, so the
reconciler sees it as `running` and then as the result of the new attempt. When `build-info` passed,
the re-run does not run it again, so the failed jobs test the same commit of the target branch: the
comment offers it for a flaky test, and asks to merge or rebase once the target branch is fixed for
a failure that comes from it. A read that
failed after its retries is not repeated in
the same run, whether the job statuses or the state comment made it, so persistent server errors
cost each failed pull request one sequence of retries a run, not two.

### Commit status

The reconciler posts a commit status with context `Fork CI / Tests (AMD)` on the pull
request head SHA in `apache/airflow` (`POST /repos/apache/airflow/statuses/<sha>`). That is
how the state becomes visible without opening the pull request: red for `setup_required`
and `gate_bypassed` (`error`) and `failed` (`failure`), yellow for `awaiting_push`,
`running` and `needs_project_ci` (`pending`), green for `green` (`success`). `target_url` is the run
in the fork when one exists and the fork's Actions page for `ci-amd.yml` otherwise, so a maintainer
can open the fork run in one click; for `gate_bypassed` it is the project CI run that was
observed, and for `needs_project_ci` the pull request's changed files. The `description` is the
first line of the state comment, under 140 characters, so it says whose turn it is. For `running`,
`failed` and `green` it is followed by the fork run's passed and cancelled jobs, such as
"Maintainers' turn: review (127 jobs passed)" or "Author's turn: fix the failed jobs (97 jobs
passed, 31 cancelled)", since neither is posted as statuses of their own (see "Job statuses").
The counts are taken from the jobs the run read for its job statuses, or else from the marker of a
completed run whose jobs are all reported, so a status write that failed after the state comment
recorded the run still gets them; otherwise the status keeps the counts it shows, and they are never carried over from another state. The reconciler
reads the state back from the description without the counts, and accepts counts only on those
three states. The descriptions of `running`, `failed`, `green` and `gate_bypassed` from before they
said whose turn it is are recognised too: an open pull request carries one until the next run
rewrites it, and a closed one until it is reopened, keeping its green decision, its job counts and
the link to the run that bypassed the gate.

Statuses are immutable and per SHA. The reconciler compares the desired `(state,
target_url, description)` with the current one fetched in the pass 2 query and posts only on
a difference, so a stable pull request costs nothing and a new push naturally starts with no
status until the next run. The status feeds `statusCheckRollup`, which is what the pull
request list, the merge box and the triage skill already read.

Commit statuses were chosen over check runs because a check run created with the workflow
token is attached to the creating workflow's check suite and its details link then opens the
monitor run rather than `details_url`. A status honours `target_url`.

### Job statuses

Next to the aggregate status, each failed job of the fork run is reported as its own commit
status, so the pull request shows which jobs failed, each linking to the job in the fork. Passed
jobs are counted in `Fork CI / Tests (AMD)` instead, and cancelled jobs in it and in one status of
their own, `Fork CI / Cancelled jobs`.
The run is the one `Fork CI / Tests (AMD)` reports (its `databaseId` is fetched with the check
suites); its jobs come from `GET /repos/<fork>/actions/runs/<id>/jobs?filter=latest`.

- The context is `Fork CI job / <job name>`, with non-printable characters replaced and the name
  shortened to 100 characters. Job names come from the workflow of the contributor's commit, so
  the prefix is what keeps a job from posting `Fork CI / Tests (AMD)`, from which the reconciler
  reads its decisions back, or `CI passed`, which the merge ruleset requires. Jobs that share a
  context, which GitHub compares case-insensitively, are reported as the worst of them.
- Only finished jobs are reported: a failed, timed-out or unstartable one as `failure`, and a
  successful one as `success` only over a status of the same job that is not a success, such as
  its failure in an earlier run of the commit, which would otherwise keep showing. A full-matrix
  run has about 130 jobs and each status is a write, so posting every passed job would take most
  of the budget for what the aggregate status already says; on 2026-11-15 four such runs at once
  took about six hours to show.
- Cancelled jobs get no status each: a run cancelled by a newer push or by a failing job cancels
  dozens at once, and each would be a red status saying no more than a count does. Instead
  `Fork CI / Cancelled jobs`, linking the fork run, is `failure` with "31 jobs cancelled in the
  fork - see Details" while the run has cancelled jobs, and is overwritten with `success` and "No
  jobs cancelled in the latest fork run" once a later run of the commit has none; it is not posted
  for a run that never had any. The context is outside the job statuses' `Fork CI job /` prefix, so no job can
  post it. A job the run cancelled keeps what an earlier run of the commit reported for it. Queued and running jobs are not
  reported, so each job costs at most one write; `Fork CI / Tests (AMD)` shows the run as running, linking it, and with a
  5-minute cadence a per-job "running" status was behind the fork's own run page anyway. A job of
  a re-run in the fork keeps the result of the earlier attempt until it finishes. Skipped and
  neutral jobs, and the jobs every run has (`Fork CI gate`, `Check if the run is needed`,
  `Platform: AMD` and `CI passed`), are not reported.
- The desired statuses are compared with the head commit's current ones
  (`GET /repos/apache/airflow/commits/<sha>/status`), and only differences are posted, failures
  first. GraphQL has no mutation for commit statuses (`createCheckRun` exists, but see above for
  why check runs do not fit), so each one is a REST call, and they count towards GitHub's limits on
  content-creating requests: a reconciler run posts at most its share of `JOB_STATUSES_PER_HOUR`
  (240) for the time since the previous run, each write charged as it is made (see "Write
  budget"). What does not fit is posted by a later run, and once the budget is spent no further
  pull request's jobs or statuses are read in that run. Deferring alone is not reported, since
  later runs catch up and many failing runs at once can keep the monitor deferring while every
  run makes progress: the run log lists the deferred pull requests. A pull request whose fork run finished more than an hour
  ago (the `updatedAt` of its completed check suite) and still has statuses waiting is listed on
  its own as an attention item, so a delay that a busy backlog keeps pushing back shows which pull
  request it holds up; the item names the run, so it is posted once for that run.
- Commit statuses cannot be deleted and have no neutral state. When a run has completed, a job
  context posted for an earlier run of the same commit that the completed run does not have, or
  skipped, is overwritten with `success` and the description "Not in the latest fork run - see
  Fork CI / Tests (AMD)", so it no longer shows as running or failed; one that is already a
  success is left as it is.
- Once every job of a completed run is reported, the run is recorded in the marker as
  `jobs: "<run id>:<attempt>:<conclusion>:<passed jobs>:<cancelled jobs>"` (`runAttempt` is
  fetched with the check suites), so later runs do not read its jobs again. A marker recorded
  before the counts were added has none, and its run's jobs are read once more. A run in progress is read on every run, and a re-run in
  the fork is read again because its attempt changes, even when it ends with the same conclusion.
- Reporting job statuses is caught on its own: when it fails, the pull request is still
  classified, so for example a `CI passed` that no longer holds is still revoked. Reading a fork
  run's jobs fails now and then on GitHub server errors (HTTP 502, a reset HTTP/2 stream) that the
  next run gets past, so each failure is only logged, and the pull request is listed with the
  unknown items for Slack once its job statuses failed in nine runs in a row, about 45 minutes. The per pull request
  count is kept in the record the monitor carries between runs (`--reported-file`); without a readable record it
  starts again. The item's wording is fixed whatever the error, so it is posted once while the
  failure persists, and the run log has each run's error.

The job statuses are informational. Merging still depends on `CI passed`, and the state machine
on `Fork CI / Tests (AMD)`; a job status never changes either.

`job_statuses = false` in `.github/fork-ci-gate.toml` turns them off; the reconciler then posts
only `Fork CI / Tests (AMD)` and `CI passed`, as before. Statuses already posted stay on their
commits. Turn them off when the fork CI monitor's runs hit GitHub's rate limits; `dev/AGENTS.md`
records this for agents.

Each run logs what is left of the token's REST and GraphQL quotas (`GET /rate_limit`, which does
not count against them) and how many of its calls GitHub rate-limited; the client retries those with
backoff. Rate limiting in six runs in a row, about 30 minutes, adds a note to the Slack message, with fixed wording so
it is posted once while it persists; the count is kept in the same record as that of failing job
statuses.

#### Write budget

Measured on 2026-10-25 from `apache/airflow`'s own `Tests (AMD)` pull request runs (the same
workflow runs in the forks; `GET /repos/apache/airflow/actions/runs/<id>/jobs?filter=latest`,
jobs whose conclusion is not `skipped`, minus the four jobs that are not reported):

| Pull request | Run | Started jobs | Reported job statuses |
|---|---|---|---|
| Breeze test fix | [40138784120](https://github.com/apache/airflow/actions/runs/40138784120) | 11 | 7 |
| Documentation fix | [40169750323](https://github.com/apache/airflow/actions/runs/40169750323) | 16 | 12 |
| Google provider change | [40158907296](https://github.com/apache/airflow/actions/runs/40158907296) | 43 | 39 |
| CI change (full tests) | [40207881565](https://github.com/apache/airflow/actions/runs/40207881565) | 131 | 127 |

`apache/airflow` had 1898 `Tests (AMD)` pull request runs from 2026-10-18 to 2026-10-24, about 270 a
day or 11 an hour. Each reported job costs one write, its result. Since passed and cancelled jobs
are only counted in `Fork CI / Tests (AMD)`, a push costs one write per failed job (plus one per
job that passes after failing), and the estimates below, which assume every job is posted, are an
upper bound.

The limits that matter are GitHub's documented ones for the `GITHUB_TOKEN` of `apache/airflow`,
shared by every workflow of the repository: 1000 REST requests an hour, and 80 content-creating
requests a minute and 500 an hour. Assuming about 35 reported jobs for an average push:

- **Contributor pilot**, a few gated pushes a day: about 35 writes a push, under 10 an hour, under
  2% of the content-creating limit. A single full-matrix run (about 127 jobs) still spans a few
  monitor runs.
- **Gate enabled**, assuming about half of the pull request runs come from gated pull requests
  (about 5-6 pushes an hour): about 200 writes an hour without a cap, 40% of the content-creating
  limit and more at peaks. `JOB_STATUSES_PER_HOUR` holds job statuses to at most 240 an hour: 48%
  of the content-creating limit, leaving the rest to the reconciler's other writes (labels,
  comments, the aggregate statuses) and to the other workflows that share it. Job statuses then
  lag behind at busy times, the aggregate status does not. The `CI run started` statuses of pull
  requests whose CI runs in `apache/airflow` come out of the same budget, first and at most 6 a
  run (see "The `CI run started` check"), so they do not raise the total; at about 11 pull
  request runs an hour they take about 1 write a run.

Changes that reach many pull requests at once are bounded the same way. A merged `must rebase`
pull request turns every green gated pull request into a rebase request in one run, at three
writes each: `CI passed`, the `Fork CI / Tests (AMD)` status and the state comment (the pull request
stays `green`, so its labels and draft state do not change). With the 52 gated pull requests of the
pilot that is about 150 writes; with the 300 to 600 green ones expected once all external
contributors use fork CI it would be 900 to 1,800, past both of GitHub's limits for every workflow
of the repository. Two limits keep it under them:

- **Per run, `PLAN_WRITES_PER_HOUR`** (240 an hour) bounds the writes of the reconciler's plans,
  the draft changes of the draft-state job included. A scheduled run gets it for the time since the
  previous scheduled run, as for job statuses (see below): 20 writes for 5 minutes, at most 40; a
  targeted run gets 20. Once a run has spent it,
  a plan writes only a `CI passed` that is not a success, such as the rebase request, so no pull
  request can merge on a result that no longer holds. Its other changes follow in later runs: each
  run plans them again from what the pull request then shows, so the status already written is not
  written again, and the new comments go with the state comment that records them, so none is
  posted twice. Starting project CI for a pull request with `use project ci` counts too: it waits
  together with the release, and the gated run it re-runs is kept until then.
  Plans that close a pull request or report gate tampering are never held back. A
  push changes a pull request a few writes at a time, so the limit binds only in such bursts.
  Each rebase request leaves two writes for later, the `Fork CI / Tests (AMD)` status and the state
  comment, and a pull request that has rebased and turned green waits behind them for its
  `CI passed` success: at about 40 writes a run every 9 to 10 minutes, 300 rebase requests take
  about 15 runs, some two and a half hours, and 600 about five hours.
- **Per minute, `MAX_MUTATIONS_PER_MINUTE`** (60) in the GitHub client: a write past 60 in the last
  minute waits until it fits, instead of running into GitHub's 80 a minute and the secondary rate
  limits, which last longer than the burst. The 600 `CI passed` rebase requests of such a burst
  then take about ten minutes of the reconcile job's twenty. A run that times out keeps what it
  wrote, and the next run carries on.

The rebase requests themselves have no hourly limit. With more than about 400 green pull requests
they alone pass the 500 an hour, and GitHub's rate limits then slow the repository's other
workflows for up to an hour. Limiting them instead would leave the pull requests not yet asked to
rebase mergeable on a result that no longer holds until a later run reaches them, which is what the
up-to-date check of project CI accepts with its 10 a run. Merges are the rarer event, so fork CI
takes the rate limits; a `must rebase` label is rare too.

The up-to-date check of pull requests whose CI runs in `apache/airflow` writes at most
`MAX_UP_TO_DATE_PER_RUN` (10) statuses a run, rebase requests included, so a `must rebase` merge
spreads over its runs already.

A scheduled run gets the hourly budgets of job statuses and plan writes for the time between the
previous scheduled run's start and its own, not one twelfth of them. Both are read from the monitor's scheduled runs (`GET
/repos/apache/airflow/actions/workflows/fork-ci-monitor.yml/runs?event=schedule`, runs still
waiting in its concurrency group left out), so they are the same boundary of each run, setup
included, and not from the record the monitor carries between runs, which a failed run or a failed
Slack post leaves unchanged although that run may have posted statuses. A re-run counts from its
previous attempt's start (`GET /repos/apache/airflow/actions/runs/<id>/attempts/<n>`), so the time
earlier attempts had is not credited again. The monitor's other runs are not boundaries: a targeted
run posts no job statuses (see "Targeted runs"), the dispatch job's run writes nothing, and a run
started by hand, not being listed, gets one cron interval's share like a run whose previous run
cannot be read, which the next scheduled run counts again. GitHub
starts scheduled workflows later than their cron: on 2026-11-15 the 5-minute monitor ran every 9
to 10 minutes, so a fixed 13 writes a run (160 an hour at the cron's cadence) posted only about 82
an hour, and four full-matrix fork runs at once took about six hours to catch up. Runs queued
behind a slow one get little, since the time between them is short. At most
`MAX_JOB_STATUS_BUDGET_INTERVAL` (10 minutes) is counted, so a run after a gap, such as a
disabled workflow, posts at most 40 statuses at about one a second: half of the 80-a-minute
limit. When the previous run cannot be read, a run gets one cron interval's share, 20 writes.

The per-run caps and the run counts before a Slack note are derived from `MONITOR_INTERVAL` in
`fork_ci_reconcile.py`, which must match the monitor's cron (a test checks it), so changing the
cadence keeps the hourly totals above. The cadence was lowered from 15 to 5 minutes because a fork
run's failure or success, and its start when no targeted run sees it, reach a pull request only
when a scheduled run sees them: they showed up to 15 minutes late, plus GitHub's delay of scheduled
workflows. Unchanged pull requests cost no
writes, so the faster cadence adds reads, about 45 a run, well within the token's quotas, and
runner time: each run takes about two minutes, mostly installing Breeze, so the monitor uses
about 24 runner minutes an hour instead of 8. In `apache/airflow` its jobs, the push dispatch job
included, run on the smallest RunsOn runner rather than GitHub-hosted runners: waiting for a
runner in the ASF-wide pools took up to half an hour at busy times, and a scheduled run's
`draft-state` job waiting for one held the concurrency group, so the scheduled runs queued behind
it were cancelled. The repository variable `USE_PUBLIC_RUNNERS=true` moves them back to
`ubuntu-latest`.

These are estimates: the share of gated runs, the jobs per push and the pushes per pull request
are assumptions, not measurements. Watch the monitor's call counts in its run log after enabling
the gate, and turn `job_statuses` off if they approach the limits.

### Relationship to the triage skill

The `pr-management-triage` skill described in `contributing-docs/25_maintainer_pr_triage.md`
applies `ready for maintainer review`, drafts and closes pull requests under maintainer
confirmation. For gated pull requests the reconciler owns draft state, that label and the
close-after-inactivity decision; the skill must treat `fork ci required` pull requests as
out of scope for those three actions. Everything else the skill does (quality gates, pings,
suspicious-change flags) is unaffected.

### The `CI passed` check

The "Require CI on main" ruleset requires a `CI passed` check before a pull request can merge or
auto-merge; the required check names no integration, so a check run or a commit status of that
name from any source satisfies it. Project CI's `CI passed` job reports it, but a gated pull
request never runs project CI, so the reconciler reports it instead: when the state of the head
commit is `green`, it posts a `CI passed` commit status with state `success`, linking the fork
run.

- From a fork run, only `success` is posted. Without the status a gated pull request cannot merge,
  and it never competes with project CI's own check.
- `needs_project_ci` gets a `failure` `CI passed`, linking the changed files: "Changes CI files: a
  maintainer adds `use project ci` after review", or "Needs project CI: ..." for a head commit shared
  with a gated pull request to another base. A fork run uses the CI files the pull request changes,
  so it is not evidence, and without any status GitHub lists the required check as expected and
  waiting, which reads as CI still running. The failure says instead that the pull request waits for
  a maintainer and that the author has nothing to fix. It replaces any earlier status of the commit,
  such as a `success` the fork earned before a retarget, in the run that decides the state; a
  `success` that project CI earned is kept. Adding `use project ci` turns it to `pending` ("Waiting
  for project CI (use project ci)"), in the run that releases the pull request and in the pass over
  labelled pull requests below, and project CI then reports the check. If the head commit stops
  needing project CI without the label, for example when the other pull request sharing it closes,
  the failure becomes `pending` ("Waiting for fork CI to pass for this commit") until the fork run is
  green.
- A `green` run whose base is not current gets a `pending` `CI passed` asking to rebase, and one
  whose base could not be compared gets none (see "Tested base").
- When the head commit leaves `green`, for example a re-run in the fork that fails, a `success`
  posted earlier is overwritten with `pending` so the pull request cannot merge on it.
- A pull request carrying `use project ci` cannot merge on the fork result. GitHub requires both to
  pass when a check run and a commit status have the same name and that name is required, so the
  `CI passed` status and project CI's `CI passed` check run must both succeed. The run that
  releases the pull request (see "Override labels") overwrites a fork `success` on its head commit
  with `pending` ("Waiting for project CI (use project ci)"). It reads the labels from the pull
  request node rather than from the label search, which lags behind a new label by minutes; a
  `success` that project CI earned is kept. A labelled pull request that gets a new head commit can already carry a fork `success`
  posted for another gated pull request on that commit, while project CI's check run does not exist
  until it runs; the pass over labelled pull requests below overwrites that one.
- Every scheduled run also searches the open pull requests carrying the label, as they have left the
  state machine, and keeps the status in line with project CI. It only writes when the head commit
  already has a `CI passed` status: the project check run alone decides otherwise, and a `pending`
  the monitor created would block the pull request after project CI passed. The project CI result is
  the newest `pull_request` run of a project CI workflow file on the head commit whose job named
  exactly `CI passed` exists; a run that has no such job and reports `CI passed (run cancelled)` or
  `CI passed (project CI not run)` is ignored and does not hide an older run's result (a re-run
  keeps its check suite, so one that has both is judged by its `CI passed` job). While that
  job has not succeeded, a `success`, or the `failure` that asked for the label, is overwritten with
  `pending`; once it has, the monitor posts
  `success` ("Project CI passed for this commit"). The monitor checks the label actor's
  authorization and starts eligible project CI on its next run (see "Override labels").
  If no eligible original run exists, a new workflow run is needed. The pull request stays
  blocked until project CI passes, and then until the next scheduled monitor run posts the
  `success`. Those runs typically start 10 to 15 minutes apart, and each takes several minutes.
  Removing the label returns the pull request to the normal flow above: removing it updates the
  pull request, so discovery (open pull requests updated within the last 24 hours) labels it
  `fork ci required` again and the next run reports the fork result, replacing the waiting
  `pending` once the fork run is green.
  A pull request that is not gated after the label is removed (for example the gate is off) is not
  labelled again, so discovery posts the project CI `success` for it instead, when its head commit's
  `CI passed` status is one the reconciler wrote and is not `success`, and project CI has passed.
  Discovery only sees pull requests updated within the last 24 hours: one whose project CI passes
  later than that without any other update stays `pending` until it is updated.
- A commit status belongs to the commit, so the monitor never posts a fork `CI passed` `success`
  on a head commit that a pull request carrying `use project ci` has, even for another pull
  request on the same commit; the project CI pass owns those. Revocations to `pending` always go
  through. When the list of those commits cannot be read, it posts no fork `success` in that run. The list comes from a search that lags behind a new label, so
  before posting a fork `success` the monitor also reads the pull request itself, and the open
  pull requests of the same head branch (the listing that finds fork pull requests), and skips the
  post when one now carries the label or the head commit is new. A duplicate pull request from
  another branch at the same commit is not found this way. A targeted run writes nothing for a pull
  request whose fork run is green, since it does not read that list; the next scheduled run decides
  it.
- The protection is eventual, not atomic. Nothing reacts to the label when it is added
  (`pull_request_target` is not used, see "Goals and non-goals"), so a fork `success` posted
  before the label stays until the next monitor run that completes. Scheduled runs typically start
  10 to 15 minutes apart and each takes several minutes; it is longer when GitHub delays or drops a
  scheduled run or a run fails, and one more
  cycle when the label arrives after a run has taken its snapshot of the pull request. The pull
  request can merge on the fork result in that window. A maintainer who adds the label by hand
  must wait for the monitor to revoke the fork result before merging or enabling auto-merge.
  The monitor starts eligible project CI after checking authorization. Before that check,
  a push may start project CI based on the label regardless of who applied it.
  A rebase moves the head to a commit without the fork result, which closes the window; after a
  close and reopen, the maintainer waits for the `pending` before merging or enabling auto-merge,
  or starts the monitor by hand (`workflow_dispatch`). A strict merge-time guarantee needs a
  required check bound to a source, which is out of scope here. Revoking a `success` is never
  limited by the per-run budget of commit statuses; posting the project CI `success` is.
- Known limitation: the ruleset accepts `CI passed` from any source, so a pull request that changes
  workflows can make its own project CI run produce a `CI passed` check run. This holds for every
  pull request that runs project CI; reviewers must check changes to CI files before adding
  `use project ci`, and again on every push of a labelled pull request, since the label survives
  pushes.
- In a gated run of `ci-amd.yml` every job after the gate is skipped, so project CI's `CI passed`
  job must not report success there; it reports under another name when `build-info` is
  skipped, and the reconciler's status is the only `CI passed` the pull request has.

### The `CI run started` check

Fork CI reports to the pull request only when the monitor runs, and until then a gated pull request
shows only skipped checks. A push to a gated pull request starts a targeted run once the push's
`Tests (AMD)` run is created in `apache/airflow` (see "Targeted runs"); the fork run's end, and its
start when no targeted run sees it, wait for a scheduled run. Its cron is every 5 minutes, but GitHub
starts scheduled workflows late: in mid-December 2026 the monitor's successful scheduled runs started a
median of 13 minutes apart, 24 at the 90th percentile. The gate cannot say more itself: it runs on the contributor's
`pull_request` event with a read-only token. Instead both CI rulesets in `.asf.yaml` also require a
`CI run started` check, which nothing reports when a commit is pushed, so GitHub lists it on every
pull request as expected and waiting for its status. The reconciler reports it, as a commit status
with state `success` linking the run:

- for a gated pull request, once the fork has a run of `ci-amd.yml` for the head commit, whatever
  its state; the fork run is linked, so the contributor can follow it before it ends. For a head
  commit in `needs_project_ci` the reconciler reports none from the fork, but one it reported before
  the commit entered that state stays; otherwise project CI reports it once a maintainer adds
  `use project ci` and it runs.
- for every other open pull request, once project CI has a `pull_request` run for the head commit
  that is not waiting for a maintainer's approval. Which workflow runs project CI depends on the
  base branch: `ci-amd.yml` on `main` and the release branches it was backported to,
  `ci-amd-arm.yml` on release branches cut before it, `ci.yml` on the older v2 and providers
  release branches, and `airflow-ctl-tests.yml` on the airflow-ctl release branches; a run of any
  of them counts. One GraphQL search lists the open
  pull requests without `fork ci required`, most recently updated first, with the head commit's
  `CI run started` status and its GitHub Actions check suites. Pull requests discovery labelled in
  the same run are skipped, since the search index can still list them without the label. When the
  last commit listed is not the head, as after a rebase that keeps old commit dates, two REST calls
  read the head commit's statuses and its `pull_request` runs instead.

For the other pull requests, folding the check into the scheduled runs costs no runner per push, at
the price of a pull request waiting for the next scheduled run before it can merge, which a CI run
takes longer than anyway. Each new head commit needs one write, taken first out of the per-run
budget of job
statuses (see "Job statuses"), since merging waits for it; at most `MAX_CI_RUN_STARTED_PER_RUN` (6) such
writes per run, so job statuses keep at least half of the budget, and after the check became required the open pull
requests are caught up a batch at a time. A release branch has no monitor of its own, but `main`'s monitor covers pull
requests to every base branch.

### Gated project CI runs are deleted

The newest eligible gate-only run for the current head is retained
while the pull request remains gated, allowing the reconciler to
request an authorized project CI rerun. Older eligible runs are
removed. A run selected for a project CI rerun is preserved during
the release reconciliation. A run approved after waiting is not
retained, since only a first attempt can be rerun.

A gated run of `ci-amd.yml` lists every project CI job on the pull request as a skipped check,
next to the fork's result in `Fork CI / Tests (AMD)`. GitHub cannot delete or update single check
runs created by GitHub Actions, so the reconciler deletes the whole run once it completed: the
`ci-amd.yml` `pull_request` runs of a gated pull request's branch from the tamper window in which
the gate, `Check if the run is needed` and `CI passed (project CI not run)` succeeded and every
other job was skipped. A run in which anything else happened, including a run the tampering check
counts as project CI work, is kept, and so is a run whose commit changes `.github/workflows/` or
whose change set is too large to check: such a commit could do project CI work under the gate's
name within its time limit, and its run is the evidence. A re-run is kept too: deleting a run
deletes every attempt, and an earlier attempt may have run project CI. The exception is a run of a
contributor whose workflow runs need approval: its first attempt ends as `action_required` without
running a job, and approving it re-runs it as a second attempt. A second attempt whose first one
ended that way is deleted under the same conditions; the reconciler reads the first attempt to tell,
and keeps the run when it cannot, or when the run was re-run again. Nothing is deleted for a pull
request in the `gate_bypassed` state. A dry run only reports the deletions.

A push soon after opening a pull request cancels its first run, often while the gate is still
deciding, and the run that replaces it is the one left to fork CI. The cancelled run lists its
jobs as cancelled checks next to the fork's green result, so it is deleted too, under the same
conditions: completed, first attempt or one approved after waiting, its commit does not change `.github/workflows/`, and no job
did project CI work by the tampering check's rules. Of its jobs only the gate and the jobs that
also run in a gated run started, none failed, and at least one was cancelled.

### Tested base

A fork run tests the pushed commit merged with a commit of the base branch ("Testing the merged
result"), as project CI's `pull_request` run tests GitHub's merge commit. The base branch moves on
after the run, so `CI passed` is only reported for a run whose merge is recent enough.

When a head commit turns green, the reconciler reads the merge the run tested from the step of its
`Build info` job that names it, and checks it against GitHub, once per head commit:

- the named branch must be the pull request's base branch;
- `GET /repos/apache/airflow/compare/<tested commit>...<fork-owner>:<sha>` must give the named merge
  base, so the merge is the one GitHub would compute for the head commit;
- `GET /repos/apache/airflow/compare/<tested commit>...<base>` must say the base branch is
  `ahead` of the tested commit or `identical` to it, so the tested commit is on the base branch, and
  its `ahead_by` is how far behind the merge is (`behind`).

The result is stored in the marker as `"base": {"sha", "behind", "overlap": [], "merged": true}`.
The run's report is trusted as far as its green result is: both come from the workflow of the head
commit, which a pull request changing CI-defining files is not trusted with in any case (see
"Trusting a green fork run").

A run whose named merge does not check out, for example a pull request to a stable branch, whose
fork run merges with the test branch that shares its defaults, gets no `CI passed`: its jobs tested
that merge, so neither it nor the head commit as it is says what the merged result would do. As for
a compare that fails, the pull request is listed for Slack, and a maintainer can run project CI for
it with `use project ci`.

A run that names no merge, because the conflict check could not resolve one, tested the head commit
as it is and is compared as such:

- `GET /repos/apache/airflow/compare/<base>...<fork-owner>:<sha>` gives the merge base, the commit
  of the base branch the fork run tested on top of (`sha`), the commits the base branch has since
  (`behind`), and the files the pull request changes.
- When `behind` is not zero, `GET /repos/apache/airflow/compare/<merge base>...<base>` gives the
  files the base branch changed since. `overlap` is the paths in both lists, a renamed file
  counting under both paths.

`CI passed` is reported only when the base is current: fewer than `MAX_BEHIND_COMMITS` (300, a
median of about nine days of `main`, two to three weeks in quiet periods) commits behind, and, for a run that did not test the merge, no overlap.
Otherwise the state stays `green` (the pull request can be reviewed, and its status, labels and
draft state are those of `green`), the state comment says how far behind the base is or lists the
overlapping files and gives the rebase commands, and `CI passed` is posted as `pending` with a
description saying to rebase. A rebase and push starts a new fork run, which is compared again when
it turns green. Every green state comment names the base commit the run tested, whether merged
with it or on top of it, and how far behind it was, and the `CI passed` description names it as
well.

The compare API lists at most 300 files. For a run that did not test the merge, a pull request with
more is listed with `GET /repos/apache/airflow/pulls/<n>/files` instead (up to 3000); a base branch
that changed 300 or more files since the merge base cannot be checked and counts as overlapping,
which a rebase resolves. When the compare fails, `CI passed` is not reported, the failure is
reported to Slack and the next run compares again. A marker written before this check, with no
`base`, is compared again on the next run, so a pull request that already had `CI passed` loses it
if its base turns out not to be current. A retarget compares again, as it decides green trust again.

A merged run leaves the same gap as project CI: a `pull_request` run is not repeated when the base
branch moves, so the merged result at merge time is not the one it tested either. The base is
therefore judged again on every run of a green pull request to `main` (`StaleBaseFinder`), by the
rules of the next section: the base commit the marker recorded must be one of the newest
`MAX_BEHIND_COMMITS` commits of `main` (`GET /repos/apache/airflow/commits?sha=main&per_page=100`,
as many pages as that takes), and not older than the merge commit of the rebase floor. `main` is linear, so a commit's
position in that list is how far behind it is. A base that fails either rule gets the same rebase
request as a base that was too old when the run turned green, naming the reason. The list and the
floor are read once per run, and only when a green pull request to `main` is reconciled; when they
cannot be read, the bases are not judged again on that run, and one note for the run goes to Slack. The judgement is not kept in the marker,
which keeps the base as compared, so on such a run a rebase request already in `CI passed` is kept,
with its reason, and a success is left as it is.

### Up-to-date project CI results

Project CI has the same gap without a bound: a green `pull_request` run keeps counting however far
`main` moves after it, and a re-run tests the same merge. A pull request approved long after its
last run can merge on a result that `main` has invalidated, for example by adding a static check
the pull request fails. After the other passes, the reconciler checks every open pull request that
is not a draft and has no `fork ci required` (`report_ci_up_to_date`), approved or not, so that the
status is there before an approval lets auto-merge go ahead. Pull requests with `fork ci required`
are judged by the same rules from the base their fork run tested (see "Tested base").

Once per run it computes a cutoff time (`find_rebase_cutoff`), the later of:

- when the commit `MAX_BEHIND_COMMITS - 1` behind the tip of `main` landed
  (`GET /repos/apache/airflow/commits?sha=main&per_page=1&page=300`);
- when the rebase floor merged: the newest pull request merged to `main` with the
  `must rebase` label (`LABEL_MUST_REBASE`), found by a search for
  `is:pr is:merged base:main label:"must rebase"`. A maintainer adds the label to a change that
  makes older green runs wrong to merge on, such as a new static check; most changes to the CI
  workflows or the hook configuration do not, and do not move the floor. Labelling needs triage
  rights, so a contributor cannot move it.

A `pull_request` run tests the merge with the tip of `main` at its start, so a run started before
the cutoff did not test the commit that set it. The commit behind is dated by its committer
date, the merge time for a pull request merged on GitHub, and the floor by its `mergedAt`. The result of a pull request is its latest project
CI `pull_request` run whose `CI passed` job ran on the head commit; runs cancelled or left to fork CI
report that job under another name and do not count, and neither does a run still in progress. For a
pull request to `main` whose result is green and started before the cutoff, `CI passed` gets a
commit status `failure` with "Author's turn: rebase onto main and push - <why>", linking the
contribution workflow's "When CI passed asks to rebase". The description names the kind of reason,
not a count, so it does not change as `main` moves. GitHub requires both the check run and the
commit status of a required name to pass, so the status blocks the merge without a new required
check. The status turns to the project CI success when no open pull request to `main` has the
head commit any more; a push gets a new head commit, which the status does not follow.

A commit status belongs to the commit, so pull requests sharing a head commit get one decision
(`decide_up_to_date_status`): a rebase request while one of them targets `main` with a stale
result. The result is judged by the earliest green run of the head commit, not the latest: runs of
a pull request to another branch on the same head commit, open or since closed, cannot be told
apart from those of the one to `main`, as a fork run does not list its pull requests. This asks for
a rebase rather than letting a stale result through, and a new run on the same head commit, for
example after a reopen, does not lift the request: the push it asks for does. A head commit whose checks could
not be read is left alone for all of its pull requests.

The search lists the head commit's checks and status. When the last commit it lists is not the
head (see `find_project_ci_run_url`), they are read from REST instead. The pass over
`use project ci` leaves a rebase request to this one. Writes are limited to
`MAX_UP_TO_DATE_PER_RUN` per run, and an error on one pull request is listed for Slack without
stopping the others. A draft that is made ready and approved within one monitor interval can still
merge before the check. Gated pull requests are not covered by this pass: their `CI passed` comes
from the fork run, and `StaleBaseFinder` judges the base it tested by the same rules on every run
("Tested base").

### Unknown failures and attention items go to Slack

The reconciler is defensive per pull request: an exception while processing one pull request
is caught, recorded and the loop continues. At the end of the run every recorded item that the
reconciler could not classify, plus every attention item, is turned into one Slack message
written to `slack-message.json` with `channel: internal-airflow-ci-cd`, and the workflow
posts it with `slackapi/slack-github-action` exactly as `ci-duration-monitor.yml` does. The
output `has-alerts=true` gates the posting step. Slack rejects a whole message with a section
over 3000 characters or more than 50 blocks, so items are split across sections, each item is
shortened to 500 characters, and sections past the 50th are replaced by a pointer to the run
log, which always lists every item in full.

Each item is posted once while it persists. The run records its items in a file
(`--reported-file`) that the workflow carries to the next run through the Actions cache, and the
message holds only the items the previous run did not report. The workflow keeps the new record
only once Slack accepted the message, so a failed post is retried by the next run. An item that
goes away and comes back is posted again; a lost cache entry re-posts everything once. The
message for a run that failed before writing its message is posted for the first of consecutive
failed runs only. A dry run saves nothing, so it never suppresses the next message. A targeted run
sees only its pull requests, so it adds the items it posts to the record and keeps the rest of the
record, the counts of consecutive runs included, until the next scheduled run replaces it. Targeted
runs mark a reported failure apart from scheduled runs, so the first of consecutive failed targeted
runs is posted, until a targeted run succeeds, however many pushes start one, and a failing targeted
run does not hide a failing scheduled run.

Attention items are expected outcomes that a maintainer should still see: a pull request
closed for gate tampering, and a pull request carrying both override labels. They are listed
in their own section of the message so they are not mistaken for reconciler failures.

Once a day the message also lists the pull requests that have waited on the maintainers' turn for
more than three days (`MAINTAINER_TURN_DIGEST_AFTER`): those whose state comment says
"Maintainers' turn", such as a green run ready for review or `needs project ci`. The wait starts
when the state comment's state began for the head commit, when the pull request was last marked
ready for review, or at the latest submitted review by a maintainer, whichever is latest, so a push,
marking it ready or a review starts it again. A maintainer's review is one by someone other than the
author with the author association the gate trusts (`TRUSTED_ASSOCIATIONS`: `OWNER`, `MEMBER` or
`COLLABORATOR`); a committer whose `apache` membership is private is reported as `CONTRIBUTOR`, so
their review does not count. While that review is newer than the author's last push, comment,
review or ready for review and is not an approval, the pull request waits for the author and is not
listed; a reply in a review thread is a review, so answering a comment counts. An approval still
starts the wait again, since a maintainer has the next step: merging, or adding `use project ci`.
A green run is listed only while its `CI passed` says success: one whose base is too old to merge
on has a pending `CI passed` asking the author to rebase. The longest waits come first, at most 25
of them, with a count of the rest. Only a scheduled run posts the digest, the first one at or after
08:00 UTC each day: the record carries the day of the last digest, and the workflow keeps it only
once Slack accepted the message, so a failed post is retried by the next run. A run that could not
read some pull requests leaves the digest to the next run as well; from 12:00 UTC
(`MAINTAINER_TURN_DIGEST_LATEST_HOUR`) it posts it anyway, with how many it could not read, so one
pull request that always fails does not hold it back. The digest is not left out as already
reported, as the other items are: it repeats every day while the pull requests wait. Beyond what the
run already reads, it reads the ready-for-review events in the timeline and the last 30 reviews of
each pull request (`TURN_REVIEWS_READ`), without their comments, since an author's replies can
outnumber the maintainer's review before them.

Unknown means any of:

- GraphQL or REST error that is not a rate limit or a GitHub server error, or one of those
  that outlasted its retries.
- A check suite for `Tests (AMD)`, in the fork or in `apache/airflow`, with a status or
  conclusion outside the modelled set.
- A workflow state outside `active` / `disabled_fork` / `disabled_manually` / `disabled_inactivity` / not found.
- A mutation that returned an error (label, comment, close, status).
- A head repository that no longer exists (after confirming via the REST API to rule out transient API errors).
- A state comment whose marker cannot be parsed.

Expected states never alert. The message lists the pull request numbers and the reason for
each, with a link to the workflow run, so a maintainer can act. An item or note about a failed
call names the exception and the first line of its message, shortened to 200 characters; a failed
`gh` call's arguments, which for GraphQL hold the whole query, are left out, and the run log has
the error in full. A failure that persists gives the same text on every run, so it is still posted
once. The run itself still ends
green unless the reconciler could not talk to GitHub at all.

### Budget

Per scheduled run, with ~700 gated pull requests: ~28 GraphQL calls for pass 2, ~14 for fork state,
~1 for pass 1, plus one REST call per pull request in `setup_required`, a few paginated REST
calls for the recent `pull_request` runs, one REST call per base branch for its workflow
files, a jobs call and a compare call only per long `ci-amd.yml` run of a gated pull request,
one changed-files listing and one pull request read per new head commit (and retarget) of every
gated pull request, shared with gate protection, one more of each per head commit that turns green
unless its status already records `green`, one or two compare calls per head commit that turns
green, plus one mutation per actual state change. Job statuses add a jobs call and a status call
per pull request with a fork run in progress or a completed run not yet reported, and up to two
status mutations per job, at most the run's share of `JOB_STATUSES_PER_HOUR`; see "Write budget".
Pull requests that pass 1 labelled and the search does not list yet add one GraphQL call per 25.
Pass 1 adds one REST call for the recently updated pull requests, and one GraphQL call per 25 of
them that the search does not list yet, usually none.
The up-to-date check adds one REST call and one GraphQL call per 100 labelled pull requests for
the cutoff, one GraphQL call per 50 open pull requests, and three REST calls per pull request whose head commit the search does not list. Well inside the `GITHUB_TOKEN` limits at a 5-minute cadence. The reconciler logs its call counts so
the budget stays observable.

Two cases list the changed files more often. A pull request whose fork state cannot be read gets
no new marker, so its files are listed again on every run until the fork can be read; a change to
CI-defining files is still labelled meanwhile. The first run after the `changes_ci` marker field
was introduced lists the files once for every gated pull request, and edits each state comment to
record the answer; likewise, the first run after `ci_files` was introduced lists them once for each
pull request in `needs_project_ci` for its CI-defining files.

A pull request push from a fork adds, in the dispatch job, one REST call listing the pull requests
of the head branch, and for each a GraphQL call reading its base branch's gate files and a REST
call reading its labels, plus one reading the `Tests (AMD)` run for a pilot's older pull request;
when one is gated, two REST calls listing the monitor's scheduled runs and its runs started by
`workflow_dispatch`, and a dispatch. The targeted
run then reads its pull requests by number (one GraphQL call), searches for the other open pull
requests with each of their head commits (one GraphQL call, and one more to read any it lists),
reads their fork state (one, plus one per re-read while it waits for the fork run), the workflow
state of a fork without a run, the recent `pull_request` runs for the tampering check (a few
paginated REST calls), one changed-files listing and one pull request read per new head commit,
shared by gate protection and the CI-defining files check, and writes only what changed.

## Monitor workflow

`.github/workflows/fork-ci-monitor.yml`:

- `on: schedule: cron '*/5 * * * *'` (`MONITOR_INTERVAL`), `workflow_dispatch` with a `dry-run`
  input and a `pull-requests` input (numbers separated by spaces), and `workflow_run` for
  `Tests (AMD)` with `types: [requested]`.
- Three jobs, each with its own `permissions` block and a justification comment; the workflow
  grants nothing by default.
- The `dispatch-for-gated-push` job runs only for the `workflow_run` event of a `pull_request` run
  whose head repository is a fork that still exists. See "Targeted runs" below. It gets `actions:
  write` (reading the `Tests (AMD)` run's creation time, listing the monitor's runs that have not
  started, and dispatching this workflow), `contents: read` (the gate files of each base branch) and
  `pull-requests: read`, and runs on the smallest RunsOn runner, like the other two jobs (see
  "Write budget").
- The `reconcile` job: `actions: write, contents: read, pull-requests: write, statuses: write`.
  Comments and labels on pull requests are covered by `pull-requests: write`; the commit status
  needs `statuses: write`; the gate tampering check lists runs and their jobs, and the
  reconciler deletes gated runs, which needs `actions: write` because every scope a
  `permissions` block leaves out is `none`.
- The `draft-state` job: `contents: write, pull-requests: write`. GitHub authorises the draft
  and undraft mutations (`convertPullRequestToDraft`, `markPullRequestReadyForReview`) against
  `contents: write` and refuses them with `contents: read` ("Resource not accessible by
  integration"). That scope also allows pushing to the repository, so the reconciler, which
  installs and runs Breeze and its dependencies, does not get it: it writes the draft changes
  as a job output (`--draft-changes-file`), and this job applies them with `gh` and `jq` only,
  without a checkout. On a release that undrafts, it also removes `fork ci required` after
  the undraft, so a failed undraft keeps the label and the next run retries it. Pull requests
  whose change failed are posted to Slack once while the same set keeps failing. It validates
  every entry before acting on it, runs even when only the reconciler's Slack post failed, and
  runs with an empty list too, so a failure set that cleared is recorded as cleared. For a targeted
  run it runs only when there are draft changes, posts only the failures the record does not hold,
  and leaves the record to the scheduled runs. It is
  skipped on a dry run. The draft state is advisory: the commit statuses
  keep a pull request from merging, so a failed draft change does not weaken the gate.
- In `apache/airflow` every job runs on the smallest RunsOn runner, and on `ubuntu-latest` with
  `USE_PUBLIC_RUNNERS=true` or in a fork (not `ubuntu-slim`: the breeze setup action frees disk
  space with `sudo` and `docker`). `draft-state` runs on demand rather than Spot: RunsOn re-runs a
  job a Spot interruption failed once the run ends, and that re-run would apply draft changes a
  newer run may have superseded. The reconcile job has `timeout-minutes: 20`, and the workflow
  `concurrency: fork-ci-monitor` with `cancel-in-progress: false` so runs never overlap (see
  "Targeted runs" for the run that waits). The dispatch job's run has a concurrency group of its
  own, as it writes nothing.
- Steps: restoring the reported items from the Actions cache into `$RUNNER_TEMP`, checkout
  `main` with `persist-credentials: false`, `./.github/actions/breeze`, `breeze ci fork-ci-reconcile` with `GH_TOKEN`,
  then the Slack post step guarded by `has-alerts` and skipped on a dry run, whose alerts
  describe changes it did not make, a second Slack step that reports the first of consecutive
  runs failing before they could write their message, and saving what Slack accepted to the
  cache. A targeted run saves the record with its new items added, and records whether its own
  failure was reported in a marker of its own (`FAILURE_MARKER`).
- `run-name` tells the kinds of runs apart in the list of runs, so that the timing of each kind can
  be read on its own: `Scheduled run`, `Full run started by hand`, `Targeted run for pull requests
  <numbers>`, `Dispatch job for a push from <fork>`, and `Skipped: not a push to a pull request
  from a fork` for a `Tests (AMD)` run that the dispatch job does not run for.
- Every `gh` call times out after 120 seconds, and a rate limit or a GitHub server error
  (HTTP 5xx, such as a GraphQL search ending in 504) is retried with backoff up to four
  attempts, without waiting after the last one. Creating a comment is not retried after a
  server error, because the comment may have been created anyway.

The workflow does not exit early when `enabled` is false, because both pilots rely on it.
With `enabled = false`, an empty `[pilot]` and no `use fork ci` labels, every pull request
classifies as `gate_disabled` or better, so the reconciler finds nothing to label and makes
no mutations. That makes it safe to merge before the AIP vote.

### Targeted runs

The monitor workflow runs in three ways:

- A **scheduled run**, from the cron, reconciles every gated pull request. A **full run** started by
  hand without `pull-requests` does the same, and counts as a scheduled run in this section.
- The **dispatch job** runs for each `Tests (AMD)` run of a push from a fork and starts a targeted
  run for the pull requests the gate leaves to fork CI. It writes nothing else.
- A **targeted run**, with the `pull-requests` input, reconciles only those pull requests.

A push to a pull request from a fork creates its `Tests (AMD)` run in `apache/airflow`, and GitHub
sends `workflow_run` with `requested` for it while the run still waits for approval. The dispatch
job then:

1. Checks out `fork_ci_gate.py` from `main`, and nothing of the pull request.
2. Lists the open pull requests of the run's head branch whose head is the run's commit (the
   listing that finds fork pull requests; `pull_requests` of a fork's run is empty). For each, one
   GraphQL call reads `.github/fork-ci-gate.toml` of its base branch and whether the base branch has
   `fork_ci_gate.py`, and the job decides as the pull request's gate job does: a base branch with
   neither file runs project CI (`base_without_gate`), one with only one of them fails the gate job,
   and otherwise the gate script decides with the base branch's configuration and the inputs the
   gate job uses, the `Tests (AMD)` run included. The script is `main`'s, which the reconciler
   decides with too, not the base branch's that the gate job runs: this job's token can start
   workflows, so it runs no code from other branches. The decision is the `project-ci` line the
   script writes to `GITHUB_OUTPUT`, which is what the gate job's outputs carry. The values from the
   event reach the script only through the environment, and the commit, run and pull request
   numbers are validated first. A pull request it cannot decide, because its base branch has only
   one gate file, or reading the gate files or running the script failed, gets a warning and is
   left to the scheduled runs; the job goes on with the next one.
3. Dispatches this workflow with the pull requests whose gate leaves them to fork CI
   (`project-ci=false`: `external`, `pilot`, `label_fork_ci`), and those of a targeted run that has
   not started, as the `pull-requests` input, unless a full run has not started yet (see below).

When listing the pull requests of the push or the monitor's runs fails, the job warns and leaves the
push to the scheduled runs, as it does for a pull request it cannot decide. A failed dispatch fails
the run instead: the push then lost its targeted run, and the failed runs in the list of runs count
those pushes.

The targeted run runs `breeze ci fork-ci-reconcile --pull-request <n>` for each and reuses
everything a scheduled run does for a pull request: discovery labels a newly gated one, using the
gate configuration of its base branch, and classification, the tampering and gate checks,
`apply_plan`, the deletion of gated runs, the draft-state job and the Slack post are the same. A
new contributor whose fork has `ci-amd.yml` disabled or missing gets the setup comment from this
run. A pull request it cannot read, or names twice, is handled as in a scheduled run: left for the
next run, and reconciled once.

The dispatch job lists only the pull requests of one head branch, while another gated pull request
to a different base with the same head commit makes both `needs_project_ci` whatever the fork
shows (see "Trusting a green fork run"). The targeted run therefore searches for the open pull
requests whose head is each of its head commits, from any branch: GitHub's listings of a commit's
pull requests leave out pull requests from forks, and a search for the commit lists them. It reads
those it finds and labels a newly gated one, but reconciles only its own; the scheduled runs
reconcile the others. When the search fails, it leaves its pull requests to the scheduled runs. A
pull request whose head moved to the commit moments before can be missing from the search, whose
index can lag; the next scheduled run then decides both.

What a targeted run cannot judge it leaves to the scheduled runs:

- **A fork run not listed yet.** A targeted run could read the fork before the fork lists its run of
  the same push, which would look like `awaiting_push`: draft the pull request and, after
  `setup_required`, ask to push again. When the fork's workflow is active but lists no run of the
  head commit, the run reads the fork again every 15 seconds for up to 30 seconds
  (`FORK_RUN_WAIT`), and then leaves the pull request alone. `setup_required` needs no wait. The
  fork run comes first: of 227 pushes to gated pull requests from 2026-10-31 to 2026-12-02, the fork
  created its run before the push's `Tests (AMD)` run in 226, 4 seconds before at the median, and 3
  seconds after it in the other. Between the creation of the `Tests (AMD)` run and a targeted
  run's read of the fork come two runner waits, the monitor's setup before its Reconcile step,
  and the dispatch job's own steps. Measured when these jobs ran on `ubuntu-latest`, that was at
  least 16 seconds: at least 1 second for each runner wait and 14 seconds for the setup (n=450
  each). The waits for a RunsOn runner are not measured. The wait therefore covers only a
  fork that lists its run late, which these numbers do not measure, and a fork that never runs the
  push, for which it holds the concurrency group for nothing.
- **A green fork run.** Whether it may count for `CI passed` depends on whether a pull request
  carrying `use project ci` has the same head commit, which only a scheduled run lists (see "The
  `CI passed` check"), so a targeted run writes nothing for that pull request.
- **A `CI passed` that project CI keeps**: `Project CI passed for this commit`,
  `Waiting for project CI (use project ci)`, or a request to rebase a project CI result (see
  "Up-to-date project CI results"). It is there for a pull request whose CI runs in
  `apache/airflow` and has the same head commit, which a targeted run does not read, and the
  scheduled runs' passes over those pull requests write it again over any fork CI status. A
  targeted run leaves it as it is and writes the rest.
- **Job statuses.** It gets no budget, so only scheduled runs spend it and only they are boundaries
  of it (see "Write budget").
- **The records** of a scheduled run's reported failure (see "Unknown failures and attention
  items go to Slack") and of failed draft changes (see "Monitor workflow"). A targeted run marks
  only its own reported failure, and adds the items it posts to the record of reported items.
- **Everything about other pull requests**: discovery of the rest, `CI run started` of pull
  requests whose CI runs in `apache/airflow`, the pass over those carrying `use project ci`, and
  the check that their project CI results tested a recent `main` (see "Up-to-date project CI
  results").

All runs that reconcile share the `fork-ci-monitor` group, so one writer works at a time and the
draft-state job of a run finishes before the next run reconciles. Concurrency groups set on jobs
instead would have let the next run reconcile while the previous run's draft-state job still waited
for a runner, which on 2026-12-02 ended 47 seconds (p50, up to 237, n=25) after its reconcile job.
GitHub keeps one running and one pending run in a group, and a new pending run cancels the older
one. A targeted run would therefore cancel a scheduled run that waits, so the dispatch job does not
dispatch while a scheduled run, or a full run started by hand, has not started: that run starts
after the push and reconciles every gated pull request. A targeted run that waits would be cancelled
by the next dispatch, as in a burst of pushes, so the dispatch job reads the pull requests of a
targeted run that has not started from its name (`Targeted run for pull requests <numbers>`) and
dispatches them together with its own. The run it starts replaces the cancelled one and reconciles
both pushes. A scheduled run created after a targeted run that waits cancels it too, and reconciles
its pull requests when it starts. Two races remain:

- The dispatch job lists the monitor's runs and then dispatches. A scheduled run created between the
  two waits in the group and is cancelled by the targeted run. The pushed pull requests are
  reconciled by the targeted run; the others wait for the next scheduled run, one cadence later.
- Two dispatch jobs that both list the monitor's runs before either dispatches each take over the
  same waiting targeted run, and the second dispatch cancels the run of the first. The pull requests
  of the first push wait for the next scheduled run that starts.

In the first race the other pull requests wait one cadence longer than they would without targeted
runs; in the second the pull requests wait for the next scheduled run that starts, as they would
without them. `queue: max` would keep every pending run instead, and run them in order. Every run
holds the group from its start to the end of its draft-state job, runner waits included: a
scheduled run 202 seconds at the median (n=300, 2026-11-29 to 2026-12-02). One targeted run per
gated push adds one such hold per push, and with every run kept a scheduled run waits behind all
the targeted runs queued before it, without a bound. Once every external pull request is gated,
that is up to one hold per `Tests (AMD)` run of a pull request from a fork: 198 on 2026-12-01 (UTC),
16 in its busiest hour, counted as the runs that
`GET /repos/apache/airflow/actions/workflows/ci-amd.yml/runs?event=pull_request&created=2026-12-01`
lists with a head repository other than `apache/airflow`. The dispatch job's run is not in the group: it would
otherwise wait in it, or cancel a scheduled run that waits, for every pull request push from a fork.

## `breeze ci audit`

Read-only by default; `--fix` applies the offered commands after confirmation. Each check
prints one row: status, finding, and the command that fixes it.

| # | Check | Passing condition | Offered fix |
|---|---|---|---|
| 1 | `gh` present and authenticated | `gh api user` succeeds, version at least `MIN_GH_VERSION` | install / `gh auth login` |
| 2 | Remote naming | a remote named `upstream` points at `apache/airflow` and `origin` does not | `git remote rename`/`add` per `contributing-docs/10_working_with_git.rst` |
| 3 | Fork exists | `origin` is a fork of `apache/airflow` owned by the authenticated user | `gh repo fork apache/airflow --remote=false` then add `origin`, unless check 2's fix already adds or repoints it |
| 4 | Who you are | classifies the user in the gate's order: pilot participant (`[pilot]`, which gates whatever the role), committer (public `apache` membership, `GET /orgs/apache/public_members/<login>`, since the gate cannot see private membership), collaborator (`.asf.yaml`), exempted (`[allowlist]`), external; an external user whose `apache` membership is private is told to make it public or ask for `[allowlist]`; when the membership call fails for any reason but a 404, the role is reported as not checked and checks 2, 3 and 5 stay informational | informational |
| 5 | Fork workflows | external or pilot participant: `ci-amd.yml` state on the fork is `active`, GitHub Actions is enabled in the fork and allows all actions (`GET /repos/<fork>/actions/permissions`, readable by the fork's owner), and GitHub has not paused GitHub Actions in the fork (see below); committer/collaborator/exempted: always OK, whatever the state | `gh workflow enable ci-amd.yml -R <fork>`; `gh api -X PUT repos/<fork>/actions/permissions -F enabled=true -f allowed_actions=all`; for a paused fork, the banner on its Actions page |
| 6 | Fork `main` freshness | fork `main` is not behind `upstream/main` by more than 200 commits (`MAX_FORK_MAIN_BEHIND`) | `gh repo sync <fork> --branch main` |
| 7 | Current branch | not `main`, has an upstream tracking `origin` | informational |
| 8 | Idle fork workflows | external or pilot participant: no workflow in `.github/workflows` of the checkout that only `schedule` or `workflow_run` starts (`workflow_dispatch` aside) is `active` in the fork | `gh workflow disable <file> -R <fork>` for each |
| 9 | Fork run | external or pilot participant on a branch that tracks `origin`, with its latest commit pushed: the fork has a `ci-amd.yml` `push` or `workflow_dispatch` run for that commit (`GET /repos/<fork>/actions/workflows/ci-amd.yml/runs?head_sha=<sha>`), the events fork CI counts; a run that could not start (`startup_failure`) fails like a missing one; a run that finished with anything else but `success` is informational, since it is a test result, not a setup problem | `git commit --allow-empty --only -m "Trigger CI"`, `git push`, offered only while check 5 passes |

The role is determined before checks 2 and 3, though printed as check 4. For a committer,
collaborator or exempted contributor, whose pull requests run project CI, checks 2 and 3 are
informational: working from an `apache/airflow` clone without a fork is fine for them, and
`--fix` only runs the fixes of failed checks. Check 5 passes for them whether the fork workflow
is enabled or not. The audit never suggests disabling it: a committer trying fork CI with the
`use fork ci` label needs it enabled, and a workflow disabled while a pull request waits for its
fork CI leaves that pull request stuck until the workflow is enabled again.

A workflow can be `active` while nothing in the fork runs. GitHub Actions can be disabled for the
whole fork: then a push starts no run. Or it can allow only the owner's actions or a selected list:
`ci-amd.yml` uses actions from other repositories, so its runs fail before any job starts. Only the
fork's owner can read these settings, which is why check 5 reads them and the reconciler cannot.

GitHub can also pause GitHub Actions in a fork on its own, to reduce wasted compute. The fork's
Actions page then shows a banner, and GitHub sends no email. The settings still read as enabled
and the workflow as `active`, so the reads above do not see it. Check 5 dispatches `ci-amd.yml`
to the ref `breeze-ci-audit..probe` instead. Git does not allow `..` in a ref name, so the ref
never exists and the dispatch never starts a run. GitHub answers "No ref found" when Actions
can run, and "Actions has been disabled" when it is paused. The settings API cannot undo the
pause, since it already reads as enabled; the banner on the fork's Actions page does. A push made
while the fork was paused starts no run, also after that, so push again.

Check 8 makes the pause less likely. Fork CI runs on push, so a workflow that only a schedule or
another workflow's run starts has nothing to do in a fork, and every run it starts there is
empty. The check reads the triggers from `.github/workflows` of the checkout and offers to disable
those workflows where they are still `active` in the fork. Committers, collaborators and
exempted contributors do not get check 8, and check 5 does not dispatch for them.

Check 9 catches what the others cannot see afterwards: a push made while the workflow or
GitHub Actions was off starts no run, and turning either back on does not start one for that
push, so the pull request waits for a run that never comes. It is the case the state comment
calls "push a new commit"; the check tells it apart from a commit that is not pushed yet,
a branch that is behind its `origin` branch and one that has diverged from it. It offers no
commands while check 5 fails, since a new push would start no run either. GitHub lists a run
a little after the push, so an audit run straight after a push can miss it; the finding says to
run it again in a minute. It
needs only `uv`, not an installed Breeze: `uv run --project dev/breeze --locked breeze ci audit`
from the root of the checkout runs it, and the setup comments say so. `uvx` from a git URL does
not work, since Breeze finds the Airflow sources only when it is installed in editable mode.

A failed API call is reported as "could not check" rather than as a finding: a failed fork
lookup is not "not a fork of apache/airflow", and a failed workflow lookup is not "missing".
A 404 is a finding: the fork does not exist, or the workflow is missing. An `upstream` remote
that points somewhere else gets `git remote set-url upstream`, since `git remote add` would
fail on the existing name.

The remote parsing that `breeze ci upgrade` had inline is factored into
`utils/git_remotes.py` and reused, so both commands agree on what a correct setup is. A remote
is recognised as a GitHub repository in every form git accepts (`http` or `https` with optional
credentials, `www.` or a port, scp-like ssh, `ssh://` with an optional port, any case of the
host, and an ssh host alias from `~/.ssh/config` such as `git@github-personal:apache/airflow.git`,
counted when the alias names `github` and has no dot, or is `github.com` with a `-` suffix such
as `github.com-work`, since any other dotted host such as a GitHub Enterprise server is a
different GitHub), and only when the repository is the whole path, so `apache/airflow-site` is never taken
for `apache/airflow`. A command the audit runs that is not installed, `gh` included, is reported
as a failed check rather than a crash.

## Documentation changes

- `contributing-docs/18_contribution_workflow.rst`: replace the single sentence "set up your
  fork and enable GitHub Actions" with the real steps and `breeze ci audit`, and describe how
  to join and leave the contributor pilot.
- `contributing-docs/05_pull_requests.rst`: rewrite "you can set up both for free on your
  fork" and the draft-conversion promise to describe the fork CI regime and the labels.
- `contributing-docs/03_contributors_quick_start.rst` and `03a_..._beginners.rst`: add the
  `upstream` remote when cloning and the audit step before the first push.
- `contributing-docs/10_working_with_git.rst`: cross-link from the naming conventions.
- `contributing-docs/25_maintainer_pr_triage.md`: the ownership split with the reconciler.
- `dev/breeze/doc/ci/05_workflows.md`: add the fork push run type.
- `dev/breeze/doc/08_ci_tasks.rst`: `breeze ci audit` and `breeze ci fork-ci-reconcile`.
- `dev/breeze/doc/ci/README.md`: index this document.

## Rollout and rollback

1. Merge with `enabled = false`. Fork push trigger, fork mode selective checks, `breeze ci
   audit` and the docs are useful immediately and harmless.
2. Committer pilot: committers label their own pull requests `use fork ci` and watch the
   gate, the fork run, the reconciler, the status and the comments behave end to end on real
   traffic.
3. Contributor pilot: volunteer external contributors add themselves to `[pilot]`. This is
   the first point where the setup instructions, the comments and the waiting time are
   tried by the people they are written for. The pilot is time-boxed and its results
   (time to green, setup problems, reconciler alerts) are reported on the dev list before the
   next step.
4. Populate `[allowlist]` for the organisations agreed on the list.
5. Set `enabled_since` to a switch-on instant after the expected merge and `enabled = true`,
   and empty `[pilot]`, in one pull request.
6. Watch `internal-airflow-ci-cd` and the reconciler's run summaries for the first days.
7. Rollback is `enabled = false` (and an empty `[pilot]` during the contributor pilot).
   Existing labels and drafts stay as they are; a maintainer sweep undrafts anything still
   drafted by the bot, or labels them `use project ci` and lets the reconciler release them.
   Switching on again must move `enabled_since` forward to the new switch-on instant;
   otherwise pull requests opened while the gate was off are gated retroactively.
8. The backlog reset, if ever adopted, is `enabled_since` moved back, staged over days by
   moving it in steps. Before each step, label `use project ci` on the pull requests it gates
   that change `.github/workflows/` and ran project CI in the last six hours: otherwise the
   tampering check closes them. Removing an allowlist entry needs the same care.

## Security considerations

- The gate job runs with `contents: read` and reads configuration from the base branch only.
- `[pilot]` can only take project CI away from a login, so a wrong or self-added entry costs
  that contributor project CI and nothing else.
- `pull_request` runs the workflow file from the pull request's merge commit, so a pull
  request can edit `ci-amd.yml` to remove the gate or add a workflow with a `pull_request`
  trigger. The gate job cannot prevent that; `pull_request_target` was deliberately not used
  to avoid running any logic with write permissions in reaction to an untrusted event. The
  cost is bounded instead: the reconciler closes such a pull request within one cadence (see
  "Gate tampering"), and a closed pull request no longer triggers `pull_request` runs, so
  one push buys at most one run. The change is also visible in review and covered by the
  existing workflow checks.
- The tampering check trusts nothing from the pull request's tree. Its inputs are the
  workflow runs and jobs GitHub recorded, the changed paths of each run's commit and the
  workflow files on the base branch.
- A fork run is never used for a head commit that changes what fork CI runs; see "Trusting a green
  fork run".
- Job statuses carry names from the contributor's workflow under their own `Fork CI job / <name>`
  prefix, so they cannot post the reconciler's own contexts or `CI passed`; see "Job statuses".
- Workflow runs of a gated pull request are approved without a maintainer only when it changes no
  CI-defining file, so a pull request that edits the gate away still waits for a maintainer before
  any run starts; see "Approving gated runs".
- The reconciler runs on `main` with `pull-requests: write` and never checks out or executes
  pull request content. Its inputs are API data; its comment templates are static.
- The monitor's `workflow_run` trigger reacts to a contributor's push, with `main`'s workflow and
  this repository's token, as `mark-workflow-runs-approved.yml` does. The dispatch job checks out
  only `main`'s gate script, reads the base branch's gate configuration as data, passes the event's
  values to the script through the environment, validates the commit, run and pull request
  numbers, and makes one write: dispatching the monitor with the numbers of gated pull requests,
  which the reconciler parses as integers again.
- Fork runs get the fork's `GITHUB_TOKEN` only. Nothing in project CI trusts a fork run's
  result beyond reading its public status.

## Known limitations

- A push to a gated pull request is reconciled by a targeted run, which starts once the push's
  `Tests (AMD)` run is created, waits for two runners, one for the dispatch job and one for the
  reconcile job, and waits behind a monitor run in progress: a scheduled run took 202 seconds from
  its creation to its end at the median (n=300, 2026-11-29 to 2026-12-02), its reconcile job 135
  seconds once it had a runner (n=25, 2026-12-02). The fork runs in another repository, so no event
  in `apache/airflow` reports its end. That, a pull request whose fork lists no run within 30
  seconds, one whose fork run is already green, one whose targeted run was cancelled (see
  "Targeted runs"), and changes that come from labels or the passing of time wait for the next
  scheduled run: one cadence (5 minutes) plus GitHub's delay of scheduled workflows, which on
  2026-11-23 created the monitor's scheduled runs 11.4 minutes apart on average and up to 33.5
  (124 runs). Every pull request push from a fork costs a short job on the smallest runner to check
  whether the gate leaves it to fork CI, and each gated one a targeted run.
- The workflows API lists workflows from the fork's default branch. A fork whose `main`
  predates `ci-amd.yml` reports it missing; the setup comment covers this with
  `gh repo sync`.
- A contributor whose GitHub account concurrency was raised by GitHub Support is not
  distinguished from anyone else; the AIP treats that as acceptable friction.
- `enabled_since` compares against pull request creation, so a pull request opened before the
  switch and pushed after keeps project CI. This is intentional.
- Gate tampering detection is after the fact: the first push that removes the gate gets one
  project CI run before the reconciler closes the pull request. A tampered run is only seen
  while it is in the 6-hour window, so a reconciler outage longer than that can miss one. A
  tampered run that does its work in under 5 minutes is not inspected; that buys little. It
  is also scoped to the
  gate: an edit to one of the workflows that already run for every pull request (CodeQL,
  dependency review, the newsfragment check) that makes it do more work is not distinguished
  from a legitimate fix to that workflow and is left to review.
- An external pull request that legitimately changes workflow files, was released with `use
  project ci` and then had that label removed is closed on the next run, because both
  signals hold. Keeping `use project ci` on such a pull request is the intended handling.
- A fork run merges with the target branch that breeze's default branch at the pushed commit names
  (`main`, or the release branch it was cut from), since a push does not know which pull request it
  is for. A pull request to another base branch gets no `CI passed` from fork CI ("Tested base") and
  needs project CI. A run whose conflict check cannot fetch the target branch, or find the merge base
  within 1,000 commits, tests the head commit as it is.
- Every job of a fork run fetches the target branch commit and the merge base (two depth-1 fetches,
  some seconds each) to build the merge, about 55 jobs for a full-matrix run.

## Testing

- `dev/breeze/tests/test_fork_ci_gate.py`: one parametrized case per eligibility rule,
  including `enabled_since` boundaries, the push-to-apache branch patterns, both override
  labels with `enabled` true and false, `[pilot]` with `enabled` true and false, at the
  join-instant boundary, with a differently-cased login and overridden by `use project ci`,
  and `schedule` in a fork versus in `apache/airflow`.
- `scripts/tests/`: the `check-fork-ci-gate-config` hook accepts a future `[pilot]` instant
  and `enabled_since`, rejects a past one, and leaves unchanged entries alone.
- `dev/breeze/tests/test_fork_ci_reconcile.py`: one parametrized case per row of the state
  table, plus the human-draft rule, the label escape hatch, the `use project ci` release,
  the conflicting-labels alert, the close clock reset (including a reopen after an inactivity
  close), a fork with a name other than `airflow`, marker round-trips, status
  desired-vs-current comparison, the unknown-failure collection, green trust (a change to
  CI-defining files is `needs_project_ci` whatever the fork does, keeps the status pending without
  drafting the pull request, is decided once per head commit and base from the marker, is confirmed
  by the status before a green run counts, and shares
  one file listing with gate protection), the tested base (`CI passed` only on a current base,
  the marker and comment naming the base, compared again for a new commit, a retarget or a marker
  without a base) and the gate tampering check: a tampered run on an earlier commit is caught
  after a clean push, each signal alone does not close, short runs and gate-only jobs do not count, an in-progress
  non-gate job, a removed, duplicated or long-running gate job and an injected workflow with a
  job that ran do, an added workflow whose jobs all skipped does not,
  runs before the last `use project ci` removal or the last reopen are ignored, an
  uncheckable 300-file change set is reported, `label_fork_ci` pull requests are exempt and
  `pilot` pull requests are checked. Discovery labels a pilot participant's
  new pull request with `enabled = false` and leaves their older ones alone. A targeted run touches
  only its pull requests and searches only for the other pull requests with their head commits,
  makes neither the pass over pull requests with `use project ci` nor the up-to-date check, counts a
  gated pull request of another branch to another base with the same head commit and leaves its
  pull requests when that search fails, leaves a `CI passed` that project CI keeps, reconciles one
  named twice once, labels a new one and posts its setup comment, does nothing for one the gate
  leaves to project CI, waits for a fork run, leaves one whose fork run is not listed after the
  wait or is green, reports a fork that
  becomes unreadable while it waits, leaves pull requests it cannot read, posts no job status, and
  adds the items it posts to the record of reported items and keeps the rest of it. GraphQL and
  REST are mocked with `autospec`; no network. The monitor workflow's own steps run with bash
  against a fake `gh` that answers a GET by its query fields: the dispatch job decides with the base
  branch's gate files and the outputs the gate script writes, does nothing for a push without an
  open pull request at its commit, does not dispatch while a full run has not started, whatever
  status in `NOT_STARTED_RUN_STATUSES` it has, takes over the pull requests of a targeted run that
  has not started, is not held by dispatch job runs, and warns on a failed listing but fails on a
  failed dispatch; the draft-state job of a targeted run posts only the failures the record does not
  hold; and a targeted run leaves the record of failed draft changes to the scheduled runs. A test
  also ties the `workflow_run` trigger to the name of `ci-amd.yml`.
- `dev/breeze/tests/test_selective_checks.py`: fork mode cases (changed files from compare,
  300-file fallback, committer build forced false, full-matrix not forced).
- `dev/breeze/tests/test_ci_audit.py`: each check with mocked `gh` and `git remote -v`
  output, and `--fix` command generation.
- The workflow YAML is exercised by the existing `check-ci-workflows-in-sync` hook, zizmor
  and the ASF allowlist check.
