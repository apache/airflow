---
name: airflow-sync-ci-to-release-branch
description: >
  Bring the CI and dev-tooling changes merged to `main` onto an Airflow release
  branch (`vX-Y-test`) in one pull request, as cherry-picked commits in the order
  they merged, which a committer then fast-forwards the branch to. Replaces
  per-PR backports of CI/dev changes. Use when asked to "sync CI/dev changes to
  v3-4-test", "backport the dev changes", before a release manager prepares a
  patch release, when a CI/dev change is a must-have on the release branch, or
  as the periodic sync.
license: Apache-2.0
---

<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# airflow-sync-ci-to-release-branch

CI and dev-tooling changes are not backported to `vX-Y-test` one PR at a time.
They build on each other, so a single backport often conflicts because an
earlier change never reached the branch, and the backport PRs pile up as
failed or draft PRs, each with its own CI run. Instead, this skill brings all
of them over in one PR, and the branch is fast-forwarded to it. The process is
described for humans in
[`dev/README_RELEASE_AIRFLOW.md`](../../../dev/README_RELEASE_AIRFLOW.md#syncing-ci-and-dev-tooling-changes-to-vx-y-test).

## When to run it

- **Periodically**, so the branch's CI does not drift far from `main`'s.
- **When a CI/dev change is a must-have** on the branch: its CI is broken, a
  security or hardening change, or a workflow the release needs.
- **Always before the release manager prepares a release** from the branch,
  before the "upgrade important CI environment" step of the RC.

Do not run it for a branch that is still being fast-forwarded to `main` for
beta releases: it already gets everything from `main`.

## Inputs

- The target branch, for example `v3-4-test`. Ask if it is not given.
- A checkout with `upstream` pointing at `apache/airflow` (see
  [Publish Airflow changes](../airflow-publish-changes/SKILL.md) for the
  remote conventions). Fetch `upstream/main` and `upstream/<branch>` first.

## 1. Find the candidates

CI/dev paths are the ones that used to get the `backport-to-vX-Y-test` label
automatically: `scripts/`, `dev/`, `.github/`, `Dockerfile.ci`,
`yamllint-config.yml`, `.dockerignore`, `.hadolint.yaml`,
`.pre-commit-config.yaml` and `.rat-excludes`.

1. List the commits on `upstream/main` since the branch was cut
   (`git merge-base upstream/main upstream/<branch>`) that touch those paths,
   oldest first (`git log --reverse --format='%H %s' <base>..upstream/main -- <paths>`).
2. Drop the ones already on the branch. A commit is there when the branch has
   a commit with the same PR number anywhere in its subject (`(#NNNNN)`; a
   backport's subject ends with the backport PR's number, as in
   `(#77798) (#79303)`) or a `(cherry picked from commit <sha>)` trailer whose
   SHA is a prefix of the commit's (some trailers have short SHAs). Earlier syncs and
   the branch's own dependency upgrades often carry the change already: check
   the content too, not only the number.
3. Also list the open `[<branch>]` backport PRs of CI/dev changes
   (`gh pr list --repo apache/airflow --base <branch> --state open`). The sync
   replaces them.

## 2. Decide what goes in

Show the user the list, grouped, before picking anything:

- **Include**: changes to CI, workflows, breeze, prek hooks, scripts and dev
  docs that apply to the branch.
- **Leave out, with the reason**:
  - changes to workflows or tools that only run from `main` (for example the
    provider registry, or jobs gated to `main`);
  - dependency bumps the branch already has, or has newer;
  - changes that depend on product code or features only on `main`;
  - changes that touch product code as well (providers, `airflow-core`,
    `task-sdk`, `airflow-ctl`) - those are backported on their own, if at all.
    Nothing labels them for backport automatically any more, so list for the
    user the ones with neither a `backport-to-<branch>` label nor a backport
    PR: a fix among them misses the branch unless someone adds the label;
  - generated files that need a real run to produce (for example skill-eval
    hashes).
- **Prerequisites**: when a candidate conflicts because it builds on an
  earlier change that is not on the branch (often one that was never labelled
  for backport), add that earlier change before it, even if it is older than
  the last sync.

Wait for the user's go-ahead on the list.

## 3. Build the branch

1. Create a branch from the tip of `upstream/<branch>`, for example
   `sync-ci-dev-<branch>`.
2. `git cherry-pick -x <sha>` each change, in the order it merged to `main`.
   Keep one commit per PR, with the original author and the
   `cherry picked from commit` trailer, so each change stays traceable to its
   PR. Prefix the subject with `[<branch>]` and a space.
3. On a conflict, look for a missing prerequisite first. Otherwise resolve it
   minimally, keep the branch's version where the change does not apply, and
   say in the commit message how the conflict was resolved.
4. Generated files that conflict on almost every breeze change (the command
   image hashes in `dev/breeze/doc/images/output_*.txt`): take either side
   during the picks, and regenerate them once at the end with
   `breeze setup regenerate-command-images --force`, in a separate commit.
   Without `--force` only the `.txt` hashes are compared, so an SVG taken
   from the other side than its hash stays stale and passes the hook.
5. Add any fix the branch needs for the changes to work there (a skipped
   job, an exemption `main` added in a change left out) as separate commits
   whose messages say why.

## 4. Check it

Run, against the target branch:

- `prek run --from-ref upstream/<branch> --stage pre-commit`
- the breeze tests: `uv run --project dev/breeze pytest dev/breeze/tests`
- the scripts tests: `uv run --project scripts pytest scripts/tests/`

Compare any failure with the same command on the branch itself: report
failures that the branch already has as such, and fix the ones the sync adds.
Look for values that must still be valid when the PR merges, such as dates
that must be in the future.

## 5. Open the PR

Follow [Publish Airflow changes](../airflow-publish-changes/SKILL.md) and
[Draft Airflow contribution text](../airflow-pr-draft-summary/SKILL.md), and
show the user the PR text before creating it. Title:
`[<branch>] Sync CI and dev tooling changes from main`. The body lists:

- that it must be merged by **fast-forwarding** `<branch>` to the PR head,
  not by squashing, so every change keeps its own commit;
- the prerequisites and extra commits added, and why;
- what was left out, grouped by reason;
- the open backport PRs it replaces.

Once the PR is open, end the subjects of the commits that have no PR number
of their own (the regeneration and the fixes) with the sync PR's number,
`(#<N>)`, and force-push: `dev/airflow-github changelog` lists a commit
without a PR number under "Uncategorized", even when it touches only CI.

Keep the PR head directly on top of `<branch>`. If `<branch>` moves before
the merge, rebase onto it and force-push - only after the user approves the
force-push.

## 6. Merge and clean up

When the CI is green for the PR head, a committer fast-forwards the branch to
it (GitHub has no fast-forward merge button):

```bash
git fetch upstream <branch> pull/<N>/head
git merge-base --is-ancestor upstream/<branch> <pr-head-sha>
git push upstream <pr-head-sha>:refs/heads/<branch>
```

After a rebase, wait for a green CI run of the new head before the push:
`--is-ancestor` checks the order of the commits, not the CI, and a
committer's push is not held by the required checks.

GitHub marks the PR merged. Then, with the user's approval of the comment
text, close the backport PRs the sync replaced, pointing to the sync PR.
