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

# Override: release-verify-rc — SVN check, and optional contributor check of your own changes

## What this overrides

Adds two steps to the `release-verify-rc` skill for Airflow provider waves:

- **Step 1a, required:** the SVN check from
  [`README_RELEASE_PROVIDERS.md` § SVN check](../dev/README_RELEASE_PROVIDERS.md#svn-check).
  It is part of the PASS / FAIL verdict.
- **Steps A–D, optional:** check the changes you wrote yourself.

## Step 1a — SVN check against the vote (required)

Run it right after Step 1, on every providers wave, ad-hoc waves included.
Step 1 matches the staged files against globs. That cannot show that each
provider in the vote has its sdist and wheel. A provider missing from staging,
or staged under the wrong version, passes Steps 1–3. Only this check catches
that. An Airflow PMC verification without it is incomplete.

1. Write the PyPI RC links from the `[VOTE]` email into `files/packages.txt`,
   one per line, e.g.
   `https://pypi.org/project/apache-airflow-providers-amazon/9.40.0rc2/`.
   Take them from the email, not from the staging folder: the point is to
   compare the two. If providers were excluded later in the thread, drop them
   and say so in the report.
2. `breeze release-management check-release-files providers` needs the
   staging folder at `<svn-root>/providers/<YYYY-MM-DD>`. Step 1's `svn export`
   copy works if you export it to that path or symlink it there.

   For a wave staged in ATR (the vote email links
   `https://releases.apache.org/vote/airflow-providers/<YYYY-MM-DD>`), Step 1's
   copy is the ATR download instead, per
   [`README_RELEASE_PROVIDERS.md` § Getting the files from ATR](../dev/README_RELEASE_PROVIDERS.md#getting-the-files-from-atr).
   `/download/urls/airflow-providers/<YYYY-MM-DD>` lists one `<url> <filename>`
   line per file; download them one at a time with retries, because the
   download route answers HTTP 429 after about 120 quick requests. Then make
   `<svn-root>/providers/<YYYY-MM-DD>` a symlink to the download folder. The
   check works the same way on it: in the 2026-12-20 wave it printed
   `All expected files are present!` for the 273 files downloaded from ATR
   (91 artefacts, each with its `.asc` and `.sha512`).
3. Run, from the Airflow checkout:

   ```bash
   breeze release-management check-release-files providers \
     --release-date <YYYY-MM-DD> --packages-file files/packages.txt \
     --path-to-airflow-svn <svn-root>
   ```

4. `PASS` when it prints `All expected files are present!` and exits 0.
   `FAIL` when it exits 1. Report every file it lists as `MISSING`. It checks
   the source tarball, plus the sdist and wheel of every package in
   `packages.txt`, each with its `.asc` and `.sha512`.
5. It does not flag extras. List the staged sdists and wheels that match no
   package in `packages.txt` as `WARN` for the release manager to explain.
6. It also writes `Dockerfile.pmc`, which installs every RC from PyPI. Give the
   user the `docker build` / `docker run` commands it prints, for the
   installation check. Do not run them yourself.

Report Step 1a as its own row next to Step 1, with the command's output.
A `FAIL` here is final, like a Step 1 `FAIL`.

## Steps A–D — optional contributor check of your own changes

After (or instead of) the artefact checks, verify that every change the
person running the skill authored is in the release candidate, and let them test
those changes against the RC distributions running in Breeze. Run it when the user
asks to "check my changes in the RC", "test my changes in the providers release",
"tick my boxes", or similar. It is not part of the mechanical PASS / FAIL verdict
and never replaces it.

The same steps also run in **wave mode**, when the user asks to test the changes in the
testing issue that can run locally ("test the wave", "run local tests for the testing
issue"). Wave mode covers every PR in the issue, whoever wrote it, and keeps the ones
that are testable locally. Where a step differs in wave mode, it says so.

Everything below is read-only on GitHub except the two steps marked
**confirm first**, which follow the draft-then-confirm rule in
[`airflow-pr-draft-summary`](../.agents/skills/airflow-pr-draft-summary/SKILL.md).

## Step A — Find the wave and the user's entries

1. Find the testing issue: `gh issue list -R apache/airflow --search "Status of testing
   Providers in:title" --state all --limit 3`. The newest open one is the wave; the
   previous one is needed in step 3.
2. From the issue body, take the checkbox lines that **end** in `: @<handle>` — those
   are the user's PRs. Lines under `Linked issues:` that mention the user are issues
   they reported on someone else's PR, not their boxes.
3. List the user's merged PRs touching `providers/` since the previous wave
   (`gh pr list --author <handle> --state merged --search "merged:<prev>..<this>"`),
   ignoring `[v3-*-test]` backports — providers are released from `main`. Any PR not in
   the current issue must be either in the previous issue (already released) or in a
   provider of this wave that has no section in the issue — report the latter, since
   it has no box to tick.
4. **Wave mode:** take every checkbox line instead of the user's, and skip steps 2–3.
   Read each PR's non-test diff (`providers/*/src`) and keep the PRs whose changed
   behaviour can be exercised with local resources only: env-var connections, sqlite,
   local HTTP servers, the Breeze metadata DB, and mocks. Leave out PRs that need a
   cloud account or an external service, and cross-cutting PRs with no behaviour of
   their own, such as license headers or dependency bumps. Show the user the list
   of kept and left-out PRs before writing tests.

## Step B — Verify each change is in the RC

The wave's RC tags are `providers-<name>/<version>rcN` created on the preparation
date. For every (PR, provider) pair confirm all three, and report any gap:

- the PR's squash commit on `upstream/main` is an ancestor of the RC tag
  (`git merge-base --is-ancestor`);
- `providers/<path>/docs/changelog.rst` at the tag mentions `#<PR>`;
- the RC **wheel from PyPI** contains the changed code — download it with
  `pip download --no-deps` and look for a distinctive added line inside the wheel
  (`zipfile`). Docs-only and test-only PRs have nothing in the wheel; say so.

Git refuses shell loops that call `git` in some agent sandboxes; a small Python
script calling `git` via `subprocess` works.

## Step C — Install the whole wave from files

1. Make sure `dist/` of the **checkout Breeze will run from** is empty, then download
   every RC distribution of the wave plus the latest released `apache-airflow` and
   `apache-airflow-core` into it (`pip download --no-deps --only-binary=:all: --dest
   dist -r <requirements>`).
2. Write one verification Dag to `files/dags/` (gitignored; Breeze's Dags folder),
   with one task per changed behaviour. Each task exercises the changed code path
   through the RC distribution, replaces external services with `unittest.mock`
   (no real credentials), prints what it checked, and raises on the old behaviour.
   Skip — do not fail — a task whose optional extra is not installed. Run `ruff format`
   and `ruff check` on it.
3. Hand the user the command to run **from that same checkout** — `breeze start-airflow`
   needs Docker and an interactive terminal, so the agent does not run it:

   ```bash
   breeze start-airflow --mount-sources remove --use-distributions-from-dist \
     --use-airflow-version wheel --python 3.11 --backend postgres --load-default-connections
   ```

4. Show the user a table of the tasks and what each log should contain, plus any
   change they can additionally check by hand in the UI.

### Non-interactive alternative: one script in `breeze shell`

Instead of the Dag and `start-airflow`, the checks can be one Python script that the
user runs non-interactively. It fits wave mode well, since there are many small checks:

1. Download only the RC wheels the checks need into `dist/`, verifying each against the
   sha256 PyPI lists for it.
2. Write `files/<wave>/run_tests.py` (the repo's `files/` is mounted at `/files`), with
   one function per PR. Each function asserts the new behaviour and returns a short
   description of what it checked. The script prints the installed versions, then one
   `PASS`/`FAIL` line per PR, and exits non-zero on any failure.
3. Hand the user one command that writes a log the agent can read:

   ```bash
   breeze shell --python 3.14 --use-airflow-version <latest airflow> \
     --use-distributions-from-dist --distribution-format wheel --mount-sources remove \
     --skip-image-upgrade-check --answer yes \
     "pip install -q <extra RC or helper packages>; airflow db migrate; \
      python /files/<wave>/run_tests.py" > files/<wave>/run.log 2>&1
   ```

   Use a `--python` that already has a local CI image; building one is slow.

4. Read the log. A `FAIL` from the check itself, rather than from the RC, gets fixed and
   re-run. Report only a `FAIL` that the changed code causes.

Lessons from writing such checks:

- Airflow 3 loggers are structlog loggers with no `addHandler`/`setLevel`. Capture log
  events with `structlog.testing.capture_logs()`.
- Define connections as JSON env vars (`AIRFLOW_CONN_<ID>='{"conn_type": ...}'`). A
  sqlite connection takes the database path in `host`.
- FAB security-manager checks need `get_application_builder()` and, for logins, which
  rotate the session, `appbuilder.app.test_request_context()`. Auth managers other
  than the default need `AIRFLOW__CORE__AUTH_MANAGER` and `airflow fab-db migrate`.
- `PythonVirtualenvOperator` accepts only `def` functions, not lambdas.

### Agent sandbox pitfalls

- Magpie's container gateway refuses `breeze shell`/`start-airflow`. Breeze's
  `base.yml` adds the `SYS_PTRACE` capability, and the gateway also hides Docker
  volumes without its project label (such as an `airflow-pycache-volume` made outside
  the sandbox). The agent then writes the command into a script that sets
  `DOCKER_HOST=unix://$HOME/.docker/run/docker.sock` and writes to a log, and asks the
  user to run it with `!`.
- The sandbox's network proxy can cut large PyPI responses short (`IncompleteRead`).
  Retry. If a project's index stays too large, let `pip install` inside the
  container fetch that package instead.

Known pitfalls: `No airflow package found` means `dist/` of the checkout Breeze runs
from is empty (e.g. it was started from the main checkout instead of a worktree) or
`DISTRIBUTION_FORMAT` is set to `sdist`. A Docker build failing with
`error getting credentials … "pass": executable file not found` is the user's
`credsStore` helper, not Airflow — point it out and let the user fix it.

## Step D — Report back (confirm first)

Once the user says the Dag passed:

1. **Tick the boxes (confirm first).** Re-fetch the issue body immediately before
   editing, change only `[ ]` → `[x]` on lines ending in `: @<handle>` for PRs verified
   in step B, and abort if the number of matched lines differs from what was reported.
   Ticking your own boxes comes first: each author is asked to test their own change.
   In wave mode, the user may also tick the boxes of other people's PRs whose check
   passed, and the line of an issue such a PR fixes when the issue has its own entry.
   The comment from the next step then says who tested them and how, so nobody reads
   such a tick as the author's own confirmation. Ticks that others made stay as they
   are.
2. **Draft the testing-issue comment (confirm first)** listing what was tested per
   provider, including changes that are in the wave but missing from the issue. The
   issue collects comments from many contributors, so keep it to one visible line:
   - A one-sentence verdict, e.g. `Tested my changes against the RC distributions in
     Breeze. Every check passed. ✅`
   - Everything else inside one `<details><summary>Testing details (setup, results per
     PR, test Dag source)</summary>` block. Leave a blank line after `</summary>` and
     before `</details>` so the Markdown inside renders. Put these in the block, in order:
     - `### Setup`: where the distributions came from and what was verified about
       them, the Airflow version, the exact `breeze start-airflow` command, and how the
       test Dag works.
     - `### Results`: one bold heading per PR (`**#NNNNN <provider> <version>rcN:
       <title>**`, one bullet per provider for a PR that touches several), saying
       what was exercised and what was asserted. Use a table when several variants
       are checked. Quote task-log lines only from logs the user supplied — never
       invent log output. Mark a tested provider that is excluded from the wave as
       such, and leave its box unticked.
     - The test Dag source in a nested `<details><summary>Test Dag source</summary>`
       block.
   - Below the block, the `Drafted-by:` footer.
3. When the user drafts their `[VOTE]` reply, mention that they used this check to
   test all their changes in the candidate. In wave mode, the reply lists the PRs
   tested and links the testing issue.
4. Offer cleanup: delete the downloaded wheels and the verification Dag, and suggest
   `breeze down`.

## Why

Contributors are asked to test their changes in every providers wave, but finding the
right distributions, installing them all together, and building a quick reproduction
for each change is tedious enough that it is often skipped. The agent can do the
mechanical part — inclusion checks, download, test Dag — so the human spends their time
on actually looking at the behaviour.
