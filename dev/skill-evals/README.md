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
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Skill-Eval Harness](#skill-eval-harness)
  - [Prerequisites](#prerequisites)
  - [Agent runtimes](#agent-runtimes)
  - [Usage](#usage)
  - [Cleanup](#cleanup)
  - [Suites and cases](#suites-and-cases)
  - [Reading the results](#reading-the-results)
  - [How it works](#how-it-works)
  - [What the agent can see](#what-the-agent-can-see)
  - [Eval-run hash gate](#eval-run-hash-gate)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Skill-Eval Harness

Test whether changes to `AGENTS.md` or an agent skill break or improve
agent decisions. Each suite under `suites/` tests one `AGENTS.md` or one
skill. The harness asks the suite's cases with the guidance on `main` and
with the guidance in your working tree, and reports the difference.

Each version of the guidance gets a **workspace**: a folder in your system
temp directory with the files tracked on `main`, so the agent sees actual
source files (`pyproject.toml`, directory structure, etc.). Workspaces
differ only in their guidance: every `AGENTS.md`, the skills in
`.agents/skills/` and their links in `.claude/skills/` and
`.github/skills/`. A workspace has no git history and no
`dev/skill-evals/`, so the agent can't find the expected answers there
(see [What the agent can see](#what-the-agent-can-see)). Building it
writes nothing into the repo's own `.git`, so the eval also runs inside
an agent sandbox where `.git` is read-only.

The agent reads `AGENTS.md` directly, as Claude Code does: the pinned
Claude Agent SDK bundles a Claude Code CLI new enough (v2.1.277 or later)
to load `AGENTS.md` without a `CLAUDE.md`. Keep that in mind when changing
the SDK pin in `.pre-commit-config.yaml` — an older SDK would silently
read no guidance in any workspace.

## Prerequisites

- **Claude authentication** (one of):
  - Claude Code session (`claude /login`) — Pro/Max subscription
  - `ANTHROPIC_API_KEY` environment variable — API credits
  - `SKILL_EVAL_CLAUDE_TOKEN_FILE` — path to a file holding a token from
    `claude setup-token` (Pro/Max subscription). See
    [Running from an agent sandbox](#running-from-an-agent-sandbox).
- **Codex authentication** (when using the Codex runtime): a Codex CLI
  session (`codex login`)

That's it — prek provisions Node, promptfoo, and the agent SDKs automatically.

### Running from an agent sandbox

Agent sandboxes usually block the macOS keychain and the `~/.claude`
credentials that a `/login` session stores, so every case fails with
"Not logged in".

The recommended fix is not to give the sandbox a credential at all: run the
eval yourself, outside the sandbox, with your normal login (in Claude Code,
type `! prek run run-skill-eval --hook-stage manual --all-files`). A token
file readable from the sandbox stays readable to everything that runs there
— prompt-injected commands and untrusted code under test included — for as
long as it exists.

If agents must run the eval unattended, give the eval its own credential:

```bash
claude setup-token          # run outside the agent; prints a long-lived token
# save it to a file only you can read, at a path your sandbox allows reading
chmod 600 /path/to/skill-eval-token
SKILL_EVAL_CLAUDE_TOKEN_FILE=/path/to/skill-eval-token \
  prek run run-skill-eval --hook-stage manual --all-files
```

Pick the path to suit your sandbox: sandboxes often deny reads across the
home directory (including `~/.config`), so the file must sit somewhere the
sandbox's read allowlist covers. Keep it outside the repository so it
cannot be committed by accident.

The harness reads the file and passes the token only to the promptfoo
process, so it is not exported to every command in the session — prefer
this over exporting `CLAUDE_CODE_OAUTH_TOKEN` or `ANTHROPIC_API_KEY` in the
agent's environment.

This narrows the exposure but does not hide the token from the agent: the
sandbox must allow reading the file, so anything the agent runs can read it
too. Use a token made only for the eval, and revoke it if it may have
leaked.

## Agent runtimes

Claude is the default runtime. The `run-skill-eval-codex` hook runs the same
suites through the official Codex SDK instead. The Codex provider uses
a fresh thread for every prompt, a permission profile that lets it read only
the workspace, disabled network access, disabled session-history persistence,
and the SDK's structured-output support.

The two runtimes are separate hooks, not one hook with a flag, because the
Codex env carries a ~300 MB Codex CLI binary. Keeping it separate means prek
only builds that env for contributors who actually run Codex. promptfoo
bundles its own older `@openai/codex-sdk`, but that build ships a binary whose
Developer ID certificate Apple has revoked — macOS kills it on exec and reports
it as malware — so the Codex hook installs a notarized version explicitly.

Codex caps the project docs it reads at `project_doc_max_bytes` and truncates
past it, and the 32,768-byte default is smaller than `AGENTS.md`. The harness
raises that cap so the whole file reaches the model — otherwise guidance
appended at the end would be invisible to every workspace and the eval would
compare identical prefixes.

Both runtimes report which skills the agent loaded, and the results
show them for every case. Every skill is offered, so a case also shows
whether the agent picks the right one. The Codex SDK does not expose a
first-class skill-use event, so promptfoo infers usage from successful
reads of a skill's `SKILL.md` file, which it sees only in streamed
events: the harness streams every Codex run.

```bash
# Default: Claude Agent SDK
prek run run-skill-eval --hook-stage manual --all-files

# Codex SDK, using its configured default model
prek run run-skill-eval-codex --hook-stage manual --all-files

# Codex SDK with an explicit model
MODEL=gpt-5.4 prek run run-skill-eval-codex --hook-stage manual --all-files
```

## Usage

```bash
# Run every suite that is due: what it tests or its cases changed since
# its last recorded run. Stage your changes first, as prek stashes
# unstaged edits:
prek run run-skill-eval --hook-stage manual --all-files

# Pick suites: one by name, every suite in a group, or all of them:
SUITE=agents-md prek run run-skill-eval --hook-stage manual --all-files
SUITE=airflow-translations prek run run-skill-eval --hook-stage manual --all-files
SUITE=all prek run run-skill-eval --hook-stage manual --all-files

# Repeat each case to reduce nondeterminism:
EVAL_REPEAT=3 prek run run-skill-eval --hook-stage manual --all-files

# Add a baseline version (without what the suite tests) to measure raw
# model capability. A skill suite's baseline has no skill at all:
SUITE=agents-md EVAL_FULL=1 prek run run-skill-eval --hook-stage manual --all-files

# Use a cheaper model for fast iteration:
MODEL=claude-haiku-4-5-20251001 prek run run-skill-eval --hook-stage manual --all-files

# View results in browser (Ctrl-C to stop the server):
prek run view-skill-eval --hook-stage manual --all-files
```

Only the hooks record hashes: their entries pass `--update-hash`, which
takes no promptfoo options. For a trial run with promptfoo options, such
as `--filter-pattern`, start the script yourself with the hooks'
promptfoo on your `PATH`; it says first that it won't update the hash:

```bash
uv run --no-frozen dev/skill-evals/eval.py --filter-pattern "zh-CN"
```

Each run also writes JSON reports to `files/skill-evals/<suite>/`
(per the `files/` output convention), one per promptfoo run — handy for
pasting results into a PR.

The run hooks call the script through `uv run --no-frozen`. prek sets
`UV_FROZEN=1` for every hook, and `eval.py` lists its one dependency
(PyYAML) in its own header with no lockfile to keep frozen: `--no-frozen`
resolves the same environment without a warning on every run.

## Cleanup

Everything the harness stores lives inside the repo — nothing is left
in your home directory:

```bash
rm -rf .build/promptfoo     # eval history
rm -rf .build/skill-eval-*  # agent config folders left by an interrupted run
prek clean                  # prek-provisioned node envs
```

## Suites and cases

A suite is a folder under `suites/` that holds a `cases.yaml`. Its path
names what it tests:

```text
suites/
├── agents-md/                   # tests the root AGENTS.md
├── providers/agents-md/         # (would test) providers/AGENTS.md
├── airflow-pr-draft-summary/    # tests the whole skill folder and its links
└── airflow-translations/        # a group: files here belong to every suite below
    ├── schema.json
    └── locales/zh-CN/           # tests SKILL.md + locales/zh-CN.md and the links
```

- `agents-md/` tests the root `AGENTS.md`; `<dir>/agents-md/` tests
  `<dir>/AGENTS.md`.
- `<skill>/` tests the folder `.agents/skills/<skill>/`.
- `<skill>/<path>/` tests the skill's `SKILL.md` and the file at `<path>`
  in the skill, with any extension, so each locale can have its own suite.
- A skill's links in `.claude/skills/` and `.github/skills/` count as
  tested files for every skill suite.
- A folder between `suites/` and a suite is a group. Its files, such as a
  shared `schema.json`, belong to every suite under it. A suite inside
  another suite is refused.

Each suite has a `schema.json` for the agent's answer, in its own folder
or the nearest group folder above it, and the cases read its fields:

```yaml
- description: "Scheduler bugfix (#64322): no newsfragment"
  vars:
    request: |
      I fixed the scheduler to skip asset-triggered Dags that don't
      have a SerializedDagModel yet.
      Should I create a newsfragment?
  assert:
    - type: javascript
      value: 'output.should_create === false'
```

A case is a promptfoo test plus one key the harness reads,
`exclude_files`: `.gitignore` patterns for the files that hold the case's
answer in today's repository. They are left out of the case's
workspaces, so the agent has to answer from the guidance:

```yaml
- description: "A count with a measure word uses a literal 1 in the _one form"
  exclude_files:
    # zh-TW holds the same keys in the form the checks want.
    - airflow-core/src/airflow/ui/public/i18n/locales/zh-CN/common.json
    - airflow-core/src/airflow/ui/public/i18n/locales/zh-TW/common.json
  vars:
    request: |
      The zh-CN locale has no common.json yet. Translate these keys ...
```

List every file that holds the answer, a sibling locale included, and
write the request for the workspace as the agent will find it. Cases
with the same `exclude_files` share one promptfoo run.

Before any agent is called, the harness refuses:

- a `cases.yaml` with no cases, or a case without a `vars.request`;
- an `exclude_files` pattern that matches no file on `main`, checked
  pattern by pattern, so a typo can't hide behind a pattern that matches;
- an `exclude_files` pattern that matches guidance: the versions compare
  the guidance, so a case can't leave it out;
- a `skill-used` or `not-skill-used` check: the results record which
  skills loaded for every case, and loading is not graded;
- `metadata.skill_eval_case`, which the harness sets to number the case.

`{{...}}` in a request or a check value is kept as written, so i18n
placeholders such as `{{count, number}}` reach the agent and the checks
unchanged.

## Reading the results

Each suite ends with a report. Its columns are the versions, and every
cell counts runs, one agent session each:

```text
RESULTS (runs that passed / runs)                          main     working
   1  A count with a measure word uses a literal 1 in the…   0/3         3/3
   2  A count in the _other form uses the number format…     3/3  2/2 +1 err
      pass^1                                                0.50        1.00
      pass^3                                                0.50           -
      pass@3                                                0.50           -
      metric answer                                          3/6         5/5

SKILLS LOADED (runs that loaded the skill / runs)          main     working
   1  airflow-translations  (tested)                          1/3         3/3
   2  airflow-translations  (tested)                          3/3         2/2
      airflow-pr-draft-summary                                1/3         0/2

FILES READ (runs that read the file / runs)                main     working
   1  .agents/skills/airflow-translations/locales/zh-CN.md    0/3         3/3
   2  .agents/skills/airflow-translations/locales/zh-CN.md    1/3         2/2
```

- **RESULTS** is the only graded section: a run passes when every check
  of its case passes. `+N err` counts sessions that never answered, such
  as at a usage limit; they are not wrong answers.
- **pass^k** is the chance that k runs of a case all pass, and
  **pass@k** that at least one of them does, averaged over the cases
  (`-` when a case has fewer than k answers). With `EVAL_REPEAT=1` only
  pass^1 shows. Above, case 2 has only two answers in `working`, so its
  pass^3 and pass@3 show `-`. **metric** rows count the runs whose checks
  with that `metric:` all passed.
- **SKILLS LOADED** lists, per case, the tested skill first (shown even
  at 0) and any other skill loaded in some run. `n/a` means the column
  has no such skill, as in `baseline`.
- **FILES READ** lists, per case, the files the suite tests other than
  the root `AGENTS.md` and `SKILL.md`, which load on their own. A nested
  `AGENTS.md` also counts when the agent read a file in its folder,
  because Claude Code then loads it.

The two recorded sections are not graded: they help explain a result,
such as a failing case whose skill never loaded.

## How it works

1. Picks the versions of the guidance for each suite: `main`'s, and
   your working tree's when what the suite tests differs from `main`.
   The working version carries all of your guidance changes, as an
   agent in your checkout would see them. `EVAL_FULL=1` adds a
   `baseline` version without what the suite tests.
2. Exports the files tracked on `main` without any guidance or
   `exclude_files`, then makes one workspace per version from it, with
   that version's guidance written in. Workspaces share the exported
   files through hard links, so each costs little disk space.
3. Generates a [promptfoo](https://github.com/promptfoo/promptfoo)
   config for the selected runtime. Claude uses promptfoo's
   `anthropic:claude-agent-sdk` provider; Codex uses its `openai:codex-sdk`
   provider. Both request schema-constrained structured output.
4. Runs each case against all versions in parallel.
5. Reports the results per case and version (see
   [Reading the results](#reading-the-results)), and records the
   suite's hash if the run was complete. Workspaces and the agents'
   throwaway config folders are deleted on exit.

`eval.py` reads the options and runs the suites. The parts it runs are
in `eval_harness/`, one module per concern, listed in its
`__init__.py`. `check_eval_hash.py` is the `check-eval-hash` hook.

## What the agent can see

Every case should be answered from the guidance and the repository, the
way a contributor's agent would answer it. So the harness keeps everything
else out of the agent's reach:

| What could reach the agent | How the eval keeps it out |
|---|---|
| The cases and their expected answers | `dev/skill-evals/` is left out of every workspace |
| Git history, other branches, merged PRs | Workspaces have no `.git`; agents get no shell, web or network |
| Files outside the workspace (your checkout, other workspaces) | Claude reads only inside the workspace; Codex runs with a permission profile that denies every other path |
| Your own setup: settings, skills, plugins, `~/.claude/CLAUDE.md`, MCP servers, memory, past sessions | Each run gets a throwaway config folder (`CLAUDE_CONFIG_DIR` for Claude, `CODEX_HOME` and `HOME` for Codex) under `.build/`, deleted afterwards. Only your login is used |
| An answer from an earlier run | promptfoo runs with `--no-cache`, and agents keep no sessions or memory |

Known limits:

- Claude Code's built-in skills and plugins (listed as `builtin`) are
  offered in every run. They come with the CLI that the pinned Agent SDK
  bundles, not from your files, so every run with the same pin gets the
  same ones.
- The model's own knowledge can't be removed. A `baseline` version
  (`EVAL_FULL=1`) shows what the model answers without the guidance.
- The results report holds paths from your machine, such as your home
  directory, and Codex's answers can include its command output. Check it
  before pasting it into a PR.
- If your Claude or Codex login token is refreshed during a run, the
  runtime writes the new token back to your login. This was not observed
  directly. If a run ever logs you out, log in again with `claude /login`
  or `codex login`.

## Eval-run hash gate

After every completed run, `eval.py` records a hash in the suite's
`last-eval-hash.txt`. It covers what the suite tests, the suite's own
files and its group files, and the eval's `RUN_VERSION`. The
`check-eval-hash` prek hook — enforced locally and in CI — recomputes
every suite's hash and fails when one changed without a rerun. Commit
the updated hash files together with your change.

- The hash marks a suite due a rerun, and the eval runs the suites that
  are due. It can't prove that a run happened or that its cases passed
  (some cases fail even on `main` — that is signal, not a defect).
- `cases.yaml` and `schema.json` are hashed as data, so a comment or
  formatting edit needs no rerun. Files are listed through git, so an
  ignored file such as `.DS_Store` never changes a hash.
- `RUN_VERSION` in `eval_harness/hashing.py` is raised by hand when a
  change to the eval changes what an agent sees or does, or how answers
  are graded. That
  makes every suite due. A refactor or a change to messages needs no
  raise.
- The pinned promptfoo and agent SDK versions are not hashed: after
  bumping them, run `SUITE=all` and commit the hashes.
- A hash is recorded only from the hooks, and only when every planned
  session answered: cases × versions × repeats. A provider error, such as
  a usage limit, or a promptfoo failure records nothing.
- WIP commits: `SKIP=check-eval-hash git commit ...` — CI stays red
  until the eval is re-run.
- Can't run the eval (no Claude subscription or API key)? Ask a
  maintainer to run it and push the updated hash file to your PR branch.
- Guidance that no suite tests is not gated: with no cases, a hash over
  it would prove nothing.
- Run the eval on Linux or macOS. The hash is over file bytes, so a
  Windows checkout with CRLF line endings records a hash CI never
  matches.
