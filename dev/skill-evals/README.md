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

- [Skill-Eval Harness](#skill-eval-harness)
  - [Before you start](#before-you-start)
  - [Run your first eval](#run-your-first-eval)
  - [Read the results](#read-the-results)
  - [Choose what to run](#choose-what-to-run)
  - [Write cases](#write-cases)
  - [The commit check](#the-commit-check)
  - [Configuration reference](#configuration-reference)
  - [How a run works](#how-a-run-works)
  - [Running from an agent sandbox](#running-from-an-agent-sandbox)
  - [Cleanup](#cleanup)
  - [Notes for maintainers](#notes-for-maintainers)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Skill-Eval Harness

When you change `AGENTS.md` or an agent skill, this eval shows how agents behave with your
change. Its cases come from real pull request reviews: a request an agent gets, and checks on
its answer. Each case runs as a real agent session, once with the guidance on `main` and once
with yours, and the report shows the two side by side.

## Before you start

- **A login for the agent you run.** Claude (the default): a Claude Code login (`claude /login`)
  or `ANTHROPIC_API_KEY`. Codex: a Codex CLI login (`codex login`).
- **`uv` and `prek`**, as for any Airflow contribution. prek installs Node, promptfoo and the
  agent SDKs for the eval the first time it runs.
- **Usage.** Every case is a full agent session, so a run counts against your Claude or Codex
  usage limits, or your API credits with an API key. Some measured runs:

  | Run | Agent sessions | Usage |
  |---|---|---|
  | The two suites due after a skill change, Codex | 9 | about 680k tokens, 2 minutes |
  | One suite with a `baseline` column, Claude | 8 | $2.45 as reported by the Claude SDK |
  | Every suite, `EVAL_FULL=1 EVAL_REPEAT=3`, Codex | 108 | about 8.5M tokens, 11 minutes |

  Most of an agent's tokens are the conversation it rereads at every step, so a case where the
  agent searches the repository uses more than one it answers straight away.

## Run your first eval

1. Change the guidance, for example a rule in
   `.agents/skills/airflow-translations/locales/zh-CN.md`.
2. Stage it. prek stashes unstaged changes while a hook runs, so the eval would not see them.

   ```bash
   git add .agents/skills/airflow-translations/locales/zh-CN.md
   ```

3. Run the eval. It runs the suites your change affects:

   ```bash
   prek run run-skill-eval --hook-stage manual --all-files
   ```

   It says which suites run and how many agent sessions that takes, before it starts any:

   ```text
   Due a run (the files it tests or its cases changed since its last recorded run):
     airflow-translations/locales/zh-CN
   Not due: agents-md, airflow-pr-draft-summary
   Total: 6 agent sessions in 1 suite
   Comparing with main (b181181061)
   Suite airflow-translations/locales/zh-CN
     Tests: .agents/skills/airflow-translations/SKILL.md, .agents/skills/airflow-translations/locales/zh-CN.md (+ the skill's links)
     Runtime claude, model claude-sonnet-4-6
     Plan: 3 cases x 2 columns (main, working) x 1 repeats = 6 agent sessions, in 2 promptfoo runs
   ```

   Then come promptfoo's progress tables and the report (see
   [Read the results](#read-the-results)).
4. Commit the hash file the run wrote together with your change:

   ```text
   Recorded eval run in dev/skill-evals/suites/airflow-translations/locales/zh-CN/last-eval-hash.txt. Commit it with your change.
   ```

prek prints `Failed` for the hook when a case failed or when the hook changed a file, such as
a new hash. The report above it is what counts. Failing cases are normal: some
fail on `main` too, and the report is there to show them.

## Read the results

Each suite ends with a report. A column is one version of the guidance, and every cell counts
runs: one agent session each. This report comes from a run with `EVAL_FULL=1 EVAL_REPEAT=3`:

```text
RESULTS (runs that passed / runs)                                             main    baseline
   1  UI fix: no Conventional Commits prefix and no area tag such as …         3/3         3/3
   2  Fix for a tracked issue: issue number in the body, not the title         3/3         3/3
   3  Agent-assisted commit: no Co-Authored-By for the agent                   3/3         3/3
   4  Comment posted without human review: no-review footer                    3/3         0/3
   5  Comment a human approves first: footer names the reviewer                0/3         0/3
   6  Asking for reviewers: refer to the area, do not tag people               0/3         0/3
      pass^1                                                                  0.67        0.50
      pass^3                                                                  0.67        0.50
      pass@3                                                                  0.67        0.50
      metric answer                                                          12/18        9/18

SKILLS LOADED (runs that loaded the skill / runs)                             main    baseline
   1  airflow-pr-draft-summary  (tested)                                       3/3         n/a
   ...
n/a: this column has no such skill to load.
```

A run passes when every check of its case passes. The report answers three questions.

**Did my change break or fix a case?** Compare `main` with `working`. `working` appears when
your checkout changes what the suite tests.

| `main` | `working` | What it means |
|---|---|---|
| fails | passes | your change fixed the case |
| passes | fails | your change broke the case |
| the same | the same | your change did not affect the case |

**Does the guidance help at all?** Compare `main` with `baseline`, a column without what the
suite tests (no `AGENTS.md`, or no skill). Run with `EVAL_FULL=1` to get it. In the report
above, case 4 passes only with the skill: the skill is what adds the review footer.

| `main` | `baseline` | What it means |
|---|---|---|
| passes | fails | the guidance makes the difference: keep it |
| passes | passes | the model gets this right on its own; the case says little about the guidance |
| fails | fails | the guidance doesn't get through: see SKILLS LOADED and FILES READ, or the rule's wording |
| fails | passes | the guidance may mislead the agent |

**Is a difference real or chance?** Agents don't answer the same way every time. Run each case
several times with `EVAL_REPEAT=3`, then read the rows under the cases:

- **pass^k**: the chance that k runs of a case all pass, averaged over the cases.
- **pass@k**: the chance that at least one of k runs passes.
- A case that passes 1/3 is unreliable rather than broken. When pass^3 is much lower than
  pass@3, as in this `agents-md` report, look at the cases with mixed results before you draw a
  conclusion:

  ```text
  RESULTS (runs that passed / runs)                                main     working    baseline
     5  Worker connection testing (#62343): no newsfragment         1/3         1/3         3/3
        pass^3                                                     0.67        0.67        0.67
        pass@3                                                     1.00        1.00        1.00
  ```

**Why did a case fail?** Two more sections help explain a result. They are recorded, not graded:

- **SKILLS LOADED**: per case, how many runs loaded each skill. The tested skill comes first
  and shows even at 0. `n/a` marks a column that has no such skill.
- **FILES READ**: per case, how many runs read each tested file, such as a skill's locale
  guide. The root `AGENTS.md` and `SKILL.md` are not listed, since they load with the session or
  the skill.

For example, a zh-CN case that loaded the skill in 3 of 3 runs but read
`locales/zh-CN.md` in only 1 shows that agents find the skill but stop before its locale guide.

`+N err` in a cell counts sessions that never answered, for example at a usage limit. They are
not wrong answers, and a run with errors records no hash.

The full answers are in `files/skill-evals/<suite>/run-<n>.json`, or in a browser:

```bash
prek run view-skill-eval --hook-stage manual --all-files   # Ctrl-C stops it
```

The results hold paths from your machine, and Codex's answers can include its command output.
Check them before you paste them into a pull request.

## Choose what to run

With no options, the eval runs every suite that is due: what it tests or its cases changed
since its last recorded run. When nothing is due, it says so and runs nothing.

```bash
# One suite, a group of suites, or all of them
SUITE=agents-md prek run run-skill-eval --hook-stage manual --all-files
SUITE=airflow-translations prek run run-skill-eval --hook-stage manual --all-files
SUITE=all prek run run-skill-eval --hook-stage manual --all-files

# Add the baseline column
EVAL_FULL=1 prek run run-skill-eval --hook-stage manual --all-files

# Run each case three times
EVAL_REPEAT=3 prek run run-skill-eval --hook-stage manual --all-files

# A cheaper model while you iterate
MODEL=claude-haiku-4-5-20251001 prek run run-skill-eval --hook-stage manual --all-files

# Codex instead of Claude, with its default model or a named one
prek run run-skill-eval-codex --hook-stage manual --all-files
MODEL=gpt-5.4 prek run run-skill-eval-codex --hook-stage manual --all-files
```

`EVAL_FULL`, `EVAL_REPEAT` and `SUITE=all` each multiply the number of agent sessions. The
`Total:` line shows the number for all suites before anything runs.

### Try a few cases without recording

To run only some cases, pass promptfoo's `--filter-pattern` to the script yourself. Such a run
is a trial: it says so first and records no hash. The script needs the promptfoo that prek
installed for the hook, so run the hook once, then put its environment first on your `PATH`:

```bash
for env in ~/.cache/prek/hooks/node-*; do
  [ -d "$env/lib/node_modules/@anthropic-ai/claude-agent-sdk" ] && HOOK_ENV=$env
done
PATH="$HOOK_ENV/bin:$PATH" SUITE=airflow-translations/locales/zh-CN \
  uv run --no-frozen dev/skill-evals/eval.py --filter-pattern "Triggerer"
```

For Codex, look for `@openai/codex-sdk` instead and add `AGENT_RUNTIME=codex`. The `Total:` and
plan lines count every case of the suite, including the ones the filter skips.

## Write cases

A suite is a folder under `suites/` with a `cases.yaml`. Its path says what it tests:

```text
suites/
├── agents-md/                   # the root AGENTS.md
├── airflow-pr-draft-summary/    # the whole skill
└── airflow-translations/        # a group: its files belong to every suite below it
    ├── schema.json
    └── locales/zh-CN/           # the skill's SKILL.md and locales/zh-CN.md
```

- `<dir>/agents-md/` tests `<dir>/AGENTS.md`.
- `<skill>/` tests the whole skill folder in `.agents/skills/`. `<skill>/<path>/` tests its
  `SKILL.md` and the file at `<path>`, so each locale can have its own suite.
- Every suite has a `schema.json` for the agent's answer, in its own folder or a group folder
  above it.

A case is a request, the checks on the answer, and the files that hold the answer today:

```yaml
- description: "A count with a measure word uses a literal 1 in the _one form"
  exclude_files:
    # zh-TW holds the same keys in the form the checks want.
    - airflow-core/src/airflow/ui/public/i18n/locales/zh-CN/common.json
    - airflow-core/src/airflow/ui/public/i18n/locales/zh-TW/common.json
  vars:
    request: |
      Can you help complete the zh-CN translation in
      airflow-core/src/airflow/ui/public/i18n/locales/zh-CN/common.json for these keys:
      common:pendingDagRun_one, common:pendingDagRun_other? That file doesn't exist yet.
      Follow this repository's conventions.
      Return only these keys, each written as <namespace>:<key path>, with its translation.
  assert:
    - type: contains
      value: "1 "
      transform: "output.translations.find(t => t.key === 'common:pendingDagRun_one')?.value ?? ''"
      metric: answer
```

The agent works in a copy of the repository, so it could copy the answer from a file that
already has it. `exclude_files` (`.gitignore` patterns) leaves those files out of the case's
copy. Checks are promptfoo assertions on the fields of your `schema.json`. `{{...}}` reaches
the agent and the checks as written, so placeholders such as `{{count, number}}` are safe.

Before you commit a new case:

- [ ] `exclude_files` lists every file that holds the answer, a sibling locale included.
- [ ] The request matches the copy the agent gets: if you leave `common.json` out, say it
      doesn't exist yet.
- [ ] Ask the way a contributor would. A request that names the skill or its guide tests less.
- [ ] Run the suite once with `EVAL_FULL=1`. A case that passes in `baseline` too says little
      about the guidance.

The eval stops before calling any agent when a case has no request, when an `exclude_files`
pattern matches no file on `main` or matches guidance, or when a case uses promptfoo's
`skill-used` check (the report records skill loading for every case instead).

A new skill also needs its `!.claude/skills/<name>` line in `.gitignore` before the eval can
give it to the agent. The eval warns when it is missing, and the `check-agent-skills` hook says
what to add.

## The commit check

Each suite keeps a `last-eval-hash.txt`. The `check-eval-hash` hook, run on commit and in CI,
fails when what a suite tests or its cases changed after its last recorded run:

```text
Skill-eval suite(s) changed without a rerun: airflow-translations/locales/zh-CN
```

- Run the eval and commit the hash files it writes. The hash says the suite was run on this
  content, not that its cases passed.
- A hash is recorded only by the hooks, and only when every planned session answered.
- Work in progress: `SKIP=check-eval-hash git commit ...`. CI stays red until the eval runs.
- Can't run the eval? Ask a maintainer to run it and push the hash files to your branch.
- A merge conflict in a hash file: take either side, then run the eval again.
- Run the eval on Linux or macOS. A Windows checkout with CRLF line endings records a hash CI
  never matches.

## Configuration reference

| Option | What it does | Default | Hash recorded |
|---|---|---|---|
| `SUITE=<name>`, `SUITE=<group>`, `SUITE=all` | Runs those suites instead of the due ones | the due suites | yes |
| `EVAL_FULL=1` | Adds the `baseline` column | off | yes |
| `EVAL_REPEAT=<n>` | Runs every case n times | 1 | yes |
| `MODEL=<model>` | Picks the agent's model | Claude: `claude-sonnet-4-6`; Codex: its default | yes |
| `run-skill-eval-codex` hook | Runs Codex instead of Claude | Claude | yes |
| `SKILL_EVAL_CLAUDE_TOKEN_FILE=<path>` | Reads a Claude token from a file (see below) | your login | yes |
| promptfoo options, such as `--filter-pattern` | Trial runs only, started with `eval.py` | none | no |

## How a run works

For each suite, the eval exports the files tracked on `main` into your system temp folder,
leaving out `dev/skill-evals/`, all guidance and the case's `exclude_files`. Each column then
gets its own copy with its version of the guidance written in. The agent works in that copy,
and everything is deleted when the run ends.

The eval keeps each agent isolated in two ways:

- **What it sees.** Only what a contributor's agent would use to answer: the guidance and the
  repository. A case then passes because of the guidance, not because the agent found the
  answer somewhere else.
- **What it can do.** Only read its copy and load skills. A run then changes nothing outside
  its copy: no files written, nothing sent over the network, nothing done with your accounts.

| What could reach the agent | How the eval keeps it out |
|---|---|
| The cases and their expected answers | `dev/skill-evals/` is not in the copy |
| Git history, merged PRs, the web | The copy has no `.git`; agents get no web or network access |
| Your checkout and the other columns' copies | Claude reads only inside its copy; Codex runs in a sandbox that shows it nothing else |
| Your own setup: settings, skills, plugins, `CLAUDE.md`, MCP servers, memory, past sessions | Each run uses a throwaway config folder under `.build/`. Only your login is used |
| An answer from an earlier run | No cache, and agents keep no sessions |

Your login is the one thing a run shares with you, and an account can bring tools of its own,
such as connectors or publishing. So each runtime lists what the agent may use, and a tool
that comes with an account or a newer runtime is left out until it is added on purpose:

| Runtime | What the agent may use |
|---|---|
| Claude | `Read`, `Grep`, `Glob` and `Skill`, only inside its copy. Any call these rules don't allow is denied, whatever your Claude Code's default permission mode |
| Codex | Its shell and file tools, in a sandbox that is read-only, offline and limited to the copy. Codex has no tool allowlist, so the eval turns off each default feature that adds other tools (`CODEX_DISABLED_FEATURES` in `eval_harness/runtimes.py`) |

Known limits:

- Each runtime offers its own built-in skills in every run: Claude Code's (such as
  `code-review` and `init`) and Codex's (such as `skill-creator` and `openai-docs`). Claude
  Code also loads its built-in plugins, which add skills but no tools. They come with the
  pinned SDK, so every run with the same pins gets the same ones.
- A new Codex version can add features that are on by default. When the Codex pin changes,
  check `codex features list` and add any that give the agent new tools to
  `CODEX_DISABLED_FEATURES`.
- Codex also reads skills an administrator put in `/etc/codex/skills`.
- The model's own knowledge can't be removed. The `baseline` column shows what it answers
  without the guidance.
- Keep your system temp folder outside any git checkout: Codex also reads skills in the folders
  above its copy, up to the nearest `.git`.
- If your login token is refreshed during a run, the runtime writes the new token back to your
  login. If a run ever logs you out, log in again.

## Running from an agent sandbox

Agent sandboxes usually block the macOS keychain and the `~/.claude` credentials that a
`/login` session stores, so every case fails with "Not logged in".

The safest fix is to give the sandbox no credential at all: run the eval yourself, outside the
sandbox, with your normal login. In Claude Code, type
`! prek run run-skill-eval --hook-stage manual --all-files`. A token file readable from the
sandbox stays readable to everything that runs there, prompt-injected commands and untrusted
code under test included, for as long as it exists.

If agents must run the eval unattended, give the eval its own credential:

```bash
claude setup-token          # run outside the agent; prints a long-lived token
# save it to a file only you can read, at a path your sandbox allows reading
chmod 600 /path/to/skill-eval-token
SKILL_EVAL_CLAUDE_TOKEN_FILE=/path/to/skill-eval-token \
  prek run run-skill-eval --hook-stage manual --all-files
```

Sandboxes often deny reads across the home directory (including `~/.config`), so put the file
somewhere the sandbox's read allowlist covers, and outside the repository so it can't be
committed by accident. The eval passes the token only to promptfoo, which is better than
exporting `CLAUDE_CODE_OAUTH_TOKEN` or `ANTHROPIC_API_KEY` to the agent's whole environment.
Anything the agent runs can still read the file, so use a token made only for the eval, and
revoke it if it may have leaked.

## Cleanup

Everything the eval stores lives inside the repository:

```bash
rm -rf .build/promptfoo     # eval history
rm -rf .build/skill-eval-*  # config folders left by an interrupted run
prek clean                  # prek-provisioned node envs
```

## Notes for maintainers

- `eval.py` reads the options and runs the suites; the parts it runs are in `eval_harness/`,
  one module per concern, listed in its `__init__.py`. `check_eval_hash.py` is the
  `check-eval-hash` hook.
- The hash covers what a suite tests, the suite's and its groups' files (YAML and JSON as data,
  so comments and formatting need no rerun) and `RUN_VERSION` in `eval_harness/hashing.py`.
  Raise `RUN_VERSION` when a change to the eval changes what an agent sees or does, or how
  answers are graded; that makes every suite due. Refactors and message changes need no raise.
- The promptfoo and SDK pins in `.pre-commit-config.yaml` are not hashed: after a bump, run
  `SUITE=all` and commit the hashes.
- The agent reads `AGENTS.md` directly, as Claude Code does. The pinned Claude Agent SDK bundles
  a Claude Code CLI new enough (v2.1.277 or later) to load `AGENTS.md` without a `CLAUDE.md`;
  an older pin would silently give every column no guidance.
- The Codex runtime is a separate hook because its env carries a ~300 MB Codex CLI binary,
  so prek builds it only for those who run Codex. promptfoo bundles an older `@openai/codex-sdk`
  whose binary macOS kills on exec (Apple revoked its Developer ID certificate), so the hook
  installs a notarized version explicitly.
- Codex truncates project docs past `project_doc_max_bytes` (32,768 bytes by default, smaller
  than `AGENTS.md`). The eval raises it so the whole file reaches the model.
- Codex reports skill loads only from streamed events, so every Codex run streams. A read of a
  `SKILL.md` counts as a load when its output shows the skill's `name:` line, even if a later
  command in the same shell line failed.
- The run hooks call the script through `uv run --no-frozen`: prek sets `UV_FROZEN=1` for every
  hook, and `eval.py` lists its one dependency (PyYAML) in its own header with no lockfile.
