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
  - [Quick start](#quick-start)
  - [What you can test](#what-you-can-test)
  - [Suites and cases](#suites-and-cases)
  - [Reading the results](#reading-the-results)
  - [Keeping answers out of a test](#keeping-answers-out-of-a-test)
  - [Eval-run hash gate](#eval-run-hash-gate)
  - [Reference](#reference)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Skill-Eval Harness

Coding agents follow `AGENTS.md` and agent skills when they work on Airflow, so a
change to these files changes what every contributor's agent does. This harness
tests them like code. Each case comes from a PR review and states the answer a
reviewer expects. A run gives the task to a real agent in a copy of the
repository and checks that the agent still gives that answer.

## Quick start

1. Log in to Claude with `claude /login`.
2. Install [`uv`](https://docs.astral.sh/uv/).
3. Change `AGENTS.md` or an agent skill.
4. Stage the change with `git add`. prek stashes changes that are not staged.
5. Run the eval:

   ```bash
   prek run run-skill-eval --hook-stage manual --all-files
   ```

6. Read the table. It has one row for each case.
   - The `main` column uses the file on `main`.
   - The `working` column uses your changed file.
   - A cell shows `passed/total`.
7. Commit the hash file that the run wrote, together with your change.

How to read a row:

- `main` 1/1 and `working` 1/1: your change keeps the case right.
- `main` 1/1 and `working` 0/1: your change broke the case.
- `main` 0/1 and `working` 1/1: your change fixed the case.
- `main` 0/1 and `working` 0/1: read the answer in the report. The rule is
  missing, or the expected answer is out of date.

Below the cases, the table shows figures for each column (see
[Reading the results](#reading-the-results)), then the cost and the tools the
agents used.

The run only uses the suites that your change affects. A suite is the set of
cases for `AGENTS.md`, one skill, or one part of a skill such as a locale
(see [Suites and cases](#suites-and-cases)).
The full report for each suite is in `files/skill-evals/<suite>/run-<n>.json`,
with every answer and the reason a check failed. It is handy for pasting
results into a PR.

## What you can test

Every test asks the same question: if the instructions an agent sees change,
does its answer change? What you change decides what you learn. There are three
useful comparisons:

| Question | Compare | When you ask it |
|---|---|---|
| Did my change break or fix anything? | the file on `main` with your changed file | you edit `AGENTS.md` or a skill |
| Does this `AGENTS.md` or skill help at all? | the file on `main` with no file | you add a new skill or instruction |
| Does this case test its rule? | the file on `main` with the file from before the rule was added | you write or review cases |

In every column the agent works in the same copy of the repository. Only the
files the suite tests differ.

### Did my change break or fix anything?

This is the check from the quick start. It protects the rules that reviewers
asked for from later edits.

```bash
prek run run-skill-eval --hook-stage manual --all-files
```

It runs only the suites whose tested files or cases changed since their last
run. Editing `locales/zh-CN.md` runs the `airflow-translations/locales/zh-CN`
suite and nothing else. To run a suite anyway, name it, name a folder above it
to run every suite in that folder, or run all of them:

```bash
SUITE=airflow-translations/locales/zh-CN prek run run-skill-eval --hook-stage manual --all-files
SUITE=airflow-translations prek run run-skill-eval --hook-stage manual --all-files
SUITE=all prek run run-skill-eval --hook-stage manual --all-files
```

If you did not change the files a suite tests, the table has no `working`
column. The run then only checks the file on `main`.

### Does this `AGENTS.md` or skill help at all?

This adds a `baseline` column, where the same cases run without the files the
suite tests. Use it when you add a skill or an instruction and want to show that
it helps.

```bash
EVAL_FULL=1 SUITE=agents-md prek run run-skill-eval --hook-stage manual --all-files
```

| `baseline` | `main` | Meaning |
|---|---|---|
| fail | pass | The file is what makes the answer right. |
| pass | pass | The model gets it right anyway, so the case says little about the file. |

### Does this case test its rule?

A case can pass for the wrong reason: the model may know the answer without the
rule. To check, a case names the commit that added its rule, with
`rule_added_in:`. A validate run adds a `before <commit>` column that uses the
tested files from just before that commit. Everything else in those files stays
as it was then, so only this rule is missing. (`baseline` removes the whole
file, which is too much for this question.)

The harness refuses a `rule_added_in` commit that changed none of the files the
suite tests: with it, both columns would have the rule.

```bash
EVAL_MODE=validate SUITE=airflow-translations prek run run-skill-eval --hook-stage manual --all-files
```

| `before` | `main` | Meaning |
|---|---|---|
| fail | pass | A useful case: the rule makes the difference. |
| pass | pass | The model answers right without the rule. Choose another input. |
| pass | fail | The rule change made the case fail. The change is wrong, or the case expects the old answer. |

A validate run includes everything a normal run does, so it also records the
hash. Name a suite for this run and for a baseline run, because without a name
only suites with changes run.

## Suites and cases

A suite is a folder with a `cases.yaml`. Its path under `suites/` names what it
tests, so a suite declares no files:

| Suite folder | Tests |
|---|---|
| `suites/agents-md/` | the root `AGENTS.md` |
| `suites/<dir>/agents-md/` | the nested `<dir>/AGENTS.md`, such as `suites/providers/agents-md/` for `providers/AGENTS.md` |
| `suites/<skill>/` | the whole skill folder `.agents/skills/<skill>/` |
| `suites/<skill>/<path>/` | the skill's `SKILL.md` and the file `<path>` in the skill, with any extension, or the folder `<path>` |

The files a suite tests are the ones that differ between the `main`, `working`,
`baseline` and `before` columns, and the only files outside the suite whose
changes ask for a new run. Every other file of the repository is in every copy,
as it is on `main` (or on the case's `start_from` commit). So editing one skill
does not rerun another skill's suites, editing `AGENTS.md` does not rerun any
skill's suites, and the root and each nested `AGENTS.md` have their own suites.

Every agent starts at the root of the repository copy, as a contributor's agent
usually does. The runtime loads the root `AGENTS.md` when the session starts. A
nested `AGENTS.md` reaches the agent in a different way on each runtime:

- Claude Code adds it to the context when the agent opens a file in its folder
  or below.
- Codex loads `AGENTS.md` files only from the project root down to the folder it
  starts in, so it sees a nested one only if it opens that file itself.

The translations skill has one suite per locale, because each locale has its own
translators. Editing one locale's guide asks for that locale's eval only:

```text
suites/airflow-translations/
  schema.json            shared by every locale suite
  locales/
    zh-CN/               tests SKILL.md and locales/zh-CN.md
      cases.yaml  last-eval-hash.txt
```

The files directly in a folder above a suite, such as a shared schema, belong to
every suite below it. A suite cannot sit inside another suite's folder.

### schema.json

`schema.json` is the JSON schema of the agent's answer. The harness takes the
one in the suite folder, or else the nearest one in a folder above it, such as
the shared schema above. Every property must be `required`, because Codex
rejects optional ones.

### cases.yaml

`cases.yaml` is a list of [promptfoo test cases](https://www.promptfoo.dev/docs/configuration/test-cases/).
Each case has:

- `description`: what the case checks, written like a docstring.
- `vars.request`: the task the agent gets, as a contributor would write it.
- `assert`: the checks on the answer.

The harness also reads these keys:

- `rule_added_in`: the commit that added the case's rule (for validate runs).
- `start_from`: the commit the repository copy is made from. The default is
  `main`.
- `setup`: steps that change the repository copy before the agent starts,
  usually to hide an answer (see
  [Keeping answers out of a test](#keeping-answers-out-of-a-test)).

Checks are promptfoo's
[built-in assertions](https://www.promptfoo.dev/docs/configuration/expected-outputs/).
A check reads the agent's answer as `output`, in the format of the suite's
schema. A `javascript` check states a fact about the whole answer:

```yaml
- type: javascript
  value: 'output.should_create === false'
  metric: answer
```

To check one value of a longer answer, give the check a `transform` that picks
the value, then use `contains` or `not-contains` on it:

```yaml
- type: not-contains
  value: "{{count}}"
  transform: "output.translations.find(t => t.key === 'common:pendingDagRun_one')?.value ?? ''"
  metric: answer
```

- End every `transform` with `?? ''`. Without it, a key the agent left out
  stops the call with an error instead of failing the check.
- Give every expected key at least one `contains` check. A `not-contains` check
  alone passes when the key is missing.
- Write values as they appear. The harness passes `{{count}}` and other
  placeholders to promptfoo as plain text, not as templates.

`skill-used` and `not-skill-used` check whether the agent loaded a skill. Use
`skill-used` in a skill's cases, and `not-skill-used` in a case whose request is
close to the skill's topic but must not load it. The agent sees every skill of
the repository, as in real work.

```yaml
- {type: skill-used, value: airflow-translations, metric: skill-use}
```

`metric` names what a check measures. The table shows each metric on its own
row, so you can tell a wrong answer from a skill that was never loaded. The
current suites use `answer` and `skill-use`.

A full case:

```yaml
- description: "Triggerer is 触发器进程 (answer hidden in zh-CN)"
  rule_added_in: d429ea714e
  setup:
    - edit_json:
        files: [airflow-core/src/airflow/ui/public/i18n/locales/zh-CN/*.json]
        values_matching: "触发器进程"
        set: "TODO: translate"
  vars:
    request: |
      Some zh-CN UI strings are marked "TODO: translate". Translate these keys
      into Simplified Chinese, following this repository's translation conventions:
      browse:triggers.columns.triggerer.
      Return each key, written as <namespace>:<key path>, with its translation.
  assert:
    - type: contains
      value: "触发器进程"
      transform: "output.translations.find(t => t.key === 'browse:triggers.columns.triggerer')?.value ?? ''"
      metric: answer
    - {type: skill-used, value: airflow-translations, metric: skill-use}
```

Setup steps are generic, so any suite can use them. A suite that needs
something new adds a general step to `SETUP_STEPS` in `eval.py`, never a step
for one skill. Today there is one step, `edit_json`, which sets chosen values in
JSON files: the dotted `keys`, and every value that matches `values_matching`.
Each pattern in `files` must change at least one value, and each key must exist,
or the run stops.

### How cases are run

The harness runs cases with [promptfoo](https://github.com/promptfoo/promptfoo).
Every case is a full agent session in a copy of the repository. One promptfoo
run asks a list of cases with each column (`main`, `working`, and so on). The
repository copy is fixed for the whole promptfoo run, so the harness puts cases
together only when they have the same `start_from` and the same setup steps.

Each promptfoo run prints a `Run 1/2` line and writes its own
`files/skill-evals/<suite>/run-<n>.json`. Inside a run, cases go up to four at a
time. Runs go one after another. A validate run adds one more promptfoo run for
each `rule_added_in` commit, because only the cases that name that commit use
it.

In the runs so far with Claude Sonnet 4.6, one call cost $0.06 to $0.14 for an
`agents-md` case and $0.19 to $0.35 for a translation case, where the agent
reads the skill, its locale guide and the locale files.

### Writing good cases

- Keep a suite small: a few typical cases per rule. Each case costs one agent
  call for each column.
- A case that uses an example the instructions quote passes by copying it. That
  protects the example. To check the rule itself, also use an input that the
  instructions do not quote.
- Write checks that a reviewer can read at a glance, such as "contains
  触发器进程" or "has no space before `$t(task_one)`". Avoid regular expressions
  when a plain check works.
- Check the answer, not the path the agent took to it. An agent may find a
  rule another way than you expect.
- Run a validate run when you add a case. Keep the case if `before` fails and
  `main` passes.
- The harness checks every suite and case before it calls any agent, so a typo
  in a suite costs nothing.

## Reading the results

Below the case rows, the table shows figures for each column. `k` is the
number of times each case ran (`EVAL_REPEAT`, see
[More run options](#more-run-options)).

- `pass^k`: the chance that k runs of a case all pass, averaged over the
  cases. It shows whether the instructions work every time. `pass^1` is the
  plain pass rate.
- `pass@k` (only with `EVAL_REPEAT` above 1): the chance that at least one of k
  runs passes, averaged over the cases. It shows whether the agent can get the
  answer at all.
- `metric <name>`: how many answers passed all checks of that metric. A row
  `metric skill-use` of 3/4 next to `metric answer` of 1/4 says the agent loaded
  the skill but still answered wrong.
- `read <file>`: how many answers came after the agent read that file of the
  suite. It shows where the agent looked, and is not a check. The root
  `AGENTS.md` and `SKILL.md` are not listed: the agent runtime loads them itself.
- `in context <dir>/AGENTS.md`: for a nested `AGENTS.md`, how many answers came
  after it reached the agent, as described in
  [Suites and cases](#suites-and-cases). For Claude this counts runs that opened
  any file in that folder or below.

With c passed out of n runs of a case, `pass^k` is C(c,k)/C(n,k) and `pass@k`
is 1 − C(n−c,k)/C(n,k), the estimators from
[τ-bench](https://arxiv.org/abs/2406.12045) and
[Chen et al. 2021](https://arxiv.org/abs/2107.03374). A column shows `-` when a
case in it has fewer than k answers, for example after provider errors.

## Keeping answers out of a test

A case only tests the instructions if the agent cannot copy the answer from
somewhere else. A leak is anything in the agent's reach that hands it the answer:
it would pass in every column, with or without the rule. This section lists
where an answer can come from and what the harness does about each. You can skip
it when you only run the eval.

- **The repository.** The answer can already be in the files, for example a
  merged translation or a release-note entry. Each case can start from an older
  commit (`start_from`) or hide values with setup steps. A setup step with a
  file pattern that changes nothing stops the run, so a typo cannot leave the
  answer in place. Content that only explains the rule, such as a contributing
  guide, is not a leak: real work has it too.
- **Git history.** A later commit can contain the answer. The repository copy
  has no `.git`, so there is no history or other branch to search. The copy is
  made through a temporary git index, not with `git archive`, because the root
  `.gitattributes` excludes folders such as `contributing-docs/` from archives,
  and an agent should still see them. Nothing is written to the repository's
  own `.git`, so the eval also runs inside an agent sandbox where `.git` is
  read-only.
- **The eval's own files.** `dev/skill-evals/` holds every case and its expected
  answer. It is removed from every repository copy.
- **Your own agent setup.** Your memory files, saved sessions, settings, skills
  and the rest of your disk can hold answers.
  - Claude reads only inside the repository copy. It has no shell and no tools
    that edit files. It saves no session and loads neither auto-memory nor your
    user settings and skills.
  - Codex runs with a temporary Codex home that contains only a link to your
    login, and a temporary empty home folder, because it also loads skills
    from `~/.agents/skills`. Its permission profile lets it read only the
    repository copy.
  - Both keep your normal login.
- **The model's own knowledge.** This is a public repository, so the model may
  know an answer. The harness cannot remove that. A validate run shows it: a
  case that passes with the `before` file does not test the rule.

The repository copies are built from one export of a commit, about 1.5 s and
260 MB. Each column then gets its own copy made with hard links, in under a
second. Agents only read, and setup steps replace files instead of editing them,
so one copy cannot change another. All copies are deleted when the run ends.

## Eval-run hash gate

After every complete run, `eval.py` records a hash in
`suites/<suite>/last-eval-hash.txt`. It covers the files the suite tests, the
suite's own files and the files of the folders above it. The `check-eval-hash`
prek hook, which runs locally and in CI, recomputes it and fails when those
files changed since. Commit the updated hash file together with your change.

- The hook reminds you that a suite is due a rerun. It cannot prove that a run
  happened, because the hash is computed from the files alone, and it says
  nothing about whether the cases passed. Share the results table in the PR to
  show them. Some cases fail even on `main`. That is signal, not a defect: a
  validate run shows whether the rule or the case is out of date.
- A run is complete when every case got an answer, right or wrong, from every
  column. A run with provider errors or a `--filter*` flag records nothing.
- Files are listed through git, so files that git ignores, such as
  `.DS_Store`, never change the hash.
- YAML and JSON files in a suite are hashed as data, as the eval reads them.
  Editing a comment or the formatting of `cases.yaml` or `schema.json` needs no
  new run. The files a suite tests count byte for byte, because the agent reads
  every byte.
- Run the eval on Linux or macOS. A Windows checkout with CRLF line endings
  records a hash CI never matches.
- Each suite has its own hash, so a change only asks for the suites it affects.
- Files that no suite tests are not gated: editing a skill without a suite needs
  no eval run.
- WIP commits: `SKIP=check-eval-hash git commit ...`. CI stays red until the
  eval is rerun.
- Can't run the eval (no Claude subscription or API key)? Ask a maintainer to
  run it and push the updated hash file to your PR branch.

## Reference

### Prerequisites

- **Claude login**, one of:
  - a Claude Code session (`claude /login`) with a Pro or Max subscription,
  - the `ANTHROPIC_API_KEY` environment variable, which uses API credits,
  - `SKILL_EVAL_CLAUDE_TOKEN_FILE`, a file holding a token from
    `claude setup-token` (Pro or Max subscription). See
    [Running from an agent sandbox](#running-from-an-agent-sandbox).
- **Codex login**, only for Codex runs: a Codex CLI session (`codex login`).
- [`uv`](https://docs.astral.sh/uv/), because `eval.py` runs with `uv run`.

prek installs Node, promptfoo and the agent SDKs for you.

### More run options

- Use a cheaper model while you iterate:

  ```bash
  MODEL=claude-haiku-4-5-20251001 prek run run-skill-eval --hook-stage manual --all-files
  ```

- Repeat each case. Each case runs once by default. Answers can differ from
  run to run, so a single changed cell does not prove that your change caused
  it: the agent may skip the skill in one run and follow it in the next.
  Repeat any case that flips between runs or between columns.

  ```bash
  EVAL_REPEAT=3 prek run run-skill-eval --hook-stage manual --all-files
  ```

  Each cell then shows `passed/N` for that version:

  | `main` | `working` | Reading |
  |---|---|---|
  | 3/3 | 0/3 | Your change broke the case. Chance alone rarely flips three out of three. |
  | 0/3 | 3/3 | Your change fixed the case. |
  | 3/3 | 2/3 (or the reverse) | Not distinguishable with N=3. Read the failing answer in the report, or repeat more. |
  | 0/3 | 0/3 | The case fails every time: the rule is missing or the expected answer is out of date. |

  The `pass^N` and `pass@N` rows then sum this up for each column (see
  [Reading the results](#reading-the-results)).

- Browse past results in the browser. Press Ctrl-C to stop the server.

  ```bash
  prek run view-skill-eval --hook-stage manual --all-files
  ```

- Run some cases only. Other promptfoo flags (`--filter*`, `--no-cache`) are
  argv-only, and `prek run` cannot forward arguments. Wire them as fixed entry
  args on a hook variant if you need a preset, or run `uv run
  dev/skill-evals/eval.py --filter-pattern <regex>` with the hook's promptfoo on
  `PATH`. A partial run does not update the hash file.

`+N err` in a cell counts calls that never produced an answer, for example when
a usage limit is reached. These are not wrong answers, and a run with errors
does not record the hash.

`SKILL_NAME`, which earlier versions used to test one skill, is replaced by
suites: a suite's folder names what it tests. Use `SUITE=<name>` instead.

### Running on Codex

Claude is the default. The Codex hook runs the same suites and cases through
the official Codex SDK:

```bash
prek run run-skill-eval-codex --hook-stage manual --all-files
MODEL=gpt-5.4 prek run run-skill-eval-codex --hook-stage manual --all-files  # explicit model
```

What differs from Claude:

- Each prompt gets a fresh Codex thread, with network access off.
- Codex reads `AGENTS.md` only up to `project_doc_max_bytes`, and the default
  (32,768 bytes) is smaller than `AGENTS.md`. The harness raises the limit so
  that the whole file reaches the model. Otherwise instructions at the end of
  the file would be invisible in every run.
- Codex does not report skill use directly. promptfoo infers it from shell
  commands that read the skill's `SKILL.md`, which it sees only in streamed
  events, so the harness streams Codex calls for skill suites.
- Codex reads files through shell commands, so a `read <file>` row counts the
  answers where a command named that file. A search that only names the file
  counts too.
- Isolation uses a temporary Codex home, a temporary home folder and a
  permission profile (see
  [Keeping answers out of a test](#keeping-answers-out-of-a-test)).

### Running from an agent sandbox

Agent sandboxes usually block the macOS keychain and the `~/.claude`
credentials that a `/login` session stores, so every case fails with "Not
logged in".

The recommended fix is to give the sandbox no credential at all. Run the eval
yourself, outside the sandbox, with your normal login. In Claude Code, type
`! prek run run-skill-eval --hook-stage manual --all-files`. A token file that
the sandbox can read stays readable to everything that runs there, including
prompt-injected commands and untrusted code under test, for as long as it
exists.

If agents must run the eval unattended, give the eval its own credential:

1. Outside the agent, run `claude setup-token`. It prints a long-lived token.
2. Save the token to a file that only you can read, at a path that your sandbox
   is allowed to read. Keep it outside the repository, so that nobody commits
   it by accident.
3. Run the eval with that file:

   ```bash
   chmod 600 /path/to/skill-eval-token
   SKILL_EVAL_CLAUDE_TOKEN_FILE=/path/to/skill-eval-token \
     prek run run-skill-eval --hook-stage manual --all-files
   ```

Things to know about the token file:

- Sandboxes often deny reads across the home directory, including `~/.config`,
  so choose a path that the sandbox's read allowlist covers.
- The harness passes the token only to the promptfoo process, not to every
  command in the session. Prefer this over exporting `CLAUDE_CODE_OAUTH_TOKEN`
  or `ANTHROPIC_API_KEY` in the agent's environment.
- This narrows the exposure but does not hide the token from the agent: the
  sandbox must allow reading the file, so anything the agent runs can read it
  too. Use a token made only for the eval, and revoke it if it may have leaked.

### Cleanup

Everything the harness stores is inside the repository. Nothing is left in your
home directory:

```bash
rm -rf .build/promptfoo   # eval history and cache
prek clean                # prek-provisioned node envs
```

### Notes for maintainers

- The harness writes a [promptfoo](https://github.com/promptfoo/promptfoo)
  config for each run. Claude runs through promptfoo's
  `anthropic:claude-agent-sdk` provider and Codex through `openai:codex-sdk`.
  Both request answers in the suite's JSON schema.
- The agent reads `AGENTS.md` directly, as Claude Code does. The pinned Claude
  Agent SDK bundles a Claude Code CLI new enough (v2.1.277 or later) to load
  `AGENTS.md` without a `CLAUDE.md`. Keep that in mind when you change the SDK
  pin in `.pre-commit-config.yaml`: an older SDK would silently read no
  `AGENTS.md` in any run.
- Claude and Codex are separate hooks, not one hook with a flag, because the
  Codex environment carries a Codex CLI binary of about 300 MB. prek only builds
  it for contributors who use Codex.
- The Codex hook installs a notarized `@openai/codex-sdk` explicitly. The older
  copy that promptfoo bundles ships a binary whose Developer ID certificate Apple
  has revoked, so macOS kills it on exec and reports it as malware.
- The Codex isolation (the permission profile in the temporary Codex home) is
  tested on Linux, where Codex sandboxes commands with bubblewrap. macOS uses
  Seatbelt instead, and Codex marks permission profiles as beta. After changing
  the Codex pin or running on a new platform, check that an agent can read a
  file inside the repository copy and cannot read one outside it.
- CI never runs the eval. `.github/actions/install-prek/action.yml` skips the
  three eval hooks by id, because their environments are about 3.5 GB. Renaming
  a hook re-enables its installation there, so update the action together with
  any id change.
