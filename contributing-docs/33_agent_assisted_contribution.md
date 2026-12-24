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

# Agent-assisted contribution (apache-magpie)

This repo uses the [`apache/magpie`](https://github.com/apache/magpie)
framework, installed from its plugin marketplace. The framework provides
maintainer-facing PR-management skills (`pr-management-triage`,
`pr-management-code-review`, `pr-management-stats`, `pr-management-mentor`)
that are exposed as agent skills in agent harnesses such as Claude Code.

Nothing framework-related is committed to this repo, and a fresh clone
needs no setup step — the plugin is installed per-user in your own agent
harness. In Claude Code:

```text
/plugin marketplace add apache/magpie
/plugin install magpie-pr-management@apache-magpie
```

Install `magpie@apache-magpie` instead to get every skill family at once,
or add further families (`magpie-security`, `magpie-release-management`,
…) one at a time. Pin a release rather than tracking `main` by adding the
marketplace from a tag: `/plugin marketplace add apache/magpie@0.2.0`.

The project's recommended set is recorded in `.apache-magpie.lock` and
includes the release-management family, which lets an agent verify a
release candidate — including an optional check that runs your own
changes against a providers wave installed in Breeze:

```text
/plugin install magpie-release-management@apache-magpie
```

Other harnesses — Codex CLI, Gemini CLI, Copilot, Cursor — are covered in
the framework's [marketplace
guide](https://github.com/apache/magpie/blob/main/docs/setup/marketplaces.md).

Airflow-specific modifications to framework workflows live in
[`.apache-magpie-overrides/`](../.apache-magpie-overrides/) (committed) —
the installed plugin reads them at run time, so they apply to every
contributor without anyone editing the framework. Framework changes go via
PR to [`apache/magpie`](https://github.com/apache/magpie).

## Local setup

Follow the [contributor quick start](03_contributors_quick_start.rst). Install prek with
`uv tool install prek` and enable the hooks with `prek install`. Run `scripts/tools/setup_breeze`
once per machine to install the [worktree-aware Breeze shim](../dev/breeze/doc/adr/0017-use-uvx-to-run-breeze-from-local-sources.md).

In Claude Code, check `claude --version`. Versions before 2.1.281 do not reliably read
`AGENTS.md` and this repository has no `CLAUDE.md`. Tell users of older versions to upgrade.

## Reviewing pull requests

With Magpie installed, use `magpie-pr-management:pr-management-code-review`.
Present each inline comment for individual acceptance or dismissal before submission.
A body-only review requires an explicit `inline:off`. Put Airflow-specific workflow changes
in [the overrides directory](../.apache-magpie-overrides/). Never edit the installed plugin.

## Adding a skill to this repository

Airflow's own skills live in `.agents/skills/<name>/`. Agents that look in
`.claude/skills/` or `.github/skills/` find them through symlinks. The
`check-agent-skills` prek hook checks every step below.

1. Create `.agents/skills/<name>/SKILL.md`. Start it with a header whose
   `name` is the folder name and whose `description` says what the skill
   does and when an agent should use it. Put the license comment after the
   header, because agents read the header only when it is the first thing
   in the file:

   ```markdown
   ---
   name: <name>
   description: What the skill does. Use when ...
   ---

   <!-- SPDX-License-Identifier: Apache-2.0
        https://www.apache.org/licenses/LICENSE-2.0 -->
   ```

2. From the repository root, link the skill into both agent folders:

   ```bash
   ln -s ../../.agents/skills/<name> .claude/skills/<name>
   ln -s ../../.agents/skills/<name> .github/skills/<name>
   ```

3. Add `!.claude/skills/<name>` to `.gitignore`, next to the other
   `!.claude/skills/` lines. Git ignores `.claude/skills/` so that personal
   skills stay out of the repository. Without this line, `git add` skips
   the symlink without telling you.

4. Stage all of it:

   ```bash
   git add .agents/skills/<name> .claude/skills/<name> .github/skills/<name> .gitignore
   ```

To rename or remove a skill, rename or delete both symlinks and the
`.gitignore` line as well.

On Windows, turn on Developer Mode and run `git config core.symlinks true`
before step 2. In Git Bash, also run `export MSYS=winsymlinks:nativestrict`,
because `ln -s` copies the folder instead of linking it by default. The hook
reports a copied folder or a plain file in place of a symlink.
