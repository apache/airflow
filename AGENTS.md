<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# Working on Apache Airflow

Before starting an issue, check for existing PRs. Read the `AGENTS.md` files along each
path you change. For tests, also read the guidance for the code under test. Follow the
links below when a change crosses directories.

## Find the right guide

| Task | Start here |
| --- | --- |
| Core and database sessions | [Airflow core](airflow-core/AGENTS.md) |
| Scheduling, triggerer or Dag parsing | [Job runners](airflow-core/src/airflow/jobs/AGENTS.md) · [Scheduler batch writes](airflow-core/src/airflow/jobs/AGENTS.md#batch-writes) · [Dag processing](airflow-core/src/airflow/dag_processing/AGENTS.md) |
| API routes | [Core API](airflow-core/src/airflow/api_fastapi/core_api/AGENTS.md) · [Execution API versioning](airflow-core/src/airflow/api_fastapi/execution_api/AGENTS.md#versioning) |
| Dag authoring, worker execution or message formats | [Task SDK](task-sdk/AGENTS.md) · [Supervisor schemas](task-sdk/src/airflow/sdk/execution_time/schema/AGENTS.md) |
| Shared libraries, including `_shared/` links | [Shared code](shared/AGENTS.md) |
| Provider changes | [Provider checklist](providers/AGENTS.md#checklist) · [Provider tests](.agents/skills/airflow-provider-tests/SKILL.md) · [Compatibility tests](contributing-docs/testing/unit_tests.rst#running-the-compatibility-tests-locally) |
| Web UI or CLI | [UI](airflow-core/src/airflow/ui/AGENTS.md) · [CLI guide](contributing-docs/27_cli_implementation_guide.rst) · [Core CLI checks](airflow-core/src/airflow/cli/AGENTS.md) |
| Helm chart | [Chart development](contributing-docs/29_helm_chart_development.rst) · [Helm tests](contributing-docs/testing/helm_unit_tests.rst) |
| CI or developer tools | [Workflows](.github/AGENTS.md) · [Breeze](dev/breeze/AGENTS.md) · [prek hooks](scripts/ci/prek/AGENTS.md) |
| Provider registry | [Website](registry/AGENTS.md) · [Data extraction](registry/AGENTS.md#data-extraction-devregistry) |
| Running or measuring Airflow | [Runtime verification](.agents/skills/airflow-runtime-verification/SKILL.md) · [Performance harness](.agents/skills/airflow-performance-harness/SKILL.md) |

## Boundaries

- Ask before large cross-package refactors, new dependencies with broad impact or destructive data or migration changes.
- Never commit secrets or hand-edit files that have a generator. Destructive Git operations require an explicit request.
- Put reviews, reports and scratch output in `files/` (create it as needed). Temporary scripts go in
  `dev/`, mounted at `/opt/airflow/dev/` in Breeze.
- Write **Dag** in prose. Preserve literal code, commands, paths, config keys and quoted counterexamples.
  Only spell out the name in historical context.

## Commands

Follow the [agent setup guide](contributing-docs/33_agent_assisted_contribution.md#local-setup).
Never run `python`, `pytest` or `airflow` directly on the host. Use Breeze or the workspace
`uv run --project` commands below. If a required Breeze call cannot run, stop and report
the failed call. Do not build a substitute environment.
Before using a local cluster, read the [Kubernetes rules](contributing-docs/testing/k8s_tests.rst#local-clusters-for-agents).
Use only `breeze k8s`. Never use the host's `kubectl`.

Run from the repo root. `<project>` is the package directory containing `pyproject.toml`.
`<target_branch>` is the PR base, usually `main`.

<!-- START generated-commands, please keep comment here to allow auto update -->
- Test a node ID, file or directory with `uv run --project <project> pytest <tests> -xvs`. If system dependencies are missing, retry with `breeze run pytest <tests> -xvs`.
- Run a script with `uv run --project <project> python dev/my_script.py` or the CLI with `breeze run airflow dags list`.
- See [Breeze test commands](dev/breeze/doc/05_test_commands.rst) for full suites and [database tests](contributing-docs/testing/unit_tests.rst#airflow-db-tests) for backend selection.
- `breeze verify` lists [checks for the change](dev/breeze/doc/03_developer_tasks.rst#finding-out-what-ci-will-run-for-your-change). `breeze verify --run` runs them.
- Run `prek run --from-ref <target_branch> --stage pre-commit` separately. See [manual checks](contributing-docs/08_static_code_checks.rst#manual-prek-hooks) before pushing.
- Follow the [mypy instructions](contributing-docs/08_static_code_checks.rst#mypy-checks) for the package you changed.
- Build documentation with `breeze build-docs`.
<!-- END generated-commands, please keep comment here to allow auto update -->

## Architecture Boundaries

Follow the [component boundaries](airflow-core/AGENTS.md#component-boundaries) and the
[worker contract](task-sdk/AGENTS.md#worker-communication) for changes across processes.
Each distribution must declare its dependencies even in the shared uv workspace.
For `uv.lock` conflicts, follow the [rebase instructions](contributing-docs/10_working_with_git.rst#how-to-rebase-pr).

## Security Model

Check the [security model](airflow-core/docs/security/security_model.rst) and
[JWT authentication](airflow-core/docs/security/jwt_token_authentication.rst) before reporting a finding.
Distinguish violations from documented limitations and deployment hardening.

## Coding Standards

- Add an Apache license header to new files. Comment only to preserve non-obvious context.
- Follow the [Python conventions](contributing-docs/05_pull_requests.rst#coding-style-and-best-practices).
  After each Python edit, immediately run `uv run ruff format <file>` and `uv run ruff check --fix <file>`.
- Omit newsfragments for ordinary features, fixes and documentation changes. Before adding one,
  check the [release rules](contributing-docs/18_contribution_workflow.rst#newsfragments) for the affected package. If unsure, leave it out.

## Testing Standards

Cover every changed behavior. Each added test must fail without the change. Avoid unrelated coverage.
Follow the [unit test conventions](contributing-docs/testing/unit_tests.rst#writing-unit-tests) when writing Python tests.

## Commits and PRs

Use [Draft contribution text](.agents/skills/airflow-pr-draft-summary/SKILL.md) for commits, release notes
and GitHub text, and [Publish changes](.agents/skills/airflow-publish-changes/SKILL.md) for remotes and publication.
If skill discovery is unavailable, read the linked files. If either is missing, say which, limit work to
drafts and proposed commands, and request confirmation before any remote change, including Git remote changes.

Drafting does not authorize posting. Push only to the user's fork, never upstream or to `main`.
Never add an agent as commit co-author. Keep required Gen-AI disclosure and message attribution.
Follow the drafting rules for mentions. With Magpie installed, use the
[PR review workflow](contributing-docs/33_agent_assisted_contribution.md#reviewing-pull-requests).
