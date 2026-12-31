---
name: airflow-runtime-verification
description: Verify a change to Airflow core or the Task SDK against a running Airflow started from the checkout in Breeze. Use when asked to check that a change works in a running Airflow, or to show what a user sees before and after a change. Covers starting an isolated instance without a terminal, driving it through a Dag file, the REST API, the CLI and the UI, keeping the evidence and removing the instance.
---

<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# Verify a change against a running Airflow

Unit tests show that a function returns what the test expects. They do not show that a Dag file is
parsed, scheduled and run, or that the REST API, the CLI and the UI report the result. This skill
starts Airflow from the sources of the current checkout, uses it the way a user does and keeps what
it saw.

It covers `airflow-core` and `task-sdk`. The commands that depend on the changed area live next to
its code (step 1), so a new area gets runtime verification by adding a section there, without
changing this skill. It does not cover providers that need an external service, and it does not
measure speed: use the [performance harness](../airflow-performance-harness/SKILL.md) for that.
It adds to the tests the change needs; it does not replace them. To reproduce a reported issue from
its example code, follow
[`reproducer-conventions.md`](../../../.apache-magpie-overrides/reproducer-conventions.md); use this
skill when the behaviour needs the scheduler, the API server or the UI.

Breeze needs Docker. If Breeze cannot run, stop and say which call failed; do not build a
substitute environment.

## Workflow

Replace `<run>` with a short name for this verification (lowercase letters, digits, dashes). Use a
new `<run>` for every start. Each start generates a unique compose project, and `<web>` is
the host port of its API server, which step 3 prints. The sections that step 1 finds use these
names, plus `<dag_id>` and `<dag_run_id>` for the Dag and the run under test. Run every command
from the root of the checkout under test. The scripts live in [`scripts/`](scripts/) next to this
file; call them by their literal path, so that permission rules and command guards can see what
runs. They need `curl` and `python3` on the host.

Use a local Docker daemon reached through a Unix socket. The scripts validate a single IPv4
loopback port binding and send HTTP requests to `127.0.0.1`.

1. **Find the recipes of the changed area.** Each area keeps its recipe in the
   `## Runtime verification` section of an `AGENTS.md` next to its code. Run this in the worktree of
   the change. It prints every `AGENTS.md` with such a section between a changed file and the root
   of the repository:

   ```bash
   base=$(git merge-base HEAD upstream/main) || { echo "No merge base with upstream/main: run git fetch upstream main" >&2; false; } && {
     changed=$(git diff --name-only "$base"; git ls-files --others --exclude-standard)
     git ls-files --cached --others --exclude-standard '*AGENTS.md' | xargs grep -l '^## Runtime verification$' \
       | while read -r agents_file; do
           if printf '%s\n' "$changed" | grep -q "^${agents_file%AGENTS.md}"; then echo "$agents_file"; fi
         done
   }
   ```

   If it prints nothing, follow the baseline Dag run in
   [`task-sdk/AGENTS.md`](../../../task-sdk/AGENTS.md#runtime-verification), and name in the report
   the changed folders that have no section of their own. A section can name options for the
   start in step 2.

2. **Start Airflow in its own compose project.** Run this as a background command; it keeps running
   until the instance is removed.

   ```bash
   .agents/skills/airflow-runtime-verification/scripts/start.sh <run> --backend postgres --python 3.11
   ```

   It runs `airflow standalone` in its own Breeze project, with the output in
   `files/verify/<run>/standalone.log`. Docker picks the host ports of the instance, so two runs
   never get the same one, and publishes them on `127.0.0.1` only. `airflow standalone` runs the
   API server, the scheduler, the Dag processor and the triggerer with the `LocalExecutor`, with
   the example Dags off and every user an administrator. Use the Python version and the backend
   the task names (`postgres`, `mysql` or `sqlite`); without them the script uses `postgres` and
   `3.11`. It stops with an error on a Python version that Breeze does not support. The start
   does not change the backend and the Python version that Breeze saved for other Breeze commands
   in this checkout. The script sets `ANSWER=no`, which answers the question Breeze asks when the
   CI image is older than the checkout ("Do you want to build the image"): the start goes on with
   the image that exists.

   `instance.env` records the physical checkout path, Docker daemon ID and generated project.
   Every operation must use that same Docker daemon. Runs with the same
   name in separate checkouts get different projects. If checkouts share `files/`, use different
   run names: the scripts refuse an existing run directory and reject another checkout's state.
   A failed start keeps its state so step 7 can remove any partially created resources. Other
   operations reject a run whose start has failed.
   Starting, stopping and `exec.sh` reject `DRY_RUN`: commands must actually run, and cleanup
   must finish before its state is retired.
   Startup forces checkout source mounts and rejects `MAX_TIME` and `USE_AIRFLOW_VERSION`, which
   can replace its command or select released sources.
   Startup also requires Breeze environment initialization. Each command pins its Docker endpoint,
   so image preparation cannot switch it through the default Docker context.
   `START_API_SERVER_WITH_EXAMPLES` is rejected so the verification command starts its own server.
   Lifecycle markers include the generated project name, so a delayed launcher cannot change a
   replacement run's status.
   The state file is published atomically; the health check also waits for its initial creation.
   Standalone and CLI commands use a private Python bytecode cache so another checkout cannot
   supply cached code through Breeze's shared cache volume. The scripts disable uv environment
   file loading so the Breeze shim cannot override the validated settings.
   Custom `files/airflow-breeze-config/environment_variables.env`, `init.sh`, `INIT_SCRIPT_FILE`
   and `BREEZE_INIT_COMMAND` are refused for startup and CLI execution because they can override
   the isolated database or server configuration. Cleanup remains available.

   Save this run's Dag files in `files/verify/<run>/dags/`, which the script creates. Breeze mounts
   `files/` at `/files`. The run's `airflow.env` selects the local `dags-folder` bundle, points it at
   `/files/verify/<run>/dags` and disables example Dags. Both `airflow standalone` and the
   [CLI commands](../../../airflow-core/src/airflow/cli/AGENTS.md#runtime-verification) use this file.

3. **Wait until every component is healthy.** An open port is not enough.

   ```bash
   .agents/skills/airflow-runtime-verification/scripts/wait-healthy.sh <run>
   ```

   It waits up to 300 seconds (a second argument changes that) for `metadatabase`, `scheduler`,
   `triggerer` and `dag_processor` to report healthy, then prints `healthy: http://127.0.0.1:<web>`.
   On a timeout it exits with `1` and prints the end of `standalone.log`, which holds the reason.

4. **Check that the instance runs this checkout.**

   ```bash
   .agents/skills/airflow-runtime-verification/scripts/check-checkout.sh <run>
   ```

   It exits with `1` unless the container of the run publishes port 8080 and mounts `airflow-core`
   of this checkout. It prints `<web>` and the container ID, which changes with every start.
   Repeat the check whenever a result is surprising. The scheduler and the API server load the
   Python sources when they start: after editing `airflow-core/` or `task-sdk/`, remove the
   instance and start it again.

   All scripts that operate on an instance check its recorded checkout. Before using a running
   container, they also check its source mount. Use `scripts/exec.sh <run> -- <bash arguments>`
   for CLI commands, as shown in the area recipes, so they select and check the recorded project.

5. **Drive it the way a user would.** Follow every section that step 1 found. Prove the change on
   the surface the user of the change touches, and read the result back from a second one.

6. **Keep the evidence.** Save what proves the result under `files/verify/<run>/`: the request and
   the response with its status code, the command with its output and exit code, the screenshot.
   This form keeps a command, its output and its exit code together:

   ```bash
   { <command>; echo "exit_code=$?"; } 2>&1 | tee -a files/verify/<run>/commands.log
   ```

   Report the run name, the commit and these paths with the result.

7. **Remove the instance.**

   ```bash
   .agents/skills/airflow-runtime-verification/scripts/stop.sh <run>
   ```

   It checks the source mounts of the project's Airflow containers, including stopped containers,
   then runs `breeze down --project-name <recorded-project> --cleanup-build-cache`. This removes
   that project's containers, network and volumes, including its build cache volume. A failed
   cleanup retains the state for retry. A successful cleanup renames `instance.env` to
   `stopped.env`, so later commands cannot reuse it. The background command from step 2 then exits.
   It may report code 143 when the container is stopped. The Dag files stay with the
   evidence in `files/verify/<run>/`.
   If startup is still provisioning, stop refuses cleanup until the container command begins or
   start exits with a failure. Retry after that, so a delayed start cannot create resources after
   cleanup.

## What counts as proof

- The real user path: a Dag file the Dag processor parsed, a public `/api/v2` route, a real CLI
  command. Not an internal function called from a script, not a direct database write.
- The action and the state after it: the trigger call and the final run state, the `PATCH` and a
  later `GET`.
- A second surface: a run triggered through the API is read back in the CLI or the UI.
- For a before and after claim, two instances from two worktrees (the change and its merge base),
  two run names, two sets of ports, the same Dag file in each run's `dags/` folder and the same commands.
- A step that could not be done is reported as skipped with the reason, never as verified another
  way.

## Pitfalls

- Never run `breeze down` without `--project-name`: it removes the Breeze environment of the whole
  checkout, including its database.
- State written by older versions has no checkout ownership and is refused. Inspect its recorded
  project and all its resources before manually cleaning it with an explicit `--project-name`.
- An interrupted stop can leave `files/verify/<run>/.stopping`. Check that no stop is still running
  before removing that lock directory and retrying. Keep the run's other state files.
- SIGKILL cannot be handled. If it kills startup before `started-<project>` or `failed-<project>`
  is written, confirm
  that all provisioning processes have exited and inspect the recorded project's resources
  before manual cleanup with an explicit `--project-name`.
- Because of `ANSWER=no`, an outdated CI image is not rebuilt. If the start then fails on an
  import, for example `ModuleNotFoundError` for a provider, rebase onto a recent `main` or rebuild
  with `SKIP_SAVING_CHOICES=true breeze ci-image build --python 3.11`.
- In a worktree that never built the CI image for the Python version of the start, Breeze does not
  ask that question. It starts to build the image, unless the image on the machine was built from
  the same sources. This also applies to the worktree of the merge base in a before and after
  check. Run `SKIP_SAVING_CHOICES=true breeze ci-image build --python <version>` once in such a
  worktree, with the version you pass to `start.sh`, before the first start there.
- Every user is an administrator in this instance, so permissions are not exercised, and the
  recipes send no credentials. For a change about authentication or permissions, add
  `--require-login` to `start.sh`. A request without a token then gets `401`, and `trigger-dag.sh`
  stops with an error on that instance. Get a token for one of the users Breeze configures (`admin`,
  `viewer`, `user`, `op`, each with its name as the password) and send it with every request:

  ```bash
  curl -q --noproxy '*' -s -X POST -H 'Content-Type: application/json' http://127.0.0.1:<web>/auth/token \
    -d '{"username": "viewer", "password": "viewer"}'
  curl -q --noproxy '*' -s -H "Authorization: Bearer <access_token>" http://127.0.0.1:<web>/api/v2/dags
  ```

- The Dag processor ignores Breeze's default `files/dags/` and the Dag folders of other verification
  runs. Copy any Dag you want to verify into this run's folder.
- Breeze also writes the task logs to `logs/` in the checkout. Git ignores that folder and
  `breeze down` does not empty it.
