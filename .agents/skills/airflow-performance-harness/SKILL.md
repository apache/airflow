---
name: airflow-performance-harness
description: Measure a scheduler, executor-path, task heartbeat or triggerer change under load with the performance harness in airflow-core/tests/integration/performance. Use when asked to benchmark, load test or compare the performance of a change to the scheduler, the executors, task scheduling, task heartbeats and the writes they make to task_instance, or the triggerer. Covers creating the base checkout, shaping the load, running the harness in breeze, reading its dashboard, and removing the base checkout afterwards.
---

<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# Measure a change with the performance harness

The harness in [`airflow-core/tests/integration/performance`](../../../airflow-core/tests/integration/performance/README.md)
is a scratch environment, not a test suite. It runs the Airflow processes inside breeze against a
backlog of Dag runs, once with the original code and once with the change, and the comparison is
how long each took plus what the dashboard shows. Read its README first.

## Workflow

1. **Create the base checkout.** The `original_code` test case runs the code of a base checkout in
   `dev/.perf-base`, and `new_code` runs the code of this checkout. Do not edit the code under test for
   the harness: commit or edit the change as usual. Create the base on the host, since `git` does not
   work inside breeze. If the base checkout already exists, the commands move it to the new base
   commit and discard any changes in it:

   ```bash
   base="$(git merge-base HEAD main)"
   if [ -e dev/.perf-base/.git ]; then
     git -C dev/.perf-base checkout --detach --force "$base" && git -C dev/.perf-base clean -fdqx
   else
     git worktree add --detach dev/.perf-base "$base"
   fi
   ```

   If git says that `dev/.perf-base` already exists or is not a git repository, the folder is not a
   worktree: delete it and run the commands again. If git says it is a missing but already registered worktree, run
   `git worktree prune` first.

   Note the base commit: the harness cannot read it from inside breeze, and the results need it.

2. **Shape the load.** Each test function chooses its load at its top, in its `test_*.py` file. Edit the
   numbers there, or override one for a single run with its `PERF_TEST__<NAME>` variable in the
   shell. Start small to check the plumbing, then scale to what the change is about. The README
   says how to change the Dags or the runs.

3. **Run it.** Breeze needs Docker. If breeze cannot run, stop and say which call failed; do not
   build a substitute environment.

   ```bash
   breeze shell --backend postgres --integration otel --integration redis
   # inside the shell
   pytest airflow-core/tests/integration/performance/test_perf.py -s  # or test_running_tasks_perf.py, test_in_flight_runs_perf.py, test_triggerer.py
   ```

   Without a terminal, for example when an agent runs it, add `-s` so that output is not held
   back by pytest's capture. Run a single test case with `-k original_code` or `-k new_code`, and a scenario by its file: `test_perf.py` (scheduler load), `test_running_tasks_perf.py` (many running tasks that heartbeat), `test_in_flight_runs_perf.py` (Dag runs that cannot progress, next to the scheduler load), or `test_triggerer.py` (triggerer load). The
   first run on a machine raises the Postgres connection limit the profile needs, persists it in
   the breeze volume and restarts the container from inside breeze. If the restart is not
   possible, the test fails with the command to run on the host; ask for it and run again.

4. **Read the results.** Progress lines are printed in the terminal every 15 seconds, and the
   elapsed time at the end of each test case; that elapsed time is the headline. `test_triggerer.py`
   also prints the triggerer's numbers at the end of each test case, and those are its headline. The
   "Scheduler performance" dashboard at `http://localhost:23000` says whether the scheduler or the workers
   were the constraint and where a task's time went; a scheduler change should move the
   scheduler's share and leave the workers' alone. Prometheus scrapes every 30 seconds, so a run
   needs several minutes before the rate panels say anything. Report both test cases side by side
   with the load you used, and treat the numbers as invalid if the machine was oversubscribed,
   which shows as the mean running time per task climbing with the load.

   `test_running_tasks_perf.py` is read differently: its numbers are on the `RESULT {...}` line at
   the end of each test case, and the test case fails when more than 1% of the phase 1 heartbeats
   fail, since an overloaded API server makes those numbers meaningless.

5. **Clean up.** Keep scenario changes that the next change can reuse, and commit them as part of the
   change. Remove the base checkout on the host with `git worktree remove dev/.perf-base`.

The test setup isn't meant to run in the CI. The folder is collected only when its path is named
on the pytest command line; do not change `conftest.py` or any workflow to select it. The test
fails when a process dies, a run fails, the environment is missing or a scenario's own check of
its settings or results fails, such as the failed-heartbeat check above; it is not where the
measurement is read.
