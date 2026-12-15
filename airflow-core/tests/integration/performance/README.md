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

# Performance harness

A scratch environment for measuring a scheduler, executor-path or triggerer change under load, inside
breeze. The test starts an API server, Celery workers and a scheduler as its own subprocesses,
creates a backlog of queued Dag runs and measures how long the deployment takes to finish running them,
once with the code of a base checkout (`original_code`) and once with the code of this checkout (`new_code`). While the Dag runs are active,
metrics are captured which can then be examined in Grafana. Apart from the internal Airflow metrics,
there are usage metrics for the scheduler and the workers which are captured and exported by a
`poll_usage.py` script that runs for as long as the services are running.

The test setup isn't meant to run in the CI. The folder is collected only when its path is named on the pytest command line.

## Running it

Create the base checkout on the host, from the root of this checkout. `git` does not work inside
breeze, which does not mount `.git`. If the base checkout already exists, the commands move it to the
new base commit and discard any changes in it:

```bash
base="$(git merge-base HEAD main)"
if [ -e dev/.perf-base/.git ]; then
  git -C dev/.perf-base checkout --detach --force "$base" && git -C dev/.perf-base clean -fdqx
else
  git worktree add --detach dev/.perf-base "$base"
fi
```

If git says that `dev/.perf-base` already exists or is not a git repository, the folder is not a
worktree: delete it and run the commands again. If git says it is a missing but already registered worktree, run `git worktree prune` first.

Then start breeze with Postgres and the two integrations the harness needs, and run the test:

```bash
breeze shell --backend postgres --integration otel --integration redis
pytest airflow-core/tests/integration/performance/test_perf.py
```

Progress lines are printed in the terminal every 15 seconds, and the elapsed time at the end of each test case.
Without a terminal, for example when an agent runs it, add `-s` so that output is not held back
by pytest's capture.

One worktree at a time: the OTel collector, Grafana, Prometheus and Jaeger containers have fixed names,
so a breeze started from another worktree fails with "container name is already in use" until
`breeze down` runs in the first one.

Watch the run from the host: Grafana at <http://localhost:23000>, dashboard "Scheduler
performance"; Jaeger at <http://localhost:26686>; Prometheus at <http://localhost:29090>.

The first run on a machine raises the Postgres connection limit the profile needs, persists it
in the breeze volume and restarts the container from inside breeze. If the restart is not
possible, the test fails with the command to run on the host.

## Comparing new code with the original

Each test function runs twice. `original_code` runs every Airflow process with the code of the base
checkout in `dev/.perf-base`; `new_code` runs them with the code of this checkout. Commit or edit the
change as usual: nothing in the code under test needs to know about the harness.

- Each test case drops the database schema and migrates a new one with its own code, so a change that
  ships a migration, or changes the ORM models or the serialized Dag format, is compared like any other
  change.
- On the base side, `base_site/sitecustomize.py` swaps this checkout's `airflow-core`, `task-sdk` and
  provider source folders on `sys.path` for the base checkout's. Swapping, not adding them in front, keeps
  imports as fast on both sides. Only folders that both checkouts have are swapped: a provider or shared
  library that the change adds still comes from this checkout on the base side, and one that it removes is
  missing there. The harness itself, its Dags and `tests_common` always come from this
  checkout, so both test cases get the same load.
- Database work that goes through the ORM or the serializer, such as creating the Dag runs, runs in
  `harness_db.py` under the test case's code. Keep it to APIs the base commit has too.
- Both sides run in one breeze image. A change to the dependencies (`uv.lock`) runs the base code with the
  new dependencies. An image built from a newer `main` can list a provider that neither checkout has, and
  provider discovery then fails with `ModuleNotFoundError`: rebuild it from this checkout with
  `breeze ci-image build`.
- The harness cannot read the base commit from inside breeze. It prints the base checkout's newest
  migration as a hint; write the base commit next to the results. To compare with another base, run
  the commands that create the base checkout again, with the first line replaced by `base=<commit>`. `PERF_TEST__BASE_DIR` points to
  another folder under `dev/`.
- To compare two variants of an idea, commit one on a scratch branch, check that out as the base, and keep
  the other in this checkout.

How much timings vary depends on the machine. On a desktop with 20 cores, the same code took the same
time within 1% in every test case. On laptops, the test cases drifted 5 to 25%, faster or slower each
time. Before you compare, check the machine: run `-k new_code` twice with a light load, for example
`PERF_TEST__DAG_RUN_COUNT=2`. If the two times differ by more than a few percent, free up the machine or
lower the load before you measure.

To claim a timing gain, measure as [performance-sensitive components](../../../../.agents/skills/airflow-publish-changes/references/performance-sensitive-components.md)
asks: alternate the two sides, `-k original_code` and `-k new_code`, at least three times each, and compare
the medians. Counts, such as the share of HOT updates or the WAL per write, do not depend on the order: one
run of each side is enough for them.

Run a single test case with `-k original_code` or `-k new_code`.

`AIRFLOW__*` variables exported in the shell do not reach the processes, because the test plugin
strips them. Pass `--keep-env-variables` to pytest to keep them.

## Shaping the load

Each test function chooses its load at its top, in its `test_*.py` file. Edit the numbers there, or
override one for a single run with its `PERF_TEST__<NAME>` variable in the shell. The profile is the one
class-level choice, because it sizes the deployment before the database is created.

| Setting               | Default   | Override                   | Effect                                                                 |
|-----------------------|-----------|----------------------------|------------------------------------------------------------------------|
| `dag_run_count`           | `5`       | `PERF_TEST__DAG_RUN_COUNT`           | Queued runs created up front, before the scheduler starts.             |
| `mapped_task_count`   | `20`      | `PERF_TEST__MAPPED_TASK_COUNT`   | Mapped instances per stage, passed to every run in its `conf`.         |
| `timeout_seconds`     | `3600`    | `PERF_TEST__TIMEOUT_SECONDS`     | Give up on a test case after this; unfinished runs compare with nothing.   |
| `profile`             | `dynamic` | `PERF_TEST__PROFILE`             | Concurrency profile, see below.                                        |

The Dag is fixed: a first task producing a list, then nine mapped stages that expand over it,
each depending on the whole previous stage. Only the size of a run changes, through its `conf`.
The total mapped task instances per test case are `dag_run_count * 9 * mapped_task_count`.

## Running task load

`test_running_task_load`, in `test_running_tasks_perf.py`, measures what many running tasks cost the
metadata database. Every running task writes its heartbeat every few seconds, so this is the write path of a
deployment with many long-running tasks. Use it for a change to:

- the heartbeat endpoint, or what it writes;
- an index or a constraint on a column that heartbeats write, such as `last_heartbeat_at` or `updated_at`:
  a heartbeat that changes an indexed column cannot be a HOT update, and the WAL per heartbeat grows
  several times;
- the scheduler's heartbeat-timeout check, which scans the running rows;
- the storage of `task_instance` in general, such as its columns, fillfactor or partitioning.

It seeds running task instances of `perf_running_tasks_dag`, which stays paused so the scheduler never
examines its run, in a pool of their own so they leave every slot to the regular load. It then sends real
`PUT /execution/task-instances/{id}/heartbeat` requests to the API server from `heartbeat_load.py`
processes, with a token per task instance. Run it with:

```bash
pytest airflow-core/tests/integration/performance/test_running_tasks_perf.py -s
```

1. Phase 1 sends heartbeats alone for `PERF_TEST__HEARTBEAT_SECONDS` and reads the Postgres counters of
   `task_instance`: share of HOT updates, WAL per 1,000 heartbeats, index growth.
2. The scheduler's heartbeat-timeout query is timed 20 times, with the test case's code.
3. Phase 2 unpauses `perf_dag` and measures how long its runs take while the heartbeats go on, at a lower
   rate: the `perf_dag` tasks call the same API server and share the CPUs with the senders.

The test case ends with a `RESULT {...}` line. The rate does not change the share of HOT updates or the WAL
per heartbeat, so a laptop can show those well below production rates. Keep the rate below what the API
server answers: the test fails after phase 1 when more than 1% of the heartbeats fail, since an overloaded
server makes every number meaningless. On a laptop, 500 per second is a safe start. The warm-up takes
`running_count / rate` seconds, and the warm-up plus `window_seconds` must stay under 5 minutes, Postgres'
default checkpoint interval; the test fails before it starts otherwise. A timed checkpoint inside the window
would add full page images to its WAL.

| Setting                 | Default | Override                          | Effect                                                  |
|-------------------------|---------|-----------------------------------|---------------------------------------------------------|
| `running_count`         | `20000` | `PERF_TEST__RUNNING_TASK_COUNT`   | Running task instances that heartbeat.                  |
| `finished_count`        | `0`     | `PERF_TEST__FINISHED_TASK_COUNT`  | Finished task instances next to them, for the timeout check. |
| `rate`                  | `500`   | `PERF_TEST__HEARTBEAT_RATE`       | Heartbeats per second, over all senders.                |
| `window_seconds`        | `120`   | `PERF_TEST__HEARTBEAT_SECONDS`    | Length of phase 1.                                      |
| `rate_with_load`        | `200`   | `PERF_TEST__HEARTBEAT_RATE_WITH_LOAD` | Heartbeats per second in phase 2, next to `perf_dag`. |
| `sender_count`          | `4`     | `PERF_TEST__HEARTBEAT_SENDERS`    | `heartbeat_load.py` processes sharing the rate.         |

`perf_dag` in phase 2 takes `PERF_TEST__DAG_RUN_COUNT` and `PERF_TEST__MAPPED_TASK_COUNT`, as above.

## In-flight Dag run load

`test_in_flight_run_load`, in `test_in_flight_runs_perf.py`, measures what the scheduler spends on Dag runs
that cannot progress: runs whose unfinished task instances are all scheduled, queued, running or deferred,
such as runs waiting on deferrable sensors or long-running tasks. The scheduler examines the running Dag runs
in turns, `[scheduler] max_dagruns_per_loop_to_schedule` (20) per loop, least recently examined first, so
these runs take turns from the runs that can progress, and the cost of examining them sets how long a loop
takes. Use it for a change to how the scheduler picks the Dag runs to examine or to what an examination
reads. `test_perf.py` does not show this: a `perf_dag` run always has task instances waiting for the
previous stage, until its last one.

It creates runs of `perf_in_flight_dag`, independent tasks with empty bodies, sets them running and their task
instances deferred, with no trigger behind them and no triggerer, so they stay that way and never use a
worker. It then measures how long the `perf_dag` backlog takes next to them. Run it with:

```bash
pytest airflow-core/tests/integration/performance/test_in_flight_runs_perf.py -s
```

| Setting                | Default | Override                           | Effect                                                   |
|------------------------|---------|------------------------------------|----------------------------------------------------------|
| `in_flight_run_count`  | `1000`  | `PERF_TEST__IN_FLIGHT_RUN_COUNT`   | Running `perf_in_flight_dag` runs, all task instances deferred. |
| `TASK_COUNT`           | `50`    | `PERF_TEST__IN_FLIGHT_TASK_COUNT`  | Task instances per in-flight run, set in `dags/perf_in_flight_dag.py`. |

`perf_dag` takes `PERF_TEST__DAG_RUN_COUNT` and `PERF_TEST__MAPPED_TASK_COUNT`, as above. The dashboard's
scheduler loop duration and scheduler CPU show the cost per loop.

## The triggerer load

`test_triggerer.py` loads the triggerer instead of the scheduler, with one or more `airflow triggerer`
processes next to the deployment above. Its Dags are in `trigger_dags/`, a folder of their own because
`create_runs` serializes every Dag in its folder:

- `perf_trigger_dag`: 50 deferred tasks per run. The scheduler defers them without a worker
  (`start_from_trigger`), their triggers are due evenly over a window after the run started, and they resume
  on a worker.
- `perf_deadline_dag`: a 400-task Dag whose runs miss a deadline while a deferred task holds them, so each
  run runs one callback in the triggerer.
- `perf_asset_watcher_dag`: 200 asset watchers. The test creates the files they watch, so each fires once.

| Setting                  | Default | Override                             | Effect                                                         |
|--------------------------|---------|--------------------------------------|----------------------------------------------------------------|
| `dag_run_count`          | `40`    | `PERF_TEST__DAG_RUN_COUNT`           | Runs of `perf_trigger_dag`, 50 deferred tasks each.            |
| `deadline_dag_run_count` | `20`    | `PERF_TEST__DEADLINE_DAG_RUN_COUNT`  | Runs of `perf_deadline_dag`, one deadline callback each.       |
| `fire_after_seconds`     | `60`    | `PERF_TEST__FIRE_AFTER_SECONDS`      | When the first trigger of a run is due, after the run started. |
| `fire_window_seconds`    | `120`   | `PERF_TEST__FIRE_WINDOW_SECONDS`     | The window over which a run's triggers are due.                |
| `timeout_seconds`        | `3600`  | `PERF_TEST__TIMEOUT_SECONDS`         | Give up on a test case after this.                             |
| `triggerer_count`        | `1`     | `PERF_TEST__TRIGGERER_COUNT`         | Triggerer processes; class-level, like the profile.            |

At the end of each test case it prints when every deferred task had a triggerer, how long after its
trigger was due each task resumed, the triggerers' CPU time and peak memory, and the statements the
triggerers ran against the metadata DB with their execution time and the slowest ones. The statements
come from `pg_stat_statements`: the triggerers connect as their own database role, `perf_triggerer`, so the
scheduler's and the API server's statements are not counted. The first run loads `pg_stat_statements`,
which restarts Postgres like raising the connection limit does. The dashboard shows the triggerers' CPU and
memory next to the other processes.

## Adjusting the harness

- The load: edit the numbers at the top of the test function, or override them in the shell. A number that
  shapes a Dag, such as `TASK_COUNT` in `dags/perf_in_flight_dag.py`, is read by the Dag file: change its
  default there, or override it in the shell.
- The Dags, the runs or their `conf`: add a scenario in its own `test_*.py`, as a class that subclasses
  `PerformanceHarness` from `harness.py`. Its test functions take the `code_under_test` fixture, create
  their runs with `create_runs` and start the processes with `start_deployment`. `test_perf.py` is the
  smallest example, `test_running_tasks_perf.py` a larger one, and `test_in_flight_runs_perf.py` one that
  changes the database before the processes start.
- Database work that must match a side's schema: a script run with `run_with_code`, like `harness_db.py`.
- The shape: add a Dag file in `dags/` that reads its sizes from `params`, or from the environment when a
  size sets the Dag's tasks, as `dags/perf_in_flight_dag.py` does. `create_runs` serializes every Dag in the
  folder. Keep task bodies empty, or the run turns into a worker throughput test.
- A new kind of load or measurement: keep it in its own module, so the next scenario can reuse it, like
  `running_tasks.py` (seeded running tasks, the heartbeat senders) and `db_stats.py` (Postgres counters
  of any table: HOT updates, dead rows, index growth, WAL).

## Profiles

`dynamic` checks the available CPU cores and sets the required configs based on the machine size.

`custom` is the `custom` entry of `PROFILES` in `harness.py`. Fill in what the machine or the experiment needs
and select it with `profile = "custom"` or `PERF_TEST__PROFILE=custom`.
The current values set all configs at their Airflow default.
