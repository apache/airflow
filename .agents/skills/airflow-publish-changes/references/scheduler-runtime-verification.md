<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# Runtime verification of scheduler changes

Unit tests run in one process, mostly against SQLite. Scheduler bugs show up elsewhere: under
concurrency, in the row locking of Postgres and MySQL, with several schedulers, and next to the
regular load of a deployment. A change on the scheduler path therefore ships with a runtime
verification that a reviewer can run again. It reproduces the problem on the base commit, shows
that the change removes it, and shows that the rest of the deployment keeps working.

Building it is substantial work, and it is expected to be: let your agent do most of it.

## When it applies

The diff changes how the scheduler schedules, locks or limits work:

- the scheduler job and its loop: `airflow-core/src/airflow/jobs/`
- the models the scheduler queries or locks, such as `DagModel`, `DagRun`, `TaskInstance`,
  `Backfill`, pools and asset events: `airflow-core/src/airflow/models/`
- dependency checks: `airflow-core/src/airflow/ti_deps/`
- executors and the executor interface: `airflow-core/src/airflow/executors/`
- row locking, transaction boundaries or queries on those tables anywhere else, including API
  endpoints that write to them, for example creating a backfill or triggering a Dag run

A refactor that changes no query, lock or ordering needs only the before/after timing in
[`performance-sensitive-components.md`](performance-sensitive-components.md).

## What the PR includes

1. **A reproduction.** A scenario that shows the problem on the base commit and its absence with
   the change. For a race, run the competing operations concurrently against a running
   deployment, for example concurrent `POST /api/v2/backfills` calls for one Dag, and show the
   wrong state they leave on the base commit. For a performance change, show the numbers.
2. **Regular work alongside.** While the scenario runs, the same deployment keeps running
   scheduled Dag runs, manual triggers and tasks. Show that the change does not stall or slow
   them, compared with the base commit: scheduling delay, scheduler loop duration and task
   throughput.
3. **The scenarios the change can affect.** Say which of these apply, and cover them:
   - one scheduler and several schedulers (HA)
   - Postgres and MySQL; SQLite takes no row locks and runs only one scheduler
   - Dag shapes: many small Dags, large Dags, mapped tasks, long-running and deferrable tasks,
     catchup, `max_active_runs` and pool limits, backfills
   - failures, where the change affects recovery: a scheduler killed mid-loop, a database restart
4. **A recipe.** The commands that set up the environment and run every scenario, and their
   results as a table of base commit against change for each scenario. A reviewer who follows it
   must get the same results. Use breeze for the environment, for example
   `breeze start-airflow --backend postgres` or `--backend mysql`. For a scenario in the harness,
   name the base commit and the test to run: the harness runs it on the base checkout and on the
   change without any edit to the code under test.

## Build on what exists, and converge it

Airflow has several partial performance tools, written at different times:

| Where | What it has |
|---|---|
| `airflow-core/tests/integration/performance/` (the `airflow-performance-harness` skill) | a harness in breeze: scheduler, API server and Celery workers as subprocesses, a backlog of Dag runs, the same load run with the code of a base checkout and with the change, so migrations and model changes can be compared too, a Grafana dashboard |
| `performance/` | a Dag generator with configurable shapes, and workflow configurations |
| `dev/airflow_perf/` | an older scheduler timing script and its Dags |
| `devel-common/src/tests_common/test_utils/perf/perf_kit/` | timing, profiling and query-count helpers |

Each time:

1. Read all of them first, as they stand on the base commit, and reuse what fits. This table is a
   starting point, not a substitute for looking.
2. Add your scenario to the harness as a reusable case, not as a one-off script: its own
   `test_*.py` file with a subclass of `PerformanceHarness`, sizes that `PERF_TEST__*` variables
   can override, and, if it needs a new Dag shape, a Dag file in the `dags/` folder. The harness
   README describes how. When a scenario needs something the harness cannot do yet,
   such as a second scheduler, MySQL, concurrent API calls or killing a process, extend the
   harness so that the next PR can use it.
3. When your scenario overlaps a case in one of the other tools, move that case into the harness
   and remove the duplicate, in the same PR or in a follow-up that the PR links.
4. Say in the PR which existing cases you reused, which you added and which you consolidated.

That way each scheduler PR leaves the harness covering one more scenario, and the separate tools
converge into one performance test framework that anyone can run reproducibly.

The harness stays out of CI, as its README says: the author and the reviewers run it.
