<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# Airflow core

For a change under `tests/unit/`, read the guide for the corresponding directory under
`src/airflow/`. For example, scheduler tests use the [job runner guide](src/airflow/jobs/AGENTS.md).

## Component boundaries

- For scheduling and process isolation, see [job runners](src/airflow/jobs/AGENTS.md)
  and [Dag parsing](src/airflow/dag_processing/AGENTS.md).
- The API server serves the UI and mediates database access for clients. Use the
  [Core API guide](src/airflow/api_fastapi/core_api/AGENTS.md) for public and UI routes.
- For the worker HTTP contract, follow [Execution API versioning](src/airflow/api_fastapi/execution_api/AGENTS.md#versioning)
  and the [Task SDK guide](../task-sdk/AGENTS.md#worker-communication).

## Database sessions

Make `session` parameters keyword-only. A function that accepts a session must leave commits
to its caller. See [Database Session Handling](../contributing-docs/05_pull_requests.rst#database-session-handling).

For writes called from the scheduler loop or a synchronous interval callback, follow the
[batching rules](src/airflow/jobs/AGENTS.md#batch-writes) even when the helper lives in
`models/` or another directory.
