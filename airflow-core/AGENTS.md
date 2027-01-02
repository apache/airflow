<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# Airflow core

## Component boundaries

- API Server serves the React UI and handles all client-database interactions.

[Job runners](src/airflow/jobs/AGENTS.md) · [Dag processing](src/airflow/dag_processing/AGENTS.md) · [Core API](src/airflow/api_fastapi/core_api/AGENTS.md) · [Task SDK](../task-sdk/AGENTS.md#worker-communication)

## Database sessions

- In `airflow-core`, functions with a `session` parameter must not call `session.commit()`. Use keyword-only `session` parameters.

## Batch writes

- Bulk `DELETE`/`UPDATE` in the scheduler loop or any synchronous interval task (e.g. `call_regular_interval` callbacks) must be batched with `LIMIT` and committed between batches — never issue a single unbounded bulk write against a user-driven table. Unbounded bulk writes hold row locks for the entire transaction (blocking concurrent writers) and stall the scheduler main loop. Filter columns used by the cleanup must be indexed. Follow the batching pattern in `airflow-core/src/airflow/utils/db_cleanup.py`.
