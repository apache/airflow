<!-- SPDX-License-Identifier: Apache-2.0
     https://www.apache.org/licenses/LICENSE-2.0 -->

# Airflow core

## Component boundaries

- API Server serves the React UI and handles all client-database interactions.

[Job runners](src/airflow/jobs/AGENTS.md) · [Dag processing](src/airflow/dag_processing/AGENTS.md) · [Core API](src/airflow/api_fastapi/core_api/AGENTS.md) · [Task SDK](../task-sdk/AGENTS.md#worker-communication)

## Database sessions

- In `airflow-core`, functions with a `session` parameter must not call `session.commit()`. Use keyword-only `session` parameters.
