Graph view drops setup/teardown links through TaskGroup joins

<!-- SPDX-License-Identifier: Apache-2.0 -->

`dag_edges()` removes a setup/teardown relationship from the Graph view's edge list when a TaskGroup dependency replaces it with proxy edges. The replacement edges do not carry `is_setup_teardown`, so the graph data no longer identifies the setup/teardown pair. The underlying task dependency still exists.

Reproduced on `apache/airflow` at `4be0b71f3f87c8bfaa7aff5c069abfe11d7d57d8`, with both SDK and serialized Dags.

Minimal reproduction:

```python
from pprint import pprint

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, TaskGroup
from airflow.utils.dag_edges import dag_edges

with DAG("grouped_setup_teardown", schedule=None) as dag:
    setup = EmptyOperator(task_id="setup").as_setup()
    with TaskGroup("cleanup") as cleanup:
        EmptyOperator(task_id="teardown").as_teardown(setups=setup)
    setup >> cleanup

pprint(dag_edges(dag))
```

Actual result:

```python
[
    {"source_id": "cleanup.upstream_join_id", "target_id": "cleanup.teardown"},
    {"source_id": "setup", "target_id": "cleanup.upstream_join_id"},
]
```

Expected behavior: retain the explicit setup/teardown relationship, including its metadata, alongside the TaskGroup proxy edges:

```python
{"source_id": "setup", "target_id": "cleanup.teardown", "is_setup_teardown": True}
```

Removing `setup >> cleanup` makes that marked edge appear again, even though the task dependency itself is the same. The problem also occurs with group-to-task and group-to-group dependencies, including groups containing ordinary tasks as well as setup/teardown tasks.

The edge builder correctly collects the pair in `setup_teardown_edges`, but subsequently subtracts it through `edges_to_skip` before attaching metadata. Setup/teardown links need to survive this proxy-edge reduction.

---
Drafted-by: Codex (GPT-6) (no human review before posting)
