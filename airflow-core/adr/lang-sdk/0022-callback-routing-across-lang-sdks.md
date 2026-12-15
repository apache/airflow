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

# ADR-0022: Callback Routing Across Lang SDKs

## Status

Draft.

## Context

ADR-0020 ([#77771]) defines how a Lang SDK runs a callback once a worker receives it, and leaves out which queue and executor the callback goes to. A task-end SDK function runs in the task's own run and needs no routing. The scheduler or the triggerer sends every other callback: a Dag callback, an interrupted task's callback, and a deadline callback. A Dag or interrupted-task callback runs on a worker when `[callbacks] route_dag_processor_callbacks` is on, and in the Dag processor otherwise. A deadline callback always goes to an executor or the triggerer.

[#76303] routes a started task's callbacks to the task's executor and queue, and the rest to the team's default. It fails every callback of a Lang SDK Dag, since nothing can run one before ADR-0020's `execute_callback`. Once that lands, the team's default may still have no coordinator for the Dag's language, and the scheduler cannot tell, since `[sdk] queue_to_coordinator` is worker configuration. ADR-0020's SDK-function deadline callback has the same gap, a sync deadline callback has an `executor` but no queue, and a Python reference always goes where a Python Dag's callback would.

A Python Dag sets a Dag-wide queue and executor through `default_args`, which does not reach its Dag callbacks and which Lang SDKs do not take on. Each SDK has a Dag-level `queue` but no `executor`.

## Decision

1. **A Dag or task SDK function is routed by its callback type.** All SDK functions of one callback type, such as `on_failure_callback`, run together in one runtime run, so they share a queue and an executor, and an SDK function has no queue or executor option of its own. A started task's use the task's queue and executor, as in #76303. A never-started task's use `callback_queue` and `callback_executor`, else the task's queue and executor. A callback that uses the task's executor also gets the task's `executor_config`, as #76303 passes it, and one that uses `callback_executor` gets none, since a Lang SDK task cannot set `executor_config` yet. #76303 keeps them off the task's queue, since that queue may be why the task never started, but it is the only queue known to have the coordinator, so it stays the fallback. The SDK folds the Dag's `callbackQueue` and `queue` into `callback_queue` when it serializes the Dag (decision 3), so the scheduler reads only the serialized fields. A Dag callback uses `callback_queue` and `callback_executor`. A Python Dag, stub TaskHandlers included, keeps #76303's routing.
2. **Each SDK adds a Dag-level `executor`.** The SDK copies it into each task that sets none, as it does the Dag's `queue`, so it needs no serialized field.
3. **A Dag can set `callback_queue` and `callback_executor`.** They are new serialized Dag fields, named `callbackQueue` and `callbackExecutor` (or `CallbackQueue` and `CallbackExecutor`) in each SDK. When it serializes the Dag, a Lang SDK writes `callback_queue` from `callbackQueue`, else the Dag's `queue`, and `callback_executor` from `callbackExecutor`, else the Dag's `executor`, so an author sets them only to send callbacks elsewhere. Python's `DAG` does not take them, and adding them there is left to an AIP. For a Dag callback, an unset `callback_executor` means the team's default executor.
4. **A Python reference can set its own queue and executor, and otherwise goes to the team's default.** `python.callbackRef` takes `queue` and `executor` for every callback type but `on_execute_callback`, whose routed row would be written only after the task ran. Its `callback_defs` entry keeps them as `SyncCallback`'s `executor` and the `queue` decision 5 adds. It never takes a queue or executor from the task or the Dag, since it needs no coordinator. An unset executor is the team's default, and an unset queue is that executor's default queue. A task-end reference with neither runs on the task's worker (ADR-0020 decision 4). For one with either, the Execution API creates an `ExecutorCallback` in the transaction that sets the task's final state, tied to the try that ended, so a routed `on_retry_callback` never describes the next try. It writes ADR-0020's `bundle` false in the callback's `data`, so the worker does not initialize the Dag's bundle, and a `TaskCallbackRequest` for that try, so #76303's callback context endpoint serves the reference the task instance and error. The row waits to be routed, as #76303's routed callbacks do, so only the scheduler reads `[callbacks] route_dag_processor_callbacks`. With routing on it sets the row pending, and the row is queued like a deadline callback on the queue and executor in its `data`. With routing off it hands the row back to the Dag processor, which runs only its `path` with the context of its request and logs a warning, as for a Dag or interrupted-task reference with its own queue or executor. A routed reference sees a finished task instance, unlike ADR-0020's inline ones. The run context leaves routed references out, so the supervisor runs only the rest, and an older supervisor never runs a routed one twice. A reference runs without a coordinator, so the worker needs its packages in its Python environment.
5. **A sync deadline SDK function can set its own queue and executor.** The scheduler sends each alert's callback as its own `ExecutorCallback`, so it can be routed alone. Python's `SyncCallback` gains `queue` beside `executor`, written only when set, so an older component still reads a Python Dag's alert. Each SDK's SDK-function alert takes both, and the SDK resolves the pair when it builds the Dag: an alert that sets a queue uses it, with its own executor or else the team's default, and one that sets neither uses `callback_queue` and `callback_executor`. Each SDK rejects an SDK-function alert that sets `executor` without `queue`, since that executor's default queue may have no coordinator, and rejects `executor` on an async deadline callback, which keeps its triggerer `queue`.
6. **A Lang SDK Dag with an SDK-function Dag or deadline callback must set `callbackQueue` or `queue`.** The SDK rejects at build time a Dag with an SDK-function Dag callback, or an SDK-function sync deadline callback without its own queue, when the Dag sets neither, since the team's default may have no coordinator, and tasks that set only `executor` do not show it. Running Lang SDK tasks on `default` already means mapping `default` to the coordinator, so such a Dag sets `queue` to `default`. Python references and async deadline callbacks need no coordinator and are not checked.
7. **The callback row carries the resolved queue and executor in its `data`.** A row's `data` already has `queue`, which Celery reads, and `executor`, which the scheduler reads through `get_executor_name` to pick the executor. The scheduler resolves a Dag or interrupted-task callback in `_get_callback_target` when it routes the request, from the serialized Dag of the run's version, since #76303 rebuilds a row that never started from its request alone and drops what was written when the row was created. That covers `callback_queue`, `callback_executor` and the queue and executor of a Python reference's `callback_defs` entry. A deadline callback and a routed task-end reference are never rebuilt, so their creator writes the pair: the SDK writes the pair it resolved into each SDK-function deadline callback, ADR-0020's `DeadlineAlertCallback`, which gains `queue` and `executor`, since `create_from_sdk_def` gets only the callback and not the Dag, and the Execution API copies a task-end reference's entry. A key stays unset when nothing sets it, so the team's default executor or the executor's default queue applies.
8. **The Dag processor checks every callback executor.** `_validate_executor_fields` checks `callback_executor`, a `SyncCallback`'s executor and a Python reference's executor as it checks a task's, so a typo fails the import instead of leaving only the scheduler's warning.

## Routing rules

Where each callback of a Lang SDK Dag runs, and the queue and executor it gets. `callback_queue` and `callback_executor` already fall back to the Dag's `queue` and `executor` (decision 3). "Team default" is the team's default executor and that executor's default queue. A sync deadline SDK function uses its own queue with its own executor or the team's default, else `callback_queue` and `callback_executor` (decision 5). With routing off the Dag processor runs the callback itself, with the coordinator of the Dag importer that claims the file, so no queue or executor applies.

| Callback | Routing | Sent by | Runs in | Queue | Executor |
|---|---|---|---|---|---|
| Task end, SDK function | either | none | the task's runtime run | task's | task's |
| Task end, Python reference without its own queue or executor | either | none | the task's worker, as a normal Python callback | task's | task's |
| Task end, Python reference with its own queue or executor | off | the Execution API, then the scheduler hands it back | the Dag processor, as a normal Python callback, with a warning | n/a | n/a |
| Task end, Python reference with its own queue or executor | on | the Execution API, then the scheduler through the executor | a worker, as a normal Python callback | own, else team default | own, else team default |
| Interrupted task or Dag, SDK function | off | the scheduler or the triggerer | the Dag processor, through `execute_callback` | n/a | n/a |
| Interrupted task or Dag, Python reference | off | the scheduler or the triggerer | the Dag processor, as a normal Python callback, with a warning when it sets its own queue or executor | n/a | n/a |
| Interrupted started task, SDK function | on | the scheduler or the triggerer, through the executor | a worker, through `execute_callback` | task's | task's |
| Interrupted never-started task, SDK function | on | the scheduler, through the executor | a worker, through `execute_callback` | `callback_queue`, else task's | `callback_executor`, else task's |
| Dag, SDK function | on | the scheduler, through the executor | a worker, through `execute_callback` | `callback_queue` | `callback_executor` |
| Interrupted task or Dag, Python reference | on | the scheduler or the triggerer, through the executor | a worker, as a normal Python callback | own, else team default | own, else team default |
| Sync deadline, SDK function | either | the scheduler, through the executor | a worker, through `execute_callback` | own, else `callback_queue` | own or team default with its own queue, else `callback_executor` |
| Sync deadline, Python reference | either | the scheduler, through the executor | a worker, as a normal Python callback | own, else team default | own, else team default |
| Async deadline, Python reference | either | the scheduler | the triggerer | own triggerer queue | n/a |

How a queue and an executor reach a callback of a Lang SDK Dag:

```mermaid
flowchart TD
    DAG["Dag queue and executor"] -->|copied when the task sets none| TASK["task queue and executor"]
    TASK --> TI["task instance queue and executor"]
    DAG -->|default| CBQ["callback_queue and callback_executor"]
    SET["callbackQueue and callbackExecutor"] -->|override| CBQ
    TI -->|started task| TYPE["callback type routing"]
    CBQ -->|Dag callback, never-started task| TYPE
    CBQ -->|sync deadline SDK function| DL["deadline routing"]
    OWN["own queue and executor of a Python reference or a deadline callback"] -->|first| ROW
    TYPE -->|resolved when the scheduler routes the request| ROW["callback row: queue and executor data keys"]
    DL --> ROW
    ROW --> EX["executor"]
    TEAM["team default executor and its default queue"] -->|when a key is unset| EX
```

## Open questions

- Should Python's `DAG` take `callback_queue` and `callback_executor`, with the meaning they have for a Lang SDK Dag? That needs an AIP.
- Should a Dag set a `callback_executor_config` once the SDKs let a task set `executor_config`?
- How does `callback_queue` relate to the callbacks in other languages of the YAML Dag ADR on references ([#77973])?

## Consequences

- The serialization version moves: the Dag gains `callback_queue` and `callback_executor`, `SyncCallback` gains `queue`, written only when set, and `DeadlineAlertCallback` gains `queue` and `executor`. A Python reference's `callback_defs` entry is a `SyncCallback`, so it needs no new field. The Execution API's run context leaves routed references out in a new version.
- A Dag that uses the new fields needs every component upgraded first, since older ones reject unknown Dag and deadline callback fields.
- #76303's Lang SDK guards go. Its routing step and `_hand_back_waiting_callbacks` also take the waiting `import_path` rows of routed task-end references, so the Execution API never reads `[callbacks] route_dag_processor_callbacks`. A Python Dag routes as it does today.
- A Python reference runs without a coordinator, so it needs its packages in the worker's Python environment.
- The TypeScript, Go and Java callback ADRs add these options and the check of decision 6 once this ADR is accepted.

[#76303]: https://github.com/apache/airflow/pull/76303
[#77973]: https://github.com/apache/airflow/pull/77973
[#77771]: https://github.com/apache/airflow/pull/77771
