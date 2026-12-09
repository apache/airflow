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

ADR-0020 ([#77771]) defines how a Lang SDK runs a callback once a worker receives it, and leaves out which queue and executor the callback goes to. A task-end SDK function runs in the task's own run and needs no routing. The scheduler or the triggerer sends every other callback: a Dag callback, an interrupted task's callback, and a deadline callback. A worker runs it when `[callbacks] route_dag_processor_callbacks` is on, and the Dag processor runs it otherwise.

[#76303] routes a started task's callbacks to the task's executor and queue, and the rest to the team's default. For a Lang SDK Dag that default may have no coordinator for its language, and the scheduler cannot tell, since `[sdk] queue_to_coordinator` is worker configuration, so #76303 fails these callbacks. ADR-0020's SDK-function deadline callback has the same gap, a sync deadline callback has an `executor` but no queue, and a Python reference always goes where a Python Dag's callback would.

A Python Dag sets a Dag-wide queue and executor through `default_args`, which does not reach its Dag callbacks and which Lang SDKs do not take on. Each SDK has a Dag-level `queue` but no `executor`.

## Decision

1. **A Dag or task SDK function is routed by its callback type.** All SDK functions of one callback type, such as `on_failure_callback`, run together in one runtime run, so they share a queue and an executor, and an SDK function has no queue or executor option of its own. A started task's use the task's queue and executor, as in #76303. A never-started task's use `callback_queue` and `callback_executor`, else the task's queue and executor, since the task's queue may be why it never started. The SDK folds the Dag's `callbackQueue` and `queue` into `callback_queue` when it serializes the Dag (decision 3), so the scheduler reads only the serialized fields. A Dag callback uses `callback_queue` and `callback_executor`. A Python Dag, stub TaskHandlers included, keeps #76303's routing, except that its Dag callbacks use `callback_queue` and `callback_executor` when they are set.
2. **Each SDK adds a Dag-level `executor`.** The SDK copies it into each task that sets none, as it does the Dag's `queue`, so it needs no serialized field.
3. **A Dag can set `callback_queue` and `callback_executor`.** They are new serialized Dag fields, named `callbackQueue` and `callbackExecutor` (or `CallbackQueue` and `CallbackExecutor`) in each SDK, and `callback_queue` and `callback_executor` in Python's `DAG`. When it serializes the Dag, a Lang SDK writes `callback_queue` from `callbackQueue`, else the Dag's `queue`, and `callback_executor` from `callbackExecutor`, else the Dag's `executor`, so an author sets them only to send callbacks elsewhere. Python's `DAG` does not fill them from `default_args`. For a Dag callback, an unset `callback_executor` means the team's default executor.
4. **A Python reference can set its own queue and executor, and otherwise goes to the team's default.** `python.callbackRef` takes `queue` and `executor` for every callback type. It never takes a queue or executor from the task or the Dag, since it needs no coordinator. An unset executor is the team's default, and an unset queue is that executor's default queue. A task-end reference with neither runs on the task's worker (ADR-0020 decision 4). For one with either, the Execution API creates an `ExecutorCallback` when the task's final state arrives. It copies the row's `data`, including ADR-0020's `bundle` false, so the worker does not initialize the Dag's bundle. With routing off the Dag processor runs the other references, and logs a warning when one sets a queue or executor. A reference runs without a coordinator, so the worker needs its packages in its Python environment.
5. **A sync deadline SDK function can set its own queue and executor.** The scheduler sends each alert's callback as its own `ExecutorCallback`, so it can be routed alone. Python's `SyncCallback` gains `queue` beside `executor`, and each SDK's SDK-function alert takes both. Without its own queue it uses `callback_queue`, since it needs the coordinator, and its executor falls back to `callback_executor` only when it sets no queue either, else the team's default, so a queue it picks never pairs with an executor chosen for another queue. Each SDK rejects `executor` on an async deadline callback, which keeps its triggerer `queue`.
6. **A Lang SDK Dag must give every callback that needs its coordinator a queue it sets.** The SDK rejects at build time a Dag SDK function, or a sync deadline SDK function without its own queue, when the Dag has neither `callbackQueue` nor `queue` and every task sets its own queue, since the team's default then may have no coordinator. A Dag whose tasks run on the team's default needs no callback queue, since the coordinator is there. Python references and async deadline callbacks need no coordinator and are not checked.
7. **The callback row carries the resolved queue and executor in its `data`.** The SDK copies `callback_queue` and `callback_executor` into each SDK-function deadline callback, ADR-0020's `DeadlineAlertCallback`, which gains `queue` and `executor`, since `create_from_sdk_def` gets only the callback and not the Dag. The row's `data` gains a `queue` key beside the `executor` key it already has, and a Python reference's `definition` row uses both. Whoever creates the row, the scheduler or the Execution API, applies the fallbacks above and leaves a key unset when nothing sets it, so the executor uses its own default queue.

## Routing rules

Where each callback of a Lang SDK Dag runs, and the queue and executor it gets. `callback_queue` and `callback_executor` already fall back to the Dag's `queue` and `executor` (decision 3). "Team default" is the team's default executor and that executor's default queue. A sync deadline SDK function's executor falls back to `callback_executor` only when it sets no queue of its own. With routing off the Dag processor runs the callback itself, with the coordinator of the Dag importer that claims the file, so no queue or executor applies.

| Callback | Routing | Sent by | Runs in | Queue | Executor |
|---|---|---|---|---|---|
| Task end, SDK function | either | none | the task's runtime run | task's | task's |
| Task end, Python reference without its own queue or executor | either | none | the task's worker, as a normal Python callback | task's | task's |
| Task end, Python reference with its own queue or executor | either | the Execution API, through the executor | a worker, as a normal Python callback | own, else team default | own, else team default |
| Interrupted task or Dag, SDK function | off | the scheduler or the triggerer | the Dag processor, through `execute_callback` | n/a | n/a |
| Interrupted task or Dag, Python reference | off | the scheduler or the triggerer | the Dag processor, as a normal Python callback, with a warning when it sets its own queue or executor | n/a | n/a |
| Interrupted started task, SDK function | on | the scheduler or the triggerer, through the executor | a worker, through `execute_callback` | task's | task's |
| Interrupted never-started task, SDK function | on | the scheduler, through the executor | a worker, through `execute_callback` | `callback_queue`, else task's | `callback_executor`, else task's |
| Dag, SDK function | on | the scheduler, through the executor | a worker, through `execute_callback` | `callback_queue` | `callback_executor` |
| Interrupted task or Dag, Python reference | on | the scheduler or the triggerer, through the executor | a worker, as a normal Python callback | own, else team default | own, else team default |
| Sync deadline, SDK function | either | the scheduler, through the executor | a worker, through `execute_callback` | own, else `callback_queue` | own, else `callback_executor` |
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
    TYPE --> ROW["callback row: queue and executor columns"]
    DL --> ROW
    ROW --> EX["executor"]
    TEAM["team default executor and its default queue"] -->|when still null| EX
```

## Open questions

- How does `callback_queue` relate to the callbacks in other languages of the YAML Dag ADR on references ([#77973])?

## Consequences

- The serialization version moves: the Dag gains `callback_queue` and `callback_executor`, `SyncCallback` gains `queue`, and `DeadlineAlertCallback` gains `queue` and `executor`. ADR-0020's `definition` rows gain `queue` and `executor` keys in `data`.
- A Dag that uses the new fields needs every component upgraded first, since older ones reject unknown Dag and deadline callback fields.
- #76303's Lang SDK guards go. A Python Dag without the new fields routes as it does today.
- A Python reference runs without a coordinator, so it needs its packages in the worker's Python environment.
- The TypeScript, Go and Java callback ADRs add these options and the check of decision 6 once this ADR is accepted.

[#76303]: https://github.com/apache/airflow/pull/76303
[#77973]: https://github.com/apache/airflow/pull/77973
[#77771]: https://github.com/apache/airflow/pull/77771
