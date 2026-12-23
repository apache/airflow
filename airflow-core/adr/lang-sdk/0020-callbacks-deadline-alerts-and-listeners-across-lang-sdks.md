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

# ADR-0020: Callbacks, Deadline Alerts and Listeners Across Lang SDKs

## Status

Proposed.

## Context

A Lang SDK Dag has no callbacks today. No SDK writes the `has_on_*_callback` flags, the Dag
processor manager [drops][manager-drop] every callback request for a file a Lang SDK importer
claims, and [#76303], which routes Dag processor callbacks to executors, fails them for a Lang SDK
Dag. Task instance listener hooks never fire on a Lang SDK task's own run, since the Python task
runner's [`finalize()`][finalize] never runs for it. Deadline alerts cannot be authored in a Lang
SDK.

This ADR fixes the contract every SDK shares. Each SDK records its own spelling in its own ADR:
[TypeScript](../../../ts-sdk/adr/0006-callbacks-and-deadline-alerts-authoring-interface.md),
[Go](../../../go-sdk/adr/0011-callbacks-and-deadline-alerts-authoring-interface.md) and
[Java](../../../java-sdk/adr/0005-callbacks-and-deadline-alerts-authoring-interface.md).

## Decision

1. **A callback in a Lang SDK Dag is an SDK function or a Python reference.** A Python reference is `python.callbackRef(path, kwargs)` from the `python` module of [ADR-0019][adr-0019]. It runs as a plain Python callback, outside the SDK runtime and the Python sidecar: `path(**kwargs, context=context)` for a function, with `context` only when it accepts one, and `path(**kwargs)(context)` for a class such as a `BaseNotifier`. A function therefore takes the context as a `context` keyword, unlike a Python Dag callback, which gets it positionally. Its `executor` option is accepted only in a deadline alert (decision 9), and ADR-0022 widens it. A callback list can mix both kinds. Its SDK functions run in the declared order in one runtime run, and its Python references run apart, so the order between the two kinds is not kept. On a task run a callback that raises is logged and swallowed, as in Python. Through `execute_callback` it fails the run (decision 5).
2. **An SDK writes the existing callback flags, and stores Python references in the serialized Dag.** It sets the Dag's and each task's `has_on_*_callback` flag for each callback type with any callback, such as `on_failure_callback`. The scheduler does not check the flags for a heartbeat timeout, so a request can arrive for a task with no callables, and the runtime then runs nothing. SDK functions stay in the runtime's own Dag definition, and the run's pinned bundle version fixes their code. A Python reference is not in the bundle, and core must read it without the runtime, so the SDK writes it to a new optional `callback_defs` field of the Dag and of each task, keyed by callback type. Each entry is a [`SyncCallback`][synccallback] in the form a deadline alert stores, which ADR-0019's parse-time sidecar builds, and a list's order is the run order of its references. A changed `path` or `kwargs` changes the Dag hash, so the Dag gets a new version, as a changed deadline alert does. `callback_defs` holds only the callbacks core runs without the runtime, and a Python Dag never writes it.

   For the `daily_report` Dag of the TypeScript example, with `callbackRef("my_plugin.alerts.notify", { channel: "#ops" })` in the Dag's `onSuccessCallback` and an `SmtpNotifier` reference in task `load`'s `onFailureCallback`, the serialized Dag carries these fields, with the others left out:

   ```json
   {
     "dag_id": "daily_report",
     "has_on_success_callback": true,
     "callback_defs": {
       "on_success_callback": [
         {
           "__classname__": "airflow.sdk.definitions.callback.SyncCallback",
           "__version__": 0,
           "__data__": {"path": "my_plugin.alerts.notify", "kwargs": {"channel": "#ops"}, "executor": null}
         }
       ]
     },
     "tasks": [
       {
         "__var": {
           "task_id": "load",
           "has_on_failure_callback": true,
           "callback_defs": {
             "on_failure_callback": [
               {
                 "__classname__": "airflow.sdk.definitions.callback.SyncCallback",
                 "__version__": 0,
                 "__data__": {
                   "path": "airflow.providers.smtp.notifications.smtp.SmtpNotifier",
                   "kwargs": {"to": "oncall@example.com"},
                   "executor": null
                 }
               }
             ]
           }
         }
       }
     ]
   }
   ```

3. **`execute_callback` runs a callback outside a task's own run.** [`BaseCoordinator`][basecoordinator] keeps `execute_task` and gains `execute_callback`, which starts the runtime the same way but sends a startup message per callback request (see Schemas). A worker picks the coordinator with `[sdk] queue_to_coordinator`, and the Dag processor from the Dag importer that claims the Dag file. Where a routed callback runs is left to ADR-0022 ([#78419]). Until it lands, #76303's Lang SDK guards stay, so a routed SDK-function callback fails with a reason. An SDK-function deadline callback always goes to an executor, whatever `route_dag_processor_callbacks` says, so it waits for ADR-0022 in every setup.

4. **The runtime runs a task's callbacks when the task ends.** A task ends when the runtime reports its final state. `on_execute_callback` runs before the task function. The state callbacks run after the final state, within the `[core] task_success_overtime` window of Python's [`finalize()`][finalize]: the supervisor stops the runtime when the window passes and then ignores its exit code. The supervisor sends `SucceedTask` at once, but `TaskState` and `RetryTask` only after the callbacks finish, so a failure or retry callback still sees a running task instance. `TaskState` and `RetryTask` gain an optional `error`. A deferred or rescheduled task has not ended and runs no state callback. The supervisor runs the task's Python references itself, from the task's `callback_defs` that the Execution API returns with the run context, each in a `CallbackSubprocess` it starts itself, so no user code runs in the supervisor. There is no callback row, so it does not use `supervise_callback`, which reports to one. It passes no bundle info, so the child does not initialize the Dag's bundle, and it keeps heartbeating the task instance while a child runs. The child logs into the task's log for that try, and a reference that raises is logged there and does not change the task's state, as in Python's `finalize()`. The run context comes from starting the task instance, which needs the runtime's pid, so the `on_execute_callback` references run after the runtime starts and before the supervisor sends `StartupDetails`. A state's references run after the runtime exits, before the state listener hook and a held `TaskState` or `RetryTask`, since Python's `finalize()` also runs a state callback before its listener hook. Each child gets what is left of the window and is stopped when it passes. Every path picks the callbacks by state:

   | State | Task callbacks | Dag callbacks |
   |---|---|---|
   | starting (before the task function) | `on_execute_callback` | |
   | `success` | `on_success_callback` | `on_success_callback` |
   | `failed` | `on_failure_callback` | `on_failure_callback` |
   | `up_for_retry` | `on_retry_callback` | |
   | `skipped` | `on_skipped_callback` | |

5. **Every other callback goes through `execute_callback`.** That covers an interrupted task, whose final state the scheduler or the triggerer sets, Dag success and failure, and an SDK-function deadline callback (decision 10). They send the same requests as for a Python Dag. A task request whose `task_callback_type` is success is logged and skipped, as the Python Dag processor does, and a null one counts as failed. With routing on a worker runs `execute_callback` for an interrupted task or a Dag under the lifecycle #76303 gives a routed callback, and with routing off the Dag processor's file processor child runs it. A deadline callback always runs on a worker, since `handle_miss` sends it to an executor whatever the routing says. The runtime's client serves what the hosting callback supervisor serves and rejects task-scoped calls such as XCom writes. The runtime exits non-zero when a callback raised or the Dag, task or deadline function is missing, which fails the callback on a worker and is logged in the Dag processor. Python references of the same callback type run apart. With routing on the scheduler, when it first routes the request and before #76303's Lang SDK guard, adds one `import_path` callback per `callback_defs` entry of the Dag or task in the serialized Dag of the request's version, with the Dag run set, as [#71214] sets `dagrun_id`. Each has `bundle` false in its `data`, so its `ExecuteCallback` carries no bundle info and the worker does not initialize the Dag's bundle. Each also copies the request into its `data`, so #76303's callback context endpoint serves it the task instance, error and reason. A request that never started is rebuilt and routed again, and adds no callbacks then, so each reference runs once. With routing off they run in the file processor child.
6. **A `@task.stub` task gets no task callbacks for now.** A task callback of a `@task.stub` task would have to be written in the handler's language, which needs an API to declare callbacks on a handler. Its Python Dag keeps its Dag callbacks. `@task.stub` rejects callbacks and `email` passed to a stub task, which fails the import, and drops those it gets from `default_args` with a warning, the rule ADR-0021 also uses for `retry_policy`. A stub task's own run fires no callback, listener hook or email.
7. **A callback gets the context of its task instance and Dag run.** An SDK function gets the SDK's `CallbackContext`, which follows [ADR-0018](0018-task-execution-context-across-lang-sdks.md)'s shape and stores each value once:

   ```
   CallbackContext
     source    task | dag | deadline
     ti        task callbacks only: ADR-0018's ti, with its nested dagRun
     dagRun    Dag and deadline callbacks only, which have no ti
     error     failure and retry callbacks
     reason    Dag callbacks
     deadline  deadline callbacks: id and deadlineTime
   ```

   Unlike ADR-0018, `ti.dagRun` is null when the request has no run context, as for a task that ended in the triggerer. A Python reference has no Dag or task definition to render from. It gets the context Python builds from the task instance and Dag run, such as `ti`, `dag_run`, `ds`, `var` and `conn`, plus `callback`, `reason` for a Dag callback and `exception` for a failure or retry callback, but no `task`, `dag` or `params`. Unlike in Python, an SDK function's Dag callback gets no `ti` for the Dag run's last task instance.
8. **A deadline alert takes a built-in reference or a Python reference.** The built-in references are Dag run logical date, Dag run queued at, fixed datetime and average runtime. A custom reference is `python.deadlineReferenceRef(path, kwargs)`, where `path` names a class a plugin registers in [`deadline_references`][deadline_references]. The parse-time Python sidecar builds it and stores what [`encode_deadline_reference`][encode_deadline_reference] writes, as for a Python Dag, so an unregistered class is an import error.
9. **Both sync and async deadline callbacks are supported.** A sync callback is an SDK function or `python.callbackRef(path, kwargs, executor)`. An async callback is `python.asyncCallbackRef(path, kwargs, queue)` and runs in the triggerer, so it must be Python. A Python reference serializes as the existing [`SyncCallback`][synccallback] or [`AsyncCallback`][asynccallback], which ADR-0019's parse-time sidecar builds, and runs as for a Python Dag.
10. **An SDK function used as a deadline callback is identified by its qualified name.** Python's `SyncCallback` stores `module.qualname` and does not support a lambda. Likewise the SDK function must be a named function, and each SDK rejects a lambda or an anonymous function when it builds the Dag. Each SDK ADR defines the name, such as `example.com/reports.Escalate` in Go. The callback serializes as a new `DeadlineAlertCallback` (`{path}`), which [`create_from_sdk_def`][create_from_sdk_def] turns into an `ExecutorCallback` with a new `deadline_alert` fetch method, so the worker calls `execute_callback` instead of importing `path`. The decoder accepts the new type without Python's dot-path check, since an SDK name such as Go's can hold a `/`, and Python's `DeadlineAlert` keeps rejecting it, so a Python Dag cannot use it. The runtime loads the Dag and finds the function by `path`, as Python imports it when the callback runs, and the callback fails when no function matches. The alert's `name` stays optional, as in Python. #76303's checks for `import_path` callbacks widen to `deadline_alert`, and its callback context endpoint gains a deadline variant, from which `execute_callback` reads `dag_run` and `deadline`.
11. **Listeners stay Python.** An SDK has no listener API. When a listener is registered, the Python sidecar runs the task instance hooks for a task in a Lang SDK Dag. The runtime's first message is `TaskStarted`, which carries the task's and the Dag's metadata. The supervisor builds a placeholder task for the [`RuntimeTaskInstance`][runtimetaskinstance] from it and from the run context, which holds the declared assets and the Dag's timetable. `on_task_instance_running` fires once the placeholder task exists, the state hook after the task's callbacks, as in Python's `finalize()`, inside the callbacks' window, and `before_stopping` when the runtime exits. For an interrupted task the scheduler fires the failed hook, as for a Python task, and a `@task.stub` task fires none (decision 6). Each hook runs under a new `[sdk] sidecar_hook_timeout`, 5 seconds by default, and a hook that raises or times out is logged and never fails the task. When a call with hooks passes its longer supervisor timeout, the supervisor restarts the sidecar.
12. **A Lang SDK task has no email fields.** Python deprecates the task `email` fields for Airflow 4, so no SDK adds `email`, and each drops `email_on_failure` and `email_on_retry`. A failure or retry callback can send an email itself.
13. **Some features stay unsupported for now**: task callbacks of a `@task.stub` task, an SDK function as an async deadline callback, a `VariableInterval` as a deadline alert's interval, which no SDK's duration type can express, and a listener written in a Lang SDK.

## Schemas

The supervisor schema adds these models in its next dated version, and each SDK regenerates them.
The startup messages map one to one to the requests `execute_callback` receives.
They carry only SDK-function callbacks, since a Python reference never reaches the runtime.

```python
class BaseCallbackStartupDetails(BaseModel):
    dag_rel_path: str
    bundle_info: BundleInfo
    start_date: datetime
    dag_id: str
    run_id: str
    sentry_integration: str


class TaskCallbackStartupDetails(BaseCallbackStartupDetails):  # TaskCallbackRequest
    type: Literal["TaskCallbackStartupDetails"] = "TaskCallbackStartupDetails"
    ti: TaskInstance
    ti_context: TIRunContext | None = None
    state: Literal[
        TaskInstanceState.FAILED, TaskInstanceState.UP_FOR_RETRY
    ]  # from task_callback_type, null as failed
    error: str | None = None


class DagCallbackStartupDetails(BaseCallbackStartupDetails):  # DagCallbackRequest
    type: Literal["DagCallbackStartupDetails"] = "DagCallbackStartupDetails"
    dag_run: DagRun | None = None
    state: Literal[DagRunState.SUCCESS, DagRunState.FAILED]  # from is_failure_callback
    reason: str | None = None


class DeadlineInfo(BaseModel):
    id: UUID
    deadline_time: datetime


class DeadlineCallbackStartupDetails(BaseCallbackStartupDetails):  # ExecutorCallback, deadline_alert
    type: Literal["DeadlineCallbackStartupDetails"] = "DeadlineCallbackStartupDetails"
    dag_run: DagRun
    path: str  # the SDK function's qualified name
    deadline: DeadlineInfo


class PlaceholderDag(BaseModel):
    owner: str | None = None
    tags: list[str] = []


class TaskStarted(BaseModel):  # runtime to supervisor, first message of a task in a Lang SDK Dag
    task_type: str
    owner: str | None = None
    map_index_template: str | None = None
    dag: PlaceholderDag
    type: Literal["TaskStarted"] = "TaskStarted"
```

`DeadlineInfo` is the `deadline` that `handle_miss` adds to the callback context today.

The supervisor takes the placeholder task's inlets and outlets from `TIRunContext.task_assets` (ADR-0019), and the Dag's timetable from a new `TIRunContext.dag_timetable: dict[str, Any] | None`, the stored serialized timetable. `ti_run` sets `dag_timetable` inside the same `is_stub` gate as `task_assets`.

## Flows

The first flow shows every `execute_callback` run. The others are examples, one per path, with the
fields each message carries. Together they use every model in the Schemas section.

A callback through `execute_callback`: an interrupted task, Dag success or failure, or a deadline
alert with an SDK function. Client calls that the hosting supervisor serves work, and task-scoped
calls are rejected. The Python references of the same callback type run apart, as decision 5 describes.

```mermaid
sequenceDiagram
    participant SCH as Scheduler
    participant CO as Dag processor or worker
    participant SV as Supervisor
    participant RT as Lang SDK runtime
    SCH->>CO: TaskCallbackRequest or DagCallbackRequest, routed as ADR-0022 decides or in the Dag processor, or an ExecutorCallback to a worker
    CO->>SV: coordinator.execute_callback(request)
    SV->>RT: start the runtime, as execute_task does
    SV->>RT: TaskCallback, DagCallback or DeadlineCallback StartupDetails
    RT->>RT: find the Dag by dag_id in its own Dag definitions
    RT->>RT: pick the callables by state, or the deadline function by path
    loop each SDK function, in the order declared
        RT->>RT: call it with CallbackContext
    end
    RT->>SV: exit 0, or non-zero when a callback raised or the Dag, task or deadline function is missing
    SV-->>CO: the callback state from the exit code, recorded with routing on
```

A task that succeeds in a Lang SDK Dag, with a Python reference as its success callback.

```mermaid
sequenceDiagram
    participant SV as Supervisor
    participant RT as Lang SDK runtime
    participant HP as Python sidecar
    participant PC as Python callback child
    participant API as Execution API
    SV->>API: start the task instance with the runtime's pid
    API-->>SV: run context with the task's callback_defs, task_assets and dag_timetable
    SV->>RT: StartupDetails
    RT->>SV: TaskStarted(task_type, owner, dag)
    SV->>HP: on_starting
    SV->>HP: on_task_instance_running with the placeholder task
    RT->>RT: on_execute callbacks, then the task function
    RT->>SV: SucceedTask
    SV->>API: set the task instance to success
    RT->>RT: on_success SDK functions, if any
    RT->>SV: exit
    SV->>PC: run the Python reference with the task instance and Dag run, within task_success_overtime
    PC-->>SV: ok, or an error logged in the task's log
    SV->>HP: on_task_instance_success with outlet events
    SV->>HP: before_stopping
```

A task that fails or goes up for retry in a Lang SDK Dag.

```mermaid
sequenceDiagram
    participant SV as Supervisor
    participant RT as Lang SDK runtime
    participant HP as Python sidecar
    participant PC as Python callback child
    participant API as Execution API
    SV->>RT: StartupDetails
    RT->>SV: TaskStarted(task_type, owner, dag)
    SV->>HP: on_starting, on_task_instance_running
    RT->>RT: on_execute callbacks, then the task function raises
    alt failed
        RT->>SV: TaskState(state=failed, error)
    else up for retry
        RT->>SV: RetryTask(error)
    end
    SV->>SV: hold the state until the runtime exits
    RT->>RT: on_failure or on_retry callbacks with CallbackContext, within task_success_overtime
    RT->>SV: exit
    SV->>PC: run the Python references of the state, within what is left of the window
    PC-->>SV: ok, or an error logged in the task's log
    SV->>HP: on_task_instance_failed with the error
    SV->>API: set the task instance to failed or up for retry
    SV->>HP: before_stopping
```

An interrupted task: a heartbeat timeout with routing on, for a task with an `on_retry_callback`.

```mermaid
sequenceDiagram
    participant SCH as Scheduler
    participant WK as Worker
    participant SV as Supervisor
    participant RT as Lang SDK runtime
    SCH->>SCH: heartbeat timeout, the task goes up for retry
    SCH->>WK: TaskCallbackRequest(task_callback_type=up_for_retry, msg), routed as ADR-0022 decides
    WK->>WK: read the context from the callback context endpoint
    WK->>SV: coordinator.execute_callback(request)
    SV->>RT: TaskCallbackStartupDetails(ti, ti_context, state=up_for_retry, error)
    RT->>RT: on_retry callbacks with CallbackContext
    RT->>SV: exit 0, or non-zero when a callback raised
    SV-->>WK: callback succeeded or failed
```

A failed Dag run with routing on.

```mermaid
sequenceDiagram
    participant SCH as Scheduler
    participant WK as Worker
    participant SV as Supervisor
    participant RT as Lang SDK runtime
    SCH->>WK: DagCallbackRequest(is_failure_callback=True, msg), routed as ADR-0022 decides
    WK->>WK: read the context from the callback context endpoint
    WK->>SV: coordinator.execute_callback(request)
    SV->>RT: DagCallbackStartupDetails(dag_run, state=failed, reason)
    RT->>RT: on_failure callbacks with a CallbackContext with the Dag run and reason
    RT->>SV: exit 0, or non-zero when a callback raised
    SV-->>WK: callback succeeded or failed
```

A deadline alert with an SDK function.

```mermaid
sequenceDiagram
    participant SCH as Scheduler
    participant WK as Worker
    participant SV as Supervisor
    participant RT as Lang SDK runtime
    SCH->>SCH: create the Dag run, then a deadline and an ExecutorCallback with deadline_alert
    SCH->>SCH: deadline passed, handle_miss puts a context in kwargs
    SCH->>WK: ExecuteCallback with deadline_alert, routed as ADR-0022 decides
    WK->>WK: execute_callback drops the kwargs context
    WK->>WK: read dag_run and deadline from the callback context endpoint
    WK->>SV: coordinator.execute_callback(request)
    SV->>RT: DeadlineCallbackStartupDetails(dag_run, path, deadline=DeadlineInfo(id, deadline_time))
    RT->>RT: find the deadline function by path
    RT->>RT: call it with a CallbackContext with the Dag run and deadline
    RT->>SV: exit 0, or non-zero when it raised or no function matches path
    SV-->>WK: callback succeeded or failed
```

## Consequences

- The core changes are `BaseCoordinator.execute_callback` with the Schemas models, the `callback_defs` field of the serialized Dag and task, a `bundle` key in a callback's `data` that `ExecuteCallback.make` reads, `DeadlineAlertCallback` with the `deadline_alert` fetch method, an optional `error` on `TaskState` and `RetryTask`, custom deadline references and listener hooks in the Python sidecar with `[sdk] sidecar_hook_timeout`, and the stub task check in `@task.stub`. The Dag serialization version moves for `callback_defs`, and `dag_version_diff.py` maps the Dag's `callback_defs` to the `callback` category and adds the task's to `_DIFF_V1_PUBLIC_TASK_FIELDS`, so a changed reference shows under `callback`. The Execution API's run context gains the task's `callback_defs` and the Dag's `dag_timetable` in a new version. The Dag processor passes a Lang SDK Dag's callback requests to `execute_callback` instead of dropping them. Decision 4 assumes the supervisor no longer reports an inferred state after `SucceedTask`, a Python bug fixed in its own PR.
- This builds on [#76303] and on the Python sidecar of [ADR-0019][adr-0019].
- A worker on a Lang SDK queue needs the listener plugins, since the sidecar starts when a listener is registered, and the packages each Python reference imports.
- Each SDK's `capabilities.yaml` updates `dag-callbacks`, `task-callbacks` and `listeners`, and a new `deadline-alerts` capability goes into the compat matrix and the Language SDKs docs.
- A Python Dag that passes a callback or `email` to a stub task fails to import until its author removes them. Callbacks for `@task.stub` tasks can be added later. A stub task fires no listener hooks, so OpenLineage gets no events for it.
- SDK-function interrupted-task and Dag callbacks wait for ADR-0022 with routing on, and SDK-function deadline callbacks wait for it in every setup, while Python references already run. Until then each SDK's `deadline-alerts` capability covers only Python references.
- A Dag with an SDK-function deadline alert, or a Python reference in a task or Dag callback, needs every component upgraded first. An older coordinator fails `execute_callback` with a reason.
- The migrator cannot downgrade a new startup message, so `execute_callback` checks the runtime's supervisor schema version first. `execute_callback` fails with a reason for an older runtime, as for an older coordinator. On a task run an older runtime runs no callbacks and sends no `TaskStarted`, which the supervisor logs. An older API server sends no `task_assets` or `dag_timetable`, so the placeholder task has no assets and no timetable.
- As in Python, a runtime that crashes before it reports a final state runs no callback, and a callback can run twice if the worker dies before the state reaches the server.
- OpenLineage is partly supported: task START, COMPLETE and FAIL events with the run facets, the declared inlets and outlets, and the outlet events. Operator extractors, hook lineage and the `lineage_parent_id` macros are missing, since they need a Python operator or Python hooks.

[manager-drop]: https://github.com/apache/airflow/blob/1974010722dd64c2fdf6b0f29d9ac17c551bf781/airflow-core/src/airflow/dag_processing/manager.py#L968
[#71214]: https://github.com/apache/airflow/pull/71214
[#76303]: https://github.com/apache/airflow/pull/76303
[#78419]: https://github.com/apache/airflow/pull/78419
[finalize]: https://github.com/apache/airflow/blob/1974010722dd64c2fdf6b0f29d9ac17c551bf781/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L2640
[adr-0019]: https://github.com/apache/airflow/pull/77582
[basecoordinator]: https://github.com/apache/airflow/blob/1974010722dd64c2fdf6b0f29d9ac17c551bf781/task-sdk/src/airflow/sdk/execution_time/coordinator.py#L85
[deadline_references]: https://github.com/apache/airflow/blob/1974010722dd64c2fdf6b0f29d9ac17c551bf781/airflow-core/src/airflow/plugins_manager.py#L924
[encode_deadline_reference]: https://github.com/apache/airflow/blob/1974010722dd64c2fdf6b0f29d9ac17c551bf781/airflow-core/src/airflow/serialization/encoders.py#L340
[synccallback]: https://github.com/apache/airflow/blob/1974010722dd64c2fdf6b0f29d9ac17c551bf781/task-sdk/src/airflow/sdk/definitions/callback.py#L181
[asynccallback]: https://github.com/apache/airflow/blob/1974010722dd64c2fdf6b0f29d9ac17c551bf781/task-sdk/src/airflow/sdk/definitions/callback.py#L145
[create_from_sdk_def]: https://github.com/apache/airflow/blob/1974010722dd64c2fdf6b0f29d9ac17c551bf781/airflow-core/src/airflow/models/callback.py#L237
[runtimetaskinstance]: https://github.com/apache/airflow/blob/1974010722dd64c2fdf6b0f29d9ac17c551bf781/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L236
