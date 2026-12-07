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

1. **A callback in a Lang SDK Dag is an SDK function or a Python reference.** A Python reference is `python.callbackRef(path, kwargs)` from the `python` module that [ADR-0019][adr-0019], assets and timetables across Lang SDKs, adds. It runs as a plain Python callback, outside the SDK runtime and the Python sidecar, so it starts neither: a function gets `path(**kwargs, context=context)`, with `context` only when it accepts one, and a class such as a `BaseNotifier` gets `path(**kwargs)(context)`, as the callback supervisor calls an executor callback today. Its `executor` option is accepted only in a deadline alert (decision 9), and ADR-0022 widens it. A callback list can mix both. Its SDK functions run in the order declared, in one runtime run, and its Python references run on their own, so the order between the two kinds is not kept. A Python Dag with stub TaskHandlers keeps its Python Dag callbacks (decision 6).
   On a task run an exception in a callback, `on_execute_callback` included, is logged and swallowed, as in Python. Through `execute_callback` the run fails when any callback raised (decision 5).
2. **An SDK writes the existing callback flags, and stores Python references as callback rows.** It sets `has_on_success_callback` and `has_on_failure_callback` on the Dag and `has_on_{execute,success,failure,retry,skipped}_callback` on a task for a slot with any callback. The scheduler checks them before it sends a request for an executor event or a task stuck in queued, but not for a heartbeat timeout, so a request can arrive for a task with no callables; the runtime then runs nothing, as the Dag processor does. The SDK functions stay in the runtime, which loads them from its own Dag definition. A Python reference must be readable without the runtime, so the SDK returns each one in its parse result beside the serialized Dag, and the Dag processor writes it to the existing `callback` table, as [#71214] moves a callback's Dag run into that table's own column. It is a row of a new `definition` type, which no component runs, with `bundle_name` set and `data = {dag_id, dag_version_id, task_id, slot, position, path, kwargs}`, where `task_id` is null for a Dag callback. The rows count toward the Dag version, so changing one makes a new version, and they are deleted with their Dag version. The serialized Dag gains no field, and a deadline alert's Python reference stays in it (decision 9).
3. **`execute_callback` runs a callback outside a task's own run.** [`BaseCoordinator`][basecoordinator] keeps `execute_task` and gains `execute_callback`. Both start the runtime with the same process, comms channel and Python sidecar; only the first message differs. Each callback request has its own startup message, all sharing a base, as the Schemas section shows. Which queue and executor a routed callback goes to is left to [ADR-0022](0022-callback-routing-across-lang-sdks.md), since the scheduler cannot tell which queues have a coordinator for a language. Until it lands, #76303's Lang SDK guards stay, so a routed Dag or task callback of a Lang SDK Dag still fails with a reason. A Python reference is not covered by those guards, since it runs as an `import_path` callback (decision 5).
   The worker picks the coordinator for the queue with `[sdk] queue_to_coordinator`, as for a task, but only when a Lang SDK importer claims the Dag file.

   | Callback | Where it runs | Needs ADR-0022 |
   |---|---|---|
   | Task callback at task end, SDK function | the task's own run | no |
   | Task callback at task end, Python reference | the task's worker, run by the supervisor | no |
   | Task callback of an interrupted task, Dag callback | the Dag processor, with routing off | no |
   | Task callback of an interrupted task, Dag callback, SDK function | a worker, with routing on | yes |
   | Task callback of an interrupted task, Dag callback, Python reference | a worker, with routing on, routed as for a Python Dag | no |
   | Deadline callback, SDK function | a worker | yes |
   | Deadline callback, Python reference | as for a Python Dag | no |

4. **The runtime runs a task's callbacks when the task ends.** A task ends when the runtime reports
   its final state. `on_execute_callback` runs before the task function. The state callbacks run
   after the runtime reports the final state, as Python's [`finalize()`][finalize] does, and share
   its `[core] task_success_overtime` window: the supervisor stops the runtime when the window
   passes. Once a final state is reported, the supervisor ignores the runtime's exit code, so a
   callback stopped by the window cannot change the task's state. The supervisor sends `SucceedTask`
   to the Execution API at once, but `TaskState` and `RetryTask` only after the runtime and the
   task's Python references finish, so a failure or retry callback still sees the task instance as
   running. `TaskState` and `RetryTask`
   gain an optional `error`, the message the runtime also passes to its own failure callbacks. A
   deferred or rescheduled task has not ended, so it runs no state callback. The supervisor runs the
   task's Python references itself, from its task's `definition` rows, which the Execution API
   returns with the run context: `on_execute_callback` ones before it starts the runtime, and the state ones
   after the runtime exits, inside the same window. It runs each in a child process through the
   Python callback supervisor, as a worker runs an `import_path` callback, so no user code runs in
   the supervisor and the sidecar does not start for it. Every path picks the callbacks from a state
   with one table:

   | State | Task callbacks | Dag callbacks |
   |---|---|---|
   | starting (before the task function) | `on_execute_callback` | |
   | `success` | `on_success_callback` | `on_success_callback` |
   | `failed` | `on_failure_callback` | `on_failure_callback` |
   | `up_for_retry` | `on_retry_callback` | |
   | `skipped` | `on_skipped_callback` | |

5. **Every other callback goes through `execute_callback`.** A task is interrupted when the
   scheduler or the triggerer, not the runtime, sets its final state: after a heartbeat timeout, an
   executor event, a task stuck in queued, or a task that ends in the triggerer. For an interrupted
   task, and for Dag success and failure, the scheduler or triggerer sends the same requests it
   sends for a Python Dag. With routing on, the worker runs `execute_callback` under the lifecycle
   #76303 gives a routed callback in `supervise_callback`: the token exchange, the execution
   timeout, the report window the reaper enforces, and the final state report, with the
   coordinator's runtime in place of a Python subprocess. It reads the startup context through
   #76303's callback context endpoint. With routing off, the Dag processor's file processor child,
   not the manager, calls `execute_callback` and fills the startup message from the request's
   `context_from_server`. Both may lack a run context, as for a triggerer request, so `ti_context`
   and `dag_run` are optional in the startup messages, as in #76303. `execute_callback` maps the
   request to a state: `task_callback_type` `up_for_retry` stays, while `failed`, `upstream_failed`
   and an unset value become `failed`, and a `success` request is ignored, as Python ignores it; a
   `DagCallbackRequest`'s `is_failure_callback` becomes `failed` or `success`. The runtime's client
   serves what the hosting callback supervisor serves: #76303's `_CALLBACK_REQUEST_TYPES` for a
   routed task or Dag callback, its five read-only types for a deadline callback, or the Dag
   processor's request types with routing off. Task-scoped calls, such as XCom writes and the task
   state store, are rejected. The runtime exits non-zero when any callback raised or when the Dag,
   task or alert is missing, so with routing on the callback is recorded as failed, as for Python.
   With routing off the Dag processor logs the failure and records no state, as it does for a Python
   Dag.
   For a Lang SDK Dag that request covers the slot's SDK functions. With routing on the scheduler also sends each Python reference of the slot as its own `import_path` `ExecutorCallback`, copied from its `definition` row with the Dag run set, as #71214 sets `dagrun_id`, and routed as #76303 routes a Python Dag's callback of the same slot until ADR-0022 lands. The worker runs it through the Python callback supervisor, which records it as failed when it raises, as for a Python Dag. With routing off the file processor child runs the slot's Python references itself before it calls `execute_callback`, and logs an error.
6. **A stub TaskHandler gets no task callbacks for now.** Its Python Dag keeps its Dag callbacks, which run as for any Python Dag. A task-level callback of a stub TaskHandler would have to be written in the handler's language, which needs a way to declare callbacks on a handler, so it is left out until that API exists. Today the Python callbacks and `email` set on a stub task fire after a heartbeat timeout but not when the handler fails. The Python Dag processor rejects those passed to a stub task itself as an import error, and drops those a stub task gets from `default_args` with a warning.
   A stub task's own run fires no callback, listener hook or email.
7. **A callback gets the context of its task instance and Dag run.** An SDK function gets the SDK's
   `CallbackContext`, which follows [ADR-0018](0018-task-execution-context-across-lang-sdks.md)'s shape
   and stores each value once:

   ```
   CallbackContext
     source    task | dag | deadline
     ti        task callbacks only: ADR-0018's ti, with its nested dagRun
     dagRun    Dag and deadline callbacks only, which have no ti
     error     failure and retry callbacks
     reason    Dag callbacks
     deadline  deadline callbacks: id and deadlineTime
   ```

   One field differs from ADR-0018: `ti.dagRun` is null when the request has no run context, as for
   a task that ended in the triggerer (decision 5). A Python reference runs with no Dag or task
   definition to render from. Its runner builds `ti`, `dag_run`, `run_id`, `logical_date`, `ds`, `ts` and
   their variants, `data_interval_start`, `data_interval_end`, `var` and `conn` from the task
   instance and Dag run, then adds `callback` and, for a Dag callback, `reason`, as Python does. It
   also adds `exception` for a failure or retry callback, which Python gives only on the task-end
   path. A Dag callback without a last task instance has no `ti`. No Python reference gets `task`,
   `dag` or `params`.
8. **A deadline alert takes a built-in reference or a Python reference.** The built-in references
   are Dag run logical date, Dag run queued at, fixed datetime and average runtime. A custom
   reference is `python.deadlineReferenceRef(path, kwargs)` from the `python` module that
   [ADR-0019][adr-0019] adds, where `path` names a class a plugin registers in
   [`deadline_references`][deadline_references] and decorates with `@deadline_reference`, which sets
   its evaluation timing. As for the refs of ADR-0019, `kwargs` are constructor arguments, and the
   parse-time Python sidecar builds the reference and stores what
   [`encode_deadline_reference`][encode_deadline_reference] writes, so the stored form matches a
   Python Dag's. The step also checks the plugin registry, so an unregistered class is an import
   error rather than a later scheduler failure.
9. **Both sync and async deadline callbacks are supported.** A sync callback is an SDK function or `python.callbackRef(path, kwargs, executor)`. An async callback is `python.asyncCallbackRef(path, kwargs, queue)`, which runs as a trigger in the triggerer, so it must be Python, and every SDK rejects an SDK function there at build time. A Python reference serializes as the existing [`SyncCallback`][synccallback] or [`AsyncCallback`][asynccallback], and runs as it does for a Python Dag, with its own `executor` or `queue`. The parse-time sidecar's `BuildPythonRefs` step of ADR-0019 builds these envelopes, so their kwargs are stored with serde, as `_decode_deadline_callback` expects. ADR-0022 adds a `queue` to a sync deadline callback.
10. **The alert's name identifies an SDK function used as a deadline callback.** The alert must have a name unique in its Dag, and a new `ValidateDeadlineAlerts` step in ADR-0019's `PRE_VALIDATE_STEPS` makes a missing or repeated name an import error. Its callback serializes as a new `DeadlineAlertCallback` (`{alert_name, kwargs}`), so the name reaches [`create_from_sdk_def`][create_from_sdk_def], which gets only the callback. That turns it into an `ExecutorCallback` with the new fetch method `deadline_alert` and `data = {dag_id, deadline_alert_name, kwargs, kwargs_encoding}`, which ADR-0022 extends with a queue and an executor. The decoder gets its own allowlist, `DEADLINE_CALLBACK_TYPES` plus `DeadlineAlertCallback`, and its own branch, since it requires a `path` for every other type. `DEADLINE_CALLBACK_TYPES` stays as it is, since `DeadlineAlert` checks it, so a Python Dag cannot use the new type.
    #76303 gives the running-heartbeat lease and serde kwargs only to `import_path` callbacks, so those checks widen to `deadline_alert`, and `execute_callback` decodes the kwargs with `decode_callback_kwargs`. The scheduler routes the callback as ADR-0022 decides, outside #76303's routing rules for `dag_attribute`. On a miss `handle_miss` adds a context under `kwargs["context"]`, as for any executor callback; `execute_callback` drops it and reads `dag_run` and `deadline` from #76303's callback context endpoint, which gains a deadline variant built from the deadline row and its Dag run, since the core API Dag run in `kwargs` does not map to the Execution API one. The worker calls `execute_callback`, and the runtime runs the alert's function.
    If the run's Dag no longer has the alert, the callback fails with that reason.
11. **Listeners stay Python.** An SDK has no listener API. For a task in a Lang SDK Dag the Python
    sidecar runs the task instance hooks (`on_starting`, `on_task_instance_running`,
    `on_task_instance_success`, `on_task_instance_skipped`, `on_task_instance_failed`,
    `before_stopping`) when a listener is registered, and the supervisor sends them without blocking
    its request loop. The runtime's first message is `TaskStarted`. The supervisor then sends
    `on_starting` and `on_task_instance_running`; it sends the state hook, with the runtime's `error`
    for a failure, when the runtime reports a final state, inside the same `task_success_overtime`
    window as the callbacks, and `before_stopping` when the runtime exits. A stub TaskHandler sends
    no `TaskStarted`, so no hook fires for it (decision 6). No hook fires for an interrupted task:
    the scheduler fires `on_task_instance_failed` through `handle_failure` after a heartbeat timeout
    or an executor event, and no failed hook fires for a task stuck in queued or ended in the
    triggerer, as for a Python task. The [`RuntimeTaskInstance`][runtimetaskinstance] carries a
    placeholder task built from `TaskStarted`, which carries what listeners such as OpenLineage read
    and the runtime knows from its own Dag: task type, owner, `map_index_template`, the declared
    inlets and outlets, and a placeholder Dag with its owner, tags and timetable. The task id and
    queue come from the task instance, and `params` is empty. The sidecar decodes the timetable with
    core's decoder, since OpenLineage drops the START event without one. The supervisor sends
    `on_task_instance_running` after the runtime's batch of declared assets for `NormalizeAssetUris`
    in [ADR-0019][adr-0019], which runs before the handler, so listeners see normalized URIs; a task
    that declares none gets it right after `TaskStarted`. The supervisor sets the task instance's
    run context, so `get_template_context()` returns the Dag run. On success it also passes the
    outlet events from `SucceedTask`. Dag run, asset and import error hooks already fire in the
    scheduler, API server and Dag processor.

    The sidecar still runs one call at a time, listener hooks included, but each listener hook runs under its own timeout, a new `[sdk] sidecar_hook_timeout`. When a hook raises or passes that timeout, the sidecar logs it and moves on, so it never fails the task, as a listener error is only logged in Python. The
    supervisor's per-call timeout of ADR-0019 stays for the other calls. A call that carries hooks
    gets a longer one, which allows for its hooks, and when that passes the supervisor logs it and
    restarts the sidecar instead of failing the task.
12. **A Lang SDK task has no email fields.** Python deprecates the task `email` fields for Airflow 4.
    No SDK adds `email`, and each drops its `email_on_failure` and `email_on_retry` fields, which the
    serializers already omit. Without `email`, the scheduler sends no `EmailRequest` for a Lang SDK
    task. A failure or retry callback can send an email itself.
13. **Some features stay unsupported for now**: task callbacks of a stub TaskHandler, an SDK
    function as an async deadline callback, a `VariableInterval` as a deadline alert's interval,
    which no SDK's duration type can express, and a listener written in a Lang SDK.

## Schemas

The supervisor schema adds these models in its next dated version, and each SDK regenerates them.
The startup messages map one to one to the requests `execute_callback` receives.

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
    state: Literal[TaskInstanceState.FAILED, TaskInstanceState.UP_FOR_RETRY]  # from task_callback_type
    error: str | None = None


class DagCallbackStartupDetails(BaseCallbackStartupDetails):  # DagCallbackRequest
    type: Literal["DagCallbackStartupDetails"] = "DagCallbackStartupDetails"
    dag_run: DagRun | None = None
    last_ti: TaskInstance | None = None
    state: Literal[DagRunState.SUCCESS, DagRunState.FAILED]  # from is_failure_callback
    reason: str | None = None


class DeadlineInfo(BaseModel):
    id: UUID
    deadline_time: datetime


class DeadlineCallbackStartupDetails(BaseCallbackStartupDetails):  # ExecutorCallback, deadline_alert
    type: Literal["DeadlineCallbackStartupDetails"] = "DeadlineCallbackStartupDetails"
    dag_run: DagRun
    deadline_alert_name: str
    deadline: DeadlineInfo
    kwargs: dict[str, Any] = {}  # decoded, without the context handle_miss adds


class PlaceholderDag(BaseModel):
    owner: str | None = None
    tags: list[str] = []
    timetable: dict[str, Any]  # the serialized timetable the SDK writes


class TaskStarted(BaseModel):  # runtime to supervisor, first message of a task in a Lang SDK Dag
    task_type: str
    owner: str | None = None
    map_index_template: str | None = None
    inlets: list[AssetProfile] = []  # declared, with raw URIs
    outlets: list[AssetProfile] = []
    dag: PlaceholderDag
    type: Literal["TaskStarted"] = "TaskStarted"
```

`DeadlineInfo` is the `deadline` that `handle_miss` adds to the callback context today.
`AssetProfile` is the Execution API model that `StubTaskAssets` of ADR-0019 also uses.

## Flows

The first flow shows every `execute_callback` run. The others are examples, one per path, with the
fields each message carries. Together they use every model in the Schemas section.

A callback through `execute_callback`: an interrupted task, Dag success or failure, or a deadline
alert with an SDK function. Client calls that the hosting supervisor serves work, and task-scoped
calls are rejected. The slot's Python references run apart, as decision 5 describes.

```mermaid
sequenceDiagram
    participant SCH as Scheduler
    participant CO as Dag processor or worker
    participant SV as Supervisor
    participant RT as Lang SDK runtime
    SCH->>CO: TaskCallbackRequest, DagCallbackRequest or ExecutorCallback, routed as ADR-0022 decides, or in the Dag processor
    CO->>SV: coordinator.execute_callback(request)
    SV->>RT: start the runtime, as execute_task does
    SV->>RT: TaskCallback, DagCallback or DeadlineCallback StartupDetails
    RT->>RT: find the Dag by dag_id in its own Dag definitions
    RT->>RT: pick the callables by state or deadline_alert_name
    loop each SDK function, in the order declared
        RT->>RT: call it with CallbackContext
    end
    RT->>SV: exit 0, or non-zero when a callback raised or the Dag, task or alert is missing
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
    API-->>SV: run context with the task's definition callback rows
    SV->>RT: StartupDetails
    RT->>SV: TaskStarted(task_type, owner, inlets, outlets, dag)
    SV->>HP: on_starting
    RT->>SV: NormalizeAssetUris for the declared assets
    SV->>HP: on_task_instance_running with the placeholder task
    RT->>RT: on_execute callbacks, then the task function
    RT->>SV: SucceedTask
    SV->>API: set the task instance to success
    SV->>HP: on_task_instance_success with outlet events
    RT->>RT: on_success SDK functions, if any
    RT->>SV: exit
    SV->>PC: run the Python reference with the task instance and Dag run, within task_success_overtime
    PC-->>SV: ok, or an error the supervisor logs
    SV->>HP: before_stopping
```

A task that fails or goes up for retry in a Lang SDK Dag.

```mermaid
sequenceDiagram
    participant SV as Supervisor
    participant RT as Lang SDK runtime
    participant HP as Python sidecar
    participant API as Execution API
    SV->>RT: StartupDetails
    RT->>SV: TaskStarted(task_type, owner, inlets, outlets, dag)
    SV->>HP: on_starting, on_task_instance_running
    RT->>RT: on_execute callbacks, then the task function raises
    alt failed
        RT->>SV: TaskState(state=failed, error)
    else up for retry
        RT->>SV: RetryTask(error)
    end
    SV->>SV: hold the state until the runtime exits
    SV->>HP: on_task_instance_failed with the error
    RT->>RT: on_failure or on_retry callbacks with CallbackContext, within task_success_overtime
    RT->>SV: exit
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
    SV->>RT: DagCallbackStartupDetails(dag_run, last_ti, state=failed, reason)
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
    SV->>RT: DeadlineCallbackStartupDetails(dag_run, deadline_alert_name, deadline=DeadlineInfo(id, deadline_time), kwargs)
    RT->>RT: find the alert by deadline_alert_name
    RT->>RT: call its function with a CallbackContext with the Dag run and deadline, and the kwargs
    RT->>SV: exit 0, or non-zero when it raised or the alert is missing
    SV-->>WK: callback succeeded or failed
```

## Consequences

- The core changes are:
  - `BaseCoordinator.execute_callback`, and the models in the Schemas section in the supervisor
    schema, which each SDK regenerates;
  - the Dag processor manager passes a Lang SDK Dag's requests to the file processor child instead
    of dropping them, and the child and `dag_attribute_callbacks` call `execute_callback` instead of
    failing them;
  - [#76303]'s two Lang SDK guards, the scheduler's unroutable check and the worker's Dag load check, stay until ADR-0022 routes a Lang SDK Dag's callbacks;
  - the Python Dag processor rejects a task-level callback or `email` passed to a stub task, and drops one from `default_args` with a warning;
  - the `deadline_alert` fetch method, `DeadlineAlertCallback` with its own decoder allowlist and
    branch, its `create_from_sdk_def` case, the `ValidateDeadlineAlerts` step, and an
    `ExecutorCallback.__repr__` that does not assume a `path`;
  - `TaskState` and `RetryTask` gain an optional `error`. Decision 4 assumes the supervisor no
    longer reports an inferred state after `SucceedTask`, a Python bug fixed in its own PR;
  - #76303's `import_path` checks for the heartbeat lease and serde kwargs widen to
    `deadline_alert`, and its callback context endpoint gains a deadline variant;
  - the parse-time Python sidecar builds custom deadline references;
  - the `definition` callback type, whose rows the Dag processor writes from the SDK's parse result. The Execution API returns a task's rows with its run context, and with routing on the scheduler copies them into `import_path` callbacks for a Lang SDK Dag's routed Python references. It builds on #71214's `dagrun_id`;
  - the Python sidecar runs the task instance listener hooks, each under the new `[sdk] sidecar_hook_timeout`.
- A Lang SDK task starts the Python sidecar when a listener is registered, not only for a custom XCom backend, so a worker on a Lang SDK queue needs the listener plugins. A Python callback reference starts no sidecar, but the worker that runs it needs the packages it imports in its own Python environment.
- This builds on [#76303], and on the Python sidecar process of [ADR-0019][adr-0019].
- Each SDK's `capabilities.yaml` updates `dag-callbacks`, `task-callbacks` and `listeners`, and a
  new `deadline-alerts` capability goes into the compat matrix script and the Language SDKs docs.
- Stub TaskHandler callbacks can be added later, which is easier than removing them from three SDKs. A Python Dag that passes a callback or `email` to a stub task fails to import until its author removes them.
- A stub task fires no listener hooks, so OpenLineage gets no events for it.
- With routing on, a Lang SDK Dag's SDK-function interrupted-task, Dag and deadline callbacks wait for ADR-0022, while its Python references already run. With routing off, the Dag processor runs the first two.
- An older scheduler, API server or worker rejects a `DeadlineAlertCallback` or the
  `deadline_alert` fetch method, and an older coordinator has no `execute_callback`, whose base
  implementation fails the callback with a reason. A Dag with an SDK-function deadline alert needs
  every component upgraded first. So does a Python reference in a task or Dag slot, which needs the
  `definition` callback type.
- The migrator cannot downgrade a new startup message, so `execute_callback` checks the runtime's
  supervisor schema version first. A runtime below the version that adds these models runs no
  callbacks: the coordinator logs a warning and reports success, as for a task with no callables.
  Without this, every heartbeat timeout of a task from an older bundle would start its runtime with
  a message it does not know, since decision 2's heartbeat path does not check the flags. A task run
  on such a runtime also sends no `TaskStarted`, so no listener hook fires for it.
- When a runtime crashes before it reports a final state, the supervisor fails the task itself and
  no callback runs, as when a Python task process crashes. As in Python, a callback can
  run twice if the worker dies after the callback ran but before the state reached the server.
- OpenLineage is partly supported. Its listener sends task START, then COMPLETE or FAIL events, a
  skipped task included, with the Airflow run facets, the declared inlets and outlets, and the
  outlet events. Three parts are missing, since they need a Python operator or Python hooks:
  - operator extractors (`get_openlineage_facets_on_start`, `_on_complete` and `_on_failure`), so
    no input or output datasets beyond the declared ones;
  - hook lineage, since a runtime uses no Python hooks;
  - the `lineage_parent_id` macro and its siblings, which pass the parent run ids to a child job
    such as Spark.

  A runtime call that adds datasets to the sidecar's hook lineage collector, and an SDK helper that
  returns the parent run ids, could close these gaps.

[manager-drop]: https://github.com/apache/airflow/blob/1974010722dd64c2fdf6b0f29d9ac17c551bf781/airflow-core/src/airflow/dag_processing/manager.py#L968
[#71214]: https://github.com/apache/airflow/pull/71214
[#76303]: https://github.com/apache/airflow/pull/76303
[finalize]: https://github.com/apache/airflow/blob/1974010722dd64c2fdf6b0f29d9ac17c551bf781/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L2640
[adr-0019]: https://github.com/apache/airflow/pull/77582
[basecoordinator]: https://github.com/apache/airflow/blob/1974010722dd64c2fdf6b0f29d9ac17c551bf781/task-sdk/src/airflow/sdk/execution_time/coordinator.py#L85
[deadline_references]: https://github.com/apache/airflow/blob/1974010722dd64c2fdf6b0f29d9ac17c551bf781/airflow-core/src/airflow/plugins_manager.py#L924
[encode_deadline_reference]: https://github.com/apache/airflow/blob/1974010722dd64c2fdf6b0f29d9ac17c551bf781/airflow-core/src/airflow/serialization/encoders.py#L340
[synccallback]: https://github.com/apache/airflow/blob/1974010722dd64c2fdf6b0f29d9ac17c551bf781/task-sdk/src/airflow/sdk/definitions/callback.py#L181
[asynccallback]: https://github.com/apache/airflow/blob/1974010722dd64c2fdf6b0f29d9ac17c551bf781/task-sdk/src/airflow/sdk/definitions/callback.py#L145
[create_from_sdk_def]: https://github.com/apache/airflow/blob/1974010722dd64c2fdf6b0f29d9ac17c551bf781/airflow-core/src/airflow/models/callback.py#L237
[runtimetaskinstance]: https://github.com/apache/airflow/blob/1974010722dd64c2fdf6b0f29d9ac17c551bf781/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L236
