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
Dag. A stub TaskHandler's callbacks fire only when the Dag processor runs them, since the Python
task runner's [`finalize()`][finalize] never runs for it. For the same reason, task instance
listener hooks never fire on a Lang SDK task's own run, and a stub TaskHandler sends no failure or
retry email. Deadline alerts cannot be authored in a Lang SDK.

This ADR fixes the contract every SDK shares. Each SDK records its own spelling in its own ADR:
[TypeScript](../../../ts-sdk/adr/0006-callbacks-and-deadline-alerts-authoring-interface.md),
[Go](../../../go-sdk/adr/0011-callbacks-and-deadline-alerts-authoring-interface.md) and
[Java](../../../java-sdk/adr/0005-callbacks-and-deadline-alerts-authoring-interface.md).

## Decision

1. **A callback is an SDK function or a Python reference.** A Python reference is
   `python.callbackRef(path, kwargs)` from the `python` module that [ADR-0019][adr-0019], assets and
   timetables across Lang SDKs, adds. The sidecar calls it as the callback supervisor calls an
   executor callback today: a function gets `path(**kwargs, context=context)`, with `context` only
   when it accepts one, and a class such as a `BaseNotifier` gets `path(**kwargs)(context)`. Its
   `executor` option is accepted only in a deadline alert, as [`SyncCallback`][synccallback] takes
   it. A callback list can mix both and runs in the order declared. On a task run an exception in a
   callback, `on_execute_callback` included, is logged and swallowed, as in Python. Through
   `execute_callback` the run fails when any callback raised (decision 5).
2. **An SDK writes only the existing callback flags.** It sets `has_on_success_callback` and
   `has_on_failure_callback` on the Dag and
   `has_on_{execute,success,failure,retry,skipped}_callback` on a task. The scheduler checks them
   before it sends a request for an executor event or a task stuck in queued, but not for a
   heartbeat timeout, so a request can arrive for a task with no callables; the runtime then runs
   nothing, as the Dag processor does. No new serialized field is added. The callables stay in the
   runtime, which loads them from its own Dag definition. A stub TaskHandler's callables stay in its
   Python Dag file.
3. **A coordinator launches a callback the way it launches a task.**
   [`BaseCoordinator`][basecoordinator] keeps `execute_task` and gains `execute_callback`. Both
   start the runtime with the same process, comms channel and Python sidecar; only the first message
   differs. Each callback request has its own startup message, all sharing a base, as the Schemas
   section shows. For a Lang SDK Dag the scheduler routes every task callback by the task instance's
   queue and executor, whether or not the task started, instead of the team's default. A Dag
   callback uses the queue and executor of the request's last task instance. A deadline callback
   with an SDK function, and a Dag callback without a last task instance, use the queue and executor
   of the first task in the serialized Dag, since the serialized Dag has no Dag-level queue. The
   worker picks the coordinator for the callback's queue with `[sdk] queue_to_coordinator`, as for a
   task, but only when a Lang SDK importer claims the Dag file. A Python Dag's callback, such as one
   for an interrupted stub TaskHandler on a Lang SDK queue, runs in the Python callback subprocess
   as today. A Python reference deadline callback keeps its own `executor` or `queue`.
4. **The runtime runs a task's callbacks when the task ends.** A task ends when the runtime reports
   its final state. `on_execute_callback` runs before the task function. The state callbacks run
   after the runtime reports the final state, as Python's [`finalize()`][finalize] does, and share
   its `[core] task_success_overtime` window: the supervisor stops the runtime when the window
   passes. Once a final state is reported, the supervisor ignores the runtime's exit code, so a
   callback stopped by the window cannot change the task's state. That is a supervisor change: after
   `SucceedTask` it sends an inferred `failed` today, which the server rejects with a conflict, for
   a Python task too. The supervisor sends `SucceedTask` to the Execution API at once, but
   `TaskState` and `RetryTask` only after the runtime exits, so a failure or retry callback still
   sees the task instance as running. `TaskState` and `RetryTask` gain an optional `error`, the
   message the runtime also passes to its own failure callbacks. A deferred or rescheduled task has
   not ended, so it runs no state callback. For a Python reference the runtime sends
   `RunPythonCallback` to the supervisor, which adds the task instance and Dag run it already holds
   and forwards it to the Python sidecar. The sidecar imports and calls the callable, so no user
   code runs in the supervisor. Every path picks the callbacks from a state with one table:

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
6. **The Python sidecar runs a stub TaskHandler's callbacks, at the runtime's request.** The runtime
   knows it runs a stub TaskHandler, as it does when it sends
   [ADR-0016](0016-mapped-tasks-across-lang-sdks.md)'s `ApplyMap`. Its first message is
   `RunStubTaskStartHooks`, and it waits for the reply before it runs the handler. After it reports
   the final state it sends `RunStubTaskEndHooks` with that state, which picks the callbacks from
   the table in decision 4. On `RunStubTaskStartHooks` the sidecar fires `on_starting`, then loads
   the Python Dag at the run's bundle version and `dag_rel_path`, as [#76303]'s
   `dag_attribute_callbacks` does, finds the stub task and builds the full template context. That
   is the order Python's task runner uses, which fires `on_starting` before it parses the Dag file.
   The import is the one [ADR-0019][adr-0019] already makes for the stub task's assets, shared with
   `ApplyMap`. Each request runs its own callbacks, email and listener hooks. An exception in an
   `on_execute_callback` is logged. When the Dag file does not import or the task is missing, the
   start request fails as Python's task startup does: the supervisor reports `RescheduleTask` while
   the task's reschedule count is below `[workers] missing_dag_retries`, and otherwise the runtime
   exits non-zero, so the task fails and retries apply. Neither path runs the handler, sends
   `RunStubTaskEndHooks` or fires another hook, as Python fires no failed hook and no
   `before_stopping` when its Dag file does not load. A sidecar timeout on the start request also
   ends with a non-zero exit. The supervisor learns the mode only from that first message (decision
   11). Callbacks for an interrupted task and Dag callbacks are unchanged, since the Dag file is
   Python.
7. **A callback gets the context of its task instance and Dag run.** A Python reference's sidecar
   has no Dag or task definition to render from. It builds `ti`, `dag_run`, `run_id`,
   `logical_date`, `ds`, `ts` and their variants, `data_interval_start`, `data_interval_end`, `var`
   and `conn` from the task instance and Dag run, then adds `callback` and, for a Dag callback,
   `reason`, as Python does. It also adds `exception` for a failure or retry callback, which Python
   gives only on the task-end path. A Dag callback without a last task instance has no `ti`. No
   callback gets `task`, `dag` or `params`. An SDK function gets the SDK's `CallbackContext`, which
   follows [ADR-0018](0018-task-execution-context-across-lang-sdks.md)'s shape and stores each
   value once:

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
   a task that ended in the triggerer (decision 5).
8. **A deadline alert takes a built-in reference or a Python reference.** The built-in references
   are Dag run logical date, Dag run queued at, fixed datetime and average runtime. A custom
   reference is `python.deadlineReferenceRef(path, kwargs)`, where `path` names a class a plugin
   registers in [`deadline_references`][deadline_references] and decorates with
   `@deadline_reference`, which sets its evaluation timing. As for the refs of [ADR-0019][adr-0019],
   `kwargs` are constructor arguments, and the parse-time Python sidecar builds the reference and
   stores what [`encode_deadline_reference`][encode_deadline_reference] writes, so the stored form
   matches a Python Dag's. The step also checks the plugin registry, so an unregistered class is an
   import error rather than a later scheduler failure.
9. **Both sync and async deadline callbacks are supported.** A sync callback is an SDK function or
   `python.callbackRef`. An async callback is `python.asyncCallbackRef(path, kwargs, queue)`, which
   runs as a trigger in the triggerer, so it must be Python, and every SDK rejects an SDK function
   there at build time. A Python reference serializes as the existing [`SyncCallback`][synccallback]
   or [`AsyncCallback`][asynccallback], and runs as it does for a Python Dag. The parse-time
   sidecar's `BuildPythonRefs` step of [ADR-0019][adr-0019] builds these envelopes, so their kwargs
   are stored with serde, as `_decode_deadline_callback` expects.
10. **The alert's name identifies an SDK function used as a deadline callback.** The alert must have
    a name unique in its Dag, and a new `ValidateDeadlineAlerts` step in ADR-0019's
    `PRE_VALIDATE_STEPS` makes a missing or repeated name an import error. Its callback serializes
    as a new `DeadlineAlertCallback` (`{alert_name, kwargs}`), so the name reaches
    [`create_from_sdk_def`][create_from_sdk_def], which gets only the callback. That turns it into
    an `ExecutorCallback` with the new fetch method `deadline_alert` and `data = {dag_id,
    deadline_alert_name, kwargs, kwargs_encoding}`. The decoder gets its own allowlist,
    `DEADLINE_CALLBACK_TYPES` plus `DeadlineAlertCallback`, and its own branch, since it requires a
    `path` for every other type. `DEADLINE_CALLBACK_TYPES` stays as it is, since `DeadlineAlert`
    checks it, so a Python Dag cannot use the new type. #76303 gives the running-heartbeat lease and
    serde kwargs only to `import_path` callbacks, so those checks widen to `deadline_alert`, and
    `execute_callback` decodes the kwargs with `decode_callback_kwargs`. The scheduler queues the
    callback like an `import_path` callback, on the queue of decision 3, outside #76303's routing
    rules for `dag_attribute`. On a miss `handle_miss` adds a context under `kwargs["context"]`, as
    for any executor callback; `execute_callback` drops it and reads `dag_run` and `deadline` from
    #76303's callback context endpoint, which gains a deadline variant built from the deadline row
    and its Dag run, since the core API Dag run in `kwargs` does not map to the Execution API one.
    The worker calls `execute_callback`, and the runtime runs the alert's function. If the run's Dag
    no longer has the alert, the callback fails with that reason.
11. **Listeners stay Python.** An SDK has no listener API. For a Lang SDK task the Python sidecar
    runs the task instance hooks (`on_starting`, `on_task_instance_running`,
    `on_task_instance_success`, `on_task_instance_skipped`, `on_task_instance_failed`,
    `before_stopping`) when a listener is registered, and the supervisor sends them without blocking
    its request loop. Every runtime's first message names its mode: `TaskStarted` for a task in a
    Lang SDK Dag, or `RunStubTaskStartHooks` for a stub TaskHandler. On `TaskStarted` the supervisor
    sends `on_starting` and `on_task_instance_running`; it sends the state hook, with the runtime's
    `error` for a failure, when the runtime reports a final state, inside the same
    `task_success_overtime` window as the callbacks, and `before_stopping` when the runtime exits.
    On `RunStubTaskStartHooks` the sidecar fires every hook inside the stub requests, with the stub
    task from the Python Dag (decision 6). No hook fires for an interrupted task: the scheduler fires
    `on_task_instance_failed` through `handle_failure` after a heartbeat timeout or an executor
    event, and no failed hook fires for a task stuck in queued or ended in the triggerer, as for a
    Python task. The [`RuntimeTaskInstance`][runtimetaskinstance] carries a placeholder task built
    from `TaskStarted`, which carries what listeners such as OpenLineage read and the runtime knows
    from its own Dag: task type, owner, `map_index_template`, the declared inlets and outlets, and a
    placeholder Dag with its owner, tags and timetable. The task id and queue come from the task
    instance, and `params` is empty. The sidecar decodes the timetable with core's decoder, since
    OpenLineage drops the START event without one. The supervisor sends `on_task_instance_running`
    after the runtime's batch of declared assets for `NormalizeAssetUris` in [ADR-0019][adr-0019],
    which runs before the handler, so listeners see normalized URIs; a task that declares none gets
    it right after `TaskStarted`. The supervisor sets the task instance's run
    context, so `get_template_context()` returns the Dag run. On success it also passes the outlet
    events from `SucceedTask`. Dag run, asset and import error hooks already fire in the scheduler,
    API server and Dag processor.

    The sidecar still runs one call at a time, listener hooks included, but user code runs under
    its own timeout, a new `[sdk] sidecar_hook_timeout`: each listener hook and each Python callback
    reference. When a hook or callback raises or passes that timeout, the sidecar logs it and moves
    on, so it never fails the task, as a listener or callback error is only logged in Python. The
    supervisor's per-call timeout of [ADR-0019][adr-0019] stays for the other calls. A call that
    carries hooks gets a longer one, which allows for its hooks, and when that passes the supervisor
    logs it and restarts the sidecar instead of failing the task.
12. **A Lang SDK task has no email fields.** Python deprecates the task `email` fields for Airflow 4
    in favor of `SmtpNotifier`, which a Lang SDK Dag can already use as
    `python.callbackRef("airflow.providers.smtp.notifications.smtp.SmtpNotifier", {...})` in a
    failure or retry callback. No SDK adds `email`, and each drops its `email_on_failure` and
    `email_on_retry` fields, which the serializers already omit. Without `email`, the scheduler
    sends no `EmailRequest` for a Lang SDK task. A notifier does not use a custom `[email]
    email_backend`. A stub TaskHandler keeps its email: `RunStubTaskEndHooks` sends it with the stub
    task through [`_send_error_email_notification`][_send_error_email_notification], as
    `finalize()` does.
13. **Some features stay unsupported for now**: an SDK function as an async deadline callback, a
    `VariableInterval` as a deadline alert's interval, which no SDK's duration type can express, and
    a listener written in a Lang SDK.

## Schemas

The supervisor schema adds these models in its next dated version, and each SDK regenerates them.
The startup messages map one to one to the requests `execute_callback` receives. The callback
supervisor accepts the runtime's `RunPythonCallback` beside the client calls of decision 5.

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


class RunPythonCallback(BaseModel):  # runtime to supervisor; the reply is OKResponse or ErrorResponse
    path: str
    kwargs: dict[str, Any] = {}
    error: str | None = None
    type: Literal["RunPythonCallback"] = "RunPythonCallback"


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


class RunStubTaskStartHooks(BaseModel):  # runtime to supervisor; the reply is OKResponse or ErrorResponse
    type: Literal["RunStubTaskStartHooks"] = "RunStubTaskStartHooks"


class RunStubTaskEndHooks(BaseModel):  # runtime to supervisor; the reply is OKResponse or ErrorResponse
    state: TaskInstanceState
    error: str | None = None
    type: Literal["RunStubTaskEndHooks"] = "RunStubTaskEndHooks"
```

`DeadlineInfo` is the `deadline` that `handle_miss` adds to the callback context today.
`AssetProfile` is the Execution API model that `StubTaskAssets` of ADR-0019 also uses.

## Flows

The first flow shows every `execute_callback` run. The others are examples, one per path, with the
fields each message carries. Together they use every model in the Schemas section.

A callback through `execute_callback`: an interrupted task, Dag success or failure, or a deadline
alert with an SDK function. Client calls that the hosting supervisor serves work, and task-scoped
calls are rejected.

```mermaid
sequenceDiagram
    participant SCH as Scheduler
    participant CO as Dag processor or worker
    participant SV as Supervisor
    participant RT as Lang SDK runtime
    participant HP as Python sidecar
    SCH->>CO: TaskCallbackRequest, DagCallbackRequest or ExecutorCallback
    CO->>SV: coordinator.execute_callback(request)
    SV->>RT: start the runtime, as execute_task does
    SV->>RT: TaskCallback, DagCallback or DeadlineCallback StartupDetails
    RT->>RT: find the Dag by dag_id in its own Dag definitions
    RT->>RT: pick the callables by state or deadline_alert_name
    loop each callable, in the order declared
        alt SDK function
            RT->>RT: call it with CallbackContext
        else Python reference
            RT->>SV: RunPythonCallback
            SV->>HP: forward it with the task instance and Dag run
            HP->>HP: import and call the callable, under sidecar_hook_timeout
            HP-->>SV: ok or error
            SV-->>RT: ok or error
        end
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
    participant API as Execution API
    SV->>RT: StartupDetails
    RT->>SV: TaskStarted(task_type, owner, inlets, outlets, dag)
    SV->>HP: on_starting
    RT->>SV: NormalizeAssetUris for the declared assets
    SV->>HP: on_task_instance_running with the placeholder task
    RT->>RT: on_execute callbacks, then the task function
    RT->>SV: SucceedTask
    SV->>API: set the task instance to success
    SV->>HP: on_task_instance_success with outlet events
    RT->>SV: RunPythonCallback(path, kwargs), within task_success_overtime
    SV->>HP: forward it with the task instance and Dag run
    HP-->>SV: ok or error
    SV-->>RT: ok or error
    RT->>SV: exit
    SV->>HP: before_stopping
```

A task that fails or goes up for retry in a Lang SDK Dag, with an SDK function as its failure or
retry callback.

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

A stub TaskHandler. Its callbacks, email and listener hooks all run in the Python sidecar, so the
runtime sends no `RunPythonCallback`.

```mermaid
sequenceDiagram
    participant SV as Supervisor
    participant RT as Lang SDK runtime
    participant HP as Python sidecar
    participant API as Execution API
    SV->>RT: StartupDetails
    RT->>SV: RunStubTaskStartHooks
    SV->>HP: forward it with the task instance and Dag run
    HP->>HP: on_starting
    HP->>HP: load the Python Dag at the run's bundle version and dag_rel_path
    alt the Dag file does not import or the task is missing
        HP-->>SV: error
        alt reschedule count below missing_dag_retries
            SV->>API: RescheduleTask
            SV-->>RT: error
            RT->>SV: exit
        else
            SV-->>RT: error
            RT->>SV: exit non-zero, the task fails and retries apply
        end
    else ok
        HP->>HP: find the stub task and build the full template context
        HP->>HP: on_task_instance_running, on_execute callbacks
        HP-->>SV: ok
        SV-->>RT: ok
        RT->>RT: the handler
        RT->>SV: SucceedTask, TaskState or RetryTask
        RT->>SV: RunStubTaskEndHooks(state, error)
        SV->>HP: forward it
        HP->>HP: callbacks for the state, and the email if failed or up for retry
        HP->>HP: listener success, skipped or failed hook, then before_stopping
        HP-->>SV: ok or error
        SV-->>RT: ok or error
        RT->>SV: exit
        SV->>API: the final state, as in the flows above
    end
```

An interrupted task: a heartbeat timeout with routing on, for a task with an `on_retry_callback`.

```mermaid
sequenceDiagram
    participant SCH as Scheduler
    participant WK as Worker
    participant SV as Supervisor
    participant RT as Lang SDK runtime
    SCH->>SCH: heartbeat timeout, the task goes up for retry
    SCH->>WK: TaskCallbackRequest(task_callback_type=up_for_retry, msg)
    WK->>WK: read the context from the callback context endpoint
    WK->>SV: coordinator.execute_callback(request)
    SV->>RT: TaskCallbackStartupDetails(ti, ti_context, state=up_for_retry, error)
    RT->>RT: on_retry callbacks with CallbackContext
    RT->>SV: exit 0, or non-zero when a callback raised
    SV-->>WK: callback succeeded or failed
```

A failed Dag run with routing off, for a Dag whose `on_failure_callback` lists an SDK function and a
Python reference.

```mermaid
sequenceDiagram
    participant SCH as Scheduler
    participant DP as Dag processor child
    participant SV as Supervisor
    participant RT as Lang SDK runtime
    participant HP as Python sidecar
    SCH->>DP: DagCallbackRequest(is_failure_callback=True, msg)
    DP->>SV: coordinator.execute_callback(request)
    SV->>RT: DagCallbackStartupDetails(dag_run, last_ti, state=failed, reason)
    RT->>RT: the SDK function with a CallbackContext with the Dag run and reason
    RT->>SV: RunPythonCallback(path, kwargs)
    SV->>HP: forward it with the Dag run and last task instance
    HP->>HP: call it with ti, dag_run, reason and the rest of decision 7's context
    HP-->>SV: ok or error
    SV-->>RT: ok or error
    RT->>SV: exit 0, or non-zero when a callback raised
    SV-->>DP: exit code, logged on failure, no state recorded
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
    SCH->>WK: ExecuteCallback with deadline_alert, on the queue of decision 3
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
  - [#76303]'s two Lang SDK guards go: the scheduler's unroutable check and the worker's Dag load
    check, and the scheduler routes Dag and deadline callbacks of a Lang SDK Dag to the queue of
    decision 3;
  - the `deadline_alert` fetch method, `DeadlineAlertCallback` with its own decoder allowlist and
    branch, its `create_from_sdk_def` case, the `ValidateDeadlineAlerts` step, and an
    `ExecutorCallback.__repr__` that does not assume a `path`;
  - the supervisor stops reporting an inferred state after `SucceedTask`, which also fixes a Python
    task stopped by the overtime window, and `TaskState` and `RetryTask` gain an optional `error`;
  - #76303's `import_path` checks for the heartbeat lease and serde kwargs widen to
    `deadline_alert`, and its callback context endpoint gains a deadline variant;
  - the parse-time Python sidecar builds custom deadline references;
  - the Python sidecar runs Python callback references, a stub TaskHandler's callbacks and email,
    and the task instance listener hooks, with user code under the new `[sdk] sidecar_hook_timeout`;
  - a failed stub start request takes Python's startup reschedule path of `[workers]
    missing_dag_retries`.
- The stub TaskHandler's callbacks add no Dag import of their own: they reuse the per-run import
  that [ADR-0019][adr-0019] adds for the stub task's assets.
- A Lang SDK task starts the Python sidecar when a listener is registered, not only for a custom
  XCom backend, so a worker on a Lang SDK queue needs the listener plugins installed.
- This builds on [#76303], and on the Python sidecar process of [ADR-0019][adr-0019] and
  [ADR-0016](0016-mapped-tasks-across-lang-sdks.md).
- Each SDK's `capabilities.yaml` updates `dag-callbacks`, `task-callbacks` and `listeners`, and a
  new `deadline-alerts` capability goes into the compat matrix script and the Language SDKs docs.
- A Lang SDK user who wants task emails uses `SmtpNotifier` as a failure or retry callback, as
  Python recommends. An `email` field can still be added later if users need the `[email]` backend,
  which is easier than removing it from three SDKs.
- An older scheduler, API server or worker rejects a `DeadlineAlertCallback` or the
  `deadline_alert` fetch method, and an older coordinator has no `execute_callback`, whose base
  implementation fails the callback with a reason. A Dag with an SDK-function deadline alert needs
  every component upgraded first.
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
[_send_error_email_notification]: https://github.com/apache/airflow/blob/1974010722dd64c2fdf6b0f29d9ac17c551bf781/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L2331
