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

# 11. Callbacks and deadline alerts authoring interface

Date: 2026-11-26

## Status

Proposed.

## Context

The shared contract for callbacks, deadline alerts and listeners is in
[`airflow-core/adr/lang-sdk/0020`](../../airflow-core/adr/lang-sdk/0020-callbacks-deadline-alerts-and-listeners-across-lang-sdks.md).
This ADR records the Go spelling of it. Listeners have no Go API.

## Decision

1. **Callbacks are `DagSpec` and `TaskSpec` fields of type `[]airflow.Callback`.** `DagSpec` gets
   `OnSuccessCallback` and `OnFailureCallback`; `TaskSpec` gets `OnExecuteCallback`,
   `OnSuccessCallback`, `OnFailureCallback`, `OnRetryCallback` and `OnSkippedCallback`.
   `internal/genspec` adds them as hand-written fields, since the schema keys are the
   `has_on_*_callback` flags, which the serializer sets when a field is non-empty.
2. **A callback is an `airflow.CallbackFunc` or a `python.CallbackRef`.** A `CallbackFunc` takes an
   `airflow.CallbackContext`, which embeds `context.Context` and gives the client, the logger and
   the callback's details in core ADR-0020's shape, which follows ADR-0018. `TaskInstance()`
   returns the task instance and whether there is one, since only a task callback has one; its
   nested `DagRun` is nil when the request has no run context, as for a task that ended in the
   triggerer, and then its `MaxTries` is 0 and its `Params` is empty. `DagRun()` does the same for a
   Dag or deadline callback. `DagID()` and `RunID()` are always set. A returned error or a panic
   is logged; through `execute_callback` it also fails the run. There the client serves what the
   callback supervisor serves (core ADR-0020 decision 5), and task-scoped calls such as XCom writes
   and the task state store return an error. The missed deadline is `MissedDeadline()`, since
   `Deadline()` belongs to the embedded `context.Context`, and the error message is
   `ErrorMessage()`, so the context does not satisfy `error`.
3. **`DagSpec.Deadline` takes `[]airflow.DeadlineAlert`.** Built-in references come from the
   `deadline` package, and a custom reference is `python.DeadlineReferenceRef`. Each built-in
   reference stores the `evaluation_timing` of core ADR-0020 decision 8. `Interval` is a
   `time.Duration`. An alert's `CallbackFunc` must be a named function, since the runtime finds it
   by its `runtime.FuncForPC` name, such as `example.com/reports.Escalate` (core ADR-0020 decision
   10). The SDK accepts only a top-level function, whose name after the last `/` is
   `package.Function`, and rejects any other name at registration, such as a closure
   (`main.newDag.func1.1`) or a method value (`-fm`). `Name` is optional.
4. **One `airflow.Callback` interface covers every callback.** A `CallbackFunc`, `python.CallbackRef`
   and `python.AsyncCallbackRef` all implement it. It has one exported method, since a type in
   another package cannot implement an unexported one. The SDK rejects at registration a
   `python.AsyncCallbackRef`, or the `Executor` option of `python.CallbackRef`, outside a deadline
   alert. It also rejects a `kwargs` value that is not plain JSON, which core ADR-0020 decision 2
   requires, and writes the stored callback itself.
5. **`TaskSpec` drops `EmailOnFailure` and `EmailOnRetry`.** Core ADR-0020 adds no task email, so
   the fields would never take effect. A failure or retry email is
   `python.CallbackRef("airflow.providers.smtp.notifications.smtp.SmtpNotifier", ...)`.

## Signatures

```go
// package airflow
type Callback interface{ CallbackJSON() map[string]any }   // a CallbackFunc returns nil
type CallbackFunc func(ctx CallbackContext) error          // implements Callback

type CallbackSource string

const (
    SourceTask     CallbackSource = "task"
    SourceDag      CallbackSource = "dag"
    SourceDeadline CallbackSource = "deadline"
)

type DeadlineInfo struct {
    ID           string
    DeadlineTime time.Time
}

type CallbackContext struct{ context.Context /* unexported fields */ }
func (c CallbackContext) Client() sdk.Client
func (c CallbackContext) Logger() *slog.Logger
func (c CallbackContext) Source() CallbackSource
func (c CallbackContext) DagID() string                          // always set
func (c CallbackContext) RunID() string                          // always set
func (c CallbackContext) TaskInstance() (TaskInstance, bool)     // task callbacks: ADR-0018's ti, whose DagRun can be nil, MaxTries 0 and Params empty
func (c CallbackContext) DagRun() (DagRun, bool)                 // Dag and deadline callbacks
func (c CallbackContext) ErrorMessage() string                   // failure and retry callbacks
func (c CallbackContext) Reason() string                         // Dag callbacks
func (c CallbackContext) MissedDeadline() (DeadlineInfo, bool)   // deadline callbacks

// New DagSpec and TaskSpec fields. The other fields stay as they are.
type DagSpec struct {
    OnSuccessCallback []Callback
    OnFailureCallback []Callback
    Deadline          []DeadlineAlert
}
type TaskSpec struct {
    OnExecuteCallback []Callback
    OnSuccessCallback []Callback
    OnFailureCallback []Callback
    OnRetryCallback   []Callback
    OnSkippedCallback []Callback
    // EmailOnFailure and EmailOnRetry are removed.
}

type DeadlineReference interface{ DeadlineReferenceJSON() map[string]any }
type DeadlineAlert struct {
    Name      string              // optional
    Reference DeadlineReference
    Interval  time.Duration
    Callback  Callback            // a named CallbackFunc, python.CallbackRef or python.AsyncCallbackRef
}

// package deadline
type AverageRuntimeOptions struct{ MaxRuns, MinRuns int }   // 0 takes Python's default
func DagRunLogicalDate() airflow.DeadlineReference
func DagRunQueuedAt() airflow.DeadlineReference
func DagRunExecutionStarted() airflow.DeadlineReference
func FixedDatetime(at time.Time) airflow.DeadlineReference
func AverageRuntime(opts ...AverageRuntimeOptions) airflow.DeadlineReference

// package python
type CallbackOptions struct{ Executor string }        // deadline alerts only
type AsyncCallbackOptions struct{ Queue string }
func CallbackRef(path string, kwargs map[string]any, opts ...CallbackOptions) airflow.Callback
func AsyncCallbackRef(path string, kwargs map[string]any, opts ...AsyncCallbackOptions) airflow.Callback   // deadline alerts only
func DeadlineReferenceRef(path string, kwargs map[string]any) airflow.DeadlineReference
```

## Example

```go
import (
    "time"

    "github.com/apache/airflow/go-sdk/airflow"
    "github.com/apache/airflow/go-sdk/deadline"
    "github.com/apache/airflow/go-sdk/python"
)

func notifyTeam(ctx airflow.CallbackContext) error {
    channel, err := ctx.Client().GetVariable(ctx, "ops_channel")
    if err != nil {
        return err
    }
    ctx.Logger().Info("succeeded", "dag_id", ctx.DagID(), "run_id", ctx.RunID(), "notify", channel)
    return nil
}

func page(ctx airflow.CallbackContext) error {
    ctx.Logger().Error("failed", "dag_id", ctx.DagID(), "reason", ctx.Reason())
    return nil
}

func pageTask(ctx airflow.CallbackContext) error {
    ti, _ := ctx.TaskInstance()
    ctx.Logger().Error("task failed", "task_id", ti.TaskID, "try", ti.TryNumber, "error", ctx.ErrorMessage())
    return nil
}

func escalate(ctx airflow.CallbackContext) error {
    if d, ok := ctx.MissedDeadline(); ok {
        ctx.Logger().Error("missed deadline", "dag_id", ctx.DagID(), "deadline", d.DeadlineTime)
    }
    return nil
}

func newDag() *airflow.DagRef {
    dag := airflow.Dag("daily_report", airflow.DagSpec{
        Queue:             "golang",
        OnSuccessCallback: []airflow.Callback{airflow.CallbackFunc(notifyTeam),
            python.CallbackRef("my_plugin.alerts.notify", map[string]any{"channel": "#ops"})},
        OnFailureCallback: []airflow.Callback{airflow.CallbackFunc(page)},
        Deadline: []airflow.DeadlineAlert{
            {Name: "sla", Reference: deadline.DagRunQueuedAt(), Interval: time.Hour,
                Callback: airflow.CallbackFunc(escalate)},
            {Reference: deadline.DagRunLogicalDate(), Interval: 2 * time.Hour,
                Callback: python.CallbackRef("my_plugin.alerts.page", nil, python.CallbackOptions{Executor: "CeleryExecutor"})},
            {Reference: deadline.FixedDatetime(time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)),
                Callback: python.AsyncCallbackRef("my_plugin.alerts.slack", map[string]any{"channel": "#ops"},
                    python.AsyncCallbackOptions{Queue: "default"})},
            {Name: "slow", Reference: deadline.AverageRuntime(deadline.AverageRuntimeOptions{MaxRuns: 10, MinRuns: 3}),
                Interval: 10 * time.Minute, Callback: airflow.CallbackFunc(escalate)},
            {Name: "batch", Reference: python.DeadlineReferenceRef("my_plugin.deadlines.UpstreamBatchLanded",
                map[string]any{"batch": "eu"}), Interval: 30 * time.Minute, Callback: airflow.CallbackFunc(escalate)},
        },
    })
    // An anonymous function is fine outside a deadline alert.
    dag.Task(load, airflow.TaskSpec{
        OnExecuteCallback: []airflow.Callback{airflow.CallbackFunc(func(ctx airflow.CallbackContext) error {
            ctx.Logger().Info("starting")
            return nil
        })},
        OnFailureCallback: []airflow.Callback{airflow.CallbackFunc(pageTask),
            python.CallbackRef("airflow.providers.smtp.notifications.smtp.SmtpNotifier",
                map[string]any{"to": "oncall@example.com"})},
        OnRetryCallback:   []airflow.Callback{airflow.CallbackFunc(pageTask)},
        OnSkippedCallback: []airflow.Callback{airflow.CallbackFunc(func(ctx airflow.CallbackContext) error {
            ti, _ := ctx.TaskInstance()
            ctx.Logger().Info("skipped", "task_id", ti.TaskID)
            return nil
        })},
    })
    return dag
}
```

## Consequences

- `internal/genspec` stops excluding `deadline`, adds the callback fields and leaves out
  `email_on_failure` and `email_on_retry`; the serializer writes `has_on_*_callback` from the
  callback fields. It also writes the Python references to `callback_defs` and the callback types
  with a function to `sdk_callback_types`, in `partial_kwargs` for a mapped task (core ADR-0020
  decision 2).
- The runtime handles the callback startup messages of core ADR-0020 beside `StartupDetails`, and
  sends `TaskStarted`, with the task's metadata, as its first message. `TaskState` and `RetryTask`
  carry the failure message in their new `error`.
- `capabilities.yaml` marks `dag-callbacks`, the `dag-definition` entry of `task-callbacks` and
  `listeners`, through Python listeners, as supported. The `stub-task-handler` entry of
  `task-callbacks` stays unsupported. The new
  `deadline-alerts` capability goes into `CAPABILITY_DIMENSIONS` of the compat matrix script with
  its group and tier, and is marked supported for Python references only until ADR-0022 is
  implemented.
