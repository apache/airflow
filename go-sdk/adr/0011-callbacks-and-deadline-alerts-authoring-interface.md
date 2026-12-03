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
   `has_on_*_callback` flags, which the serializer sets when a field is non-empty. The serializer keeps copying
   `DagSpec.Queue` into each task that sets none, and also writes it as `default_args.queue`, the
   queue the Dag callbacks and function deadline callbacks run on. It rejects a Dag that has such a
   callback but no `Queue`.
2. **A callback is an `airflow.CallbackFunc` or a `python.CallbackRef`.** A `CallbackFunc` takes an
   `airflow.CallbackContext`, which embeds `context.Context` and gives the client, the logger and
   the callback's details in core ADR-0020's shape, which follows ADR-0018. `TaskInstance()`
   returns the task instance and whether there is one, since only a task callback has one; its
   nested `DagRun` is nil when the request has no run context, as for a task that ended in the
   triggerer. `DagRun()` does the same for a Dag or deadline callback. A returned error or a panic
   is logged; through `execute_callback` it also fails the run. There the client serves what the
   callback supervisor serves (core ADR-0020 decision 5), and task-scoped calls such as XCom writes
   and the task state store return an error. The missed deadline is `MissedDeadline()`, since
   `Deadline()` belongs to the embedded `context.Context`, and the error message is
   `ErrorMessage()`, so the context does not satisfy `error`.
3. **`DagSpec.Deadline` takes `[]airflow.DeadlineAlert`.** Built-in references come from the
   `deadline` package, and a custom reference is `python.DeadlineReferenceRef`. `Interval` is a
   `time.Duration`. An alert whose callback is a `CallbackFunc` must have a `Name` unique in the
   Dag.
4. **`airflow.Callback` and `airflow.DeadlineCallback` are separate interfaces.** A sync callback
   implements both; `python.AsyncCallbackRef` implements only `DeadlineCallback`, so the compiler
   rejects it outside a deadline alert. Each interface has one exported method, since a type in
   another package cannot implement an unexported one. The `Executor` option of `python.CallbackRef`
   is rejected at registration outside a deadline alert.
5. **`TaskSpec` drops `EmailOnFailure` and `EmailOnRetry`.** Core ADR-0020 adds no task email, so
   the fields would never take effect. A failure or retry email is
   `python.CallbackRef("airflow.providers.smtp.notifications.smtp.SmtpNotifier", ...)`.

## Signatures

```go
// package airflow
type Callback interface{ CallbackJSON() map[string]any }          // nil for a CallbackFunc
type DeadlineCallback interface{ DeadlineCallbackJSON() map[string]any }
type CallbackFunc func(ctx CallbackContext) error                 // implements both

type CallbackContext struct{ context.Context /* unexported */ }
func (c CallbackContext) Client() sdk.Client
func (c CallbackContext) Logger() *slog.Logger
func (c CallbackContext) Source() CallbackSource                  // SourceTask, SourceDag, SourceDeadline
func (c CallbackContext) TaskInstance() (TaskInstance, bool)      // task callbacks; ADR-0018's ti, DagRun *DagRun
func (c CallbackContext) DagRun() (DagRun, bool)                  // Dag and deadline callbacks
func (c CallbackContext) ErrorMessage() string                    // failure and retry callbacks
func (c CallbackContext) Reason() string                          // Dag callbacks
func (c CallbackContext) MissedDeadline() (DeadlineInfo, bool)    // DeadlineInfo{ID string; DeadlineTime time.Time}

type DagSpec struct {
    OnSuccessCallback, OnFailureCallback []Callback
    Deadline                             []DeadlineAlert
    /* ... */
}
type TaskSpec struct {
    OnExecuteCallback, OnSuccessCallback, OnFailureCallback []Callback
    OnRetryCallback, OnSkippedCallback                      []Callback
    /* ... */
}
type DeadlineReference interface{ DeadlineReferenceJSON() map[string]any }
type DeadlineAlert struct {
    Name      string                // required, and unique in the Dag, for a CallbackFunc
    Reference DeadlineReference
    Interval  time.Duration
    Callback  DeadlineCallback
}

// package deadline
type AverageRuntimeOptions struct{ MaxRuns, MinRuns int }   // 0 takes Python's default
func DagRunLogicalDate() airflow.DeadlineReference
func DagRunQueuedAt() airflow.DeadlineReference
func FixedDatetime(at time.Time) airflow.DeadlineReference
func AverageRuntime(opts ...AverageRuntimeOptions) airflow.DeadlineReference

// package python
type CallbackOptions struct{ Executor string }              // deadline alerts only
type AsyncCallbackOptions struct{ Queue string }
type SyncCallback interface{ airflow.Callback; airflow.DeadlineCallback }
func CallbackRef(path string, kwargs map[string]any, opts ...CallbackOptions) SyncCallback
func AsyncCallbackRef(path string, kwargs map[string]any, opts ...AsyncCallbackOptions) airflow.DeadlineCallback
func DeadlineReferenceRef(path string, kwargs map[string]any) airflow.DeadlineReference
```

## Example

```go
import (
    "fmt"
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
    run, _ := ctx.DagRun()
    ctx.Logger().Info("succeeded", "dag_id", run.DagID, "run_id", run.RunID, "notify", channel)
    return nil
}

func page(ctx airflow.CallbackContext) error {
    run, _ := ctx.DagRun()
    ctx.Logger().Error("failed", "dag_id", run.DagID, "reason", ctx.Reason())
    return nil
}

func pageTask(ctx airflow.CallbackContext) error {
    ti, _ := ctx.TaskInstance()
    ctx.Logger().Error("task failed", "task_id", ti.TaskID, "try", ti.TryNumber, "error", ctx.ErrorMessage())
    return nil
}

func escalate(ctx airflow.CallbackContext) error {
    run, _ := ctx.DagRun()
    if d, ok := ctx.MissedDeadline(); ok {
        return fmt.Errorf("%s missed %s", run.DagID, d.DeadlineTime)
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
  callback fields.
- The runtime handles the callback startup messages of core ADR-0020 beside `StartupDetails`, and
  sends `TaskStarted`, with the task's metadata, as its first message. `TaskState` and `RetryTask`
  carry the failure message in their new `error`.
- `capabilities.yaml` marks `dag-callbacks`, the `dag-definition` entry of `task-callbacks` and
  `listeners`, through Python listeners, as supported. The `stub-task-handler` entry of
  `task-callbacks` stays unsupported. The new
  `deadline-alerts` capability goes into `CAPABILITY_DIMENSIONS` of the compat matrix script with
  its group and tier, and is marked supported.
