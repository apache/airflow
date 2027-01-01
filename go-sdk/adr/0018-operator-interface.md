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


# 18. Operator interface

Date: 2026-12-15

## Status

Proposed.

## Context

Core ADR-0027 defines the operator interface and its lifecycle. This ADR records the Go spelling. On main, a task
is a Go function given to `DagRef.Task` or `airflow.TaskHandler`.

## Decision

1. `airflow.Operator[A, R]` has `Execute`. `PreExecuter`, `PostExecuter` and `Killer` are optional interfaces
   that the runtime finds with a type assertion.
2. `A` is the operator's arguments struct. A field of type `airflow.Templated[T]` is a template field. `Of` sets
   it to a literal, and `ResultOf` sets it to another task's result. These are operator argument types, not Dag
   params.
3. A provider declares an operator with `provider.Define(meta, newOperator)` (Go ADR 17). `newOperator` runs once
   per task run, so `OnKill` sees only that run's state. The call returns a function from arguments to an
   `airflow.OperatorTask`, which `DagRef.Task` adds like a task function.
4. On SIGTERM `OnKill` runs first, while `Execute` is still running, and `actx` is cancelled when `OnKill` returns. On
   a timeout `actx` is cancelled first. `OnKill` gets a context of its own. Its deadline is the shorter of the SDK's grace
   period and `killed_task_cleanup_time`, which the coordinator passes as `AIRFLOW__CORE__KILLED_TASK_CLEANUP_TIME`.
   The runner waits for `OnKill` before it reports the final state (ADR-0027).
5. Scheduling arguments are the `airflow.TaskSpec` given to `DagRef.Task`.
6. An operator without a result uses `airflow.NoResult` as `R`, and pushes no `return_value`. Every other `R` is pushed,
   `""` and a nil pointer included, as a task function's `(T, error)` result is today. Task functions never return
   `airflow.NoResult`. `TaskOperator` returns it for one that returns only an `error`.

## Signature

```go
package airflow

type Operator[A, R any] interface {
    Execute(actx Context, args A) (R, error)
}

// NoResult is the R of an operator that pushes no return_value.
type NoResult struct{}

// PreExecuter is optional. The runtime calls PreExecute after rendering and before Execute.
type PreExecuter[A any] interface {
    PreExecute(actx Context, args A) error
}

// PostExecuter is optional. The runtime calls PostExecute after Execute and before it pushes the result.
type PostExecuter[A, R any] interface {
    PostExecute(actx Context, args A, result R) error
}

// Killer is optional. OnKill runs once when the task is killed or times out, with a context that has a deadline.
// On a kill, Execute is still running and actx is cancelled after OnKill returns.
// On a timeout, actx is already cancelled.
type Killer interface {
    OnKill(ctx context.Context)
}

// Templated is an operator argument that Airflow renders before PreExecute.
type Templated[T any] struct {
    // contains filtered or unexported fields
}

// Of sets a literal. A string may hold a Jinja template.
func Of[T any](value T) Templated[T]

// ResultOf sets the return_value XCom of task, and makes task an upstream of the operator's task.
func ResultOf[T any](task *TaskRef) Templated[T]

// Value returns the rendered value. Call it inside the operator.
func (t Templated[T]) Value() T

// OperatorTask is an operator with its arguments. DagRef.Task and TaskGroupRef.Task add it as a task.
type OperatorTask interface {
    // contains filtered or unexported methods
}
```

## Tasks as operators

```go
package execution

// TaskOperator runs a task function, from DagRef.Task or airflow.TaskHandler, as an Operator.
// args are the bound arguments after the Context, in order. The result is airflow.NoResult for a function that
// returns only an error.
type TaskOperator struct {
    // contains filtered or unexported fields
}

func (o TaskOperator) Execute(actx airflow.Context, args []any) (any, error)
```

| Task | Becomes |
|---|---|
| `dag.Task(fn, opts...)` | `TaskOperator` |
| `airflow.TaskHandler(dagID, taskID, fn)` | `TaskOperator` |
| `provider.Define(meta, newOperator)` | `newOperator()` |

`executeTask` in `pkg/execution/task_runner.go` runs the ADR-0027 steps for all of them.

## Reference implementations

```go
package example

import (
    "bytes"
    "context"
    "encoding/json"
    "fmt"
    "net/http"
    "os/exec"
    "strings"
    "sync/atomic"
    "time"

    "github.com/apache/airflow/go-sdk/airflow"
    "github.com/apache/airflow/go-sdk/provider"
)

const module = "airflow.providers.go.example.operators"

type BashArgs struct {
    BashCommand airflow.Templated[string] `airflow:"bash_command,required"`
    Env         map[string]string         `airflow:"env"`
}

type Bash struct{}

func (Bash) Execute(actx airflow.Context, args BashArgs) (string, error) {
    cmd := exec.CommandContext(actx, "bash", "-c", args.BashCommand.Value())
    for k, v := range args.Env {
        cmd.Env = append(cmd.Env, k+"="+v)
    }
    out, err := cmd.Output()
    lines := strings.Split(strings.TrimSpace(string(out)), "\n")
    return lines[len(lines)-1], err
}

var BashOperator = provider.Define(provider.Meta{
    Module: module, ClassName: "BashOperator",
}, func() airflow.Operator[BashArgs, string] { return Bash{} })

type SubmitJobArgs struct {
    ConnID *string                   `airflow:"conn_id"`
    Job    airflow.Templated[string] `airflow:"job,required"`
}

type SubmitJob struct {
    baseURL string
    jobID   atomic.Pointer[string] // OnKill runs on another goroutine
}

var _ airflow.Killer = (*SubmitJob)(nil)

func (o *SubmitJob) PreExecute(actx airflow.Context, args SubmitJobArgs) error {
    connID := "job_default"
    if args.ConnID != nil {
        connID = *args.ConnID
    }
    conn, err := actx.Client().GetConnection(actx, connID)
    if err != nil {
        return err
    }
    o.baseURL = fmt.Sprintf("https://%s:%d", conn.Host, conn.Port)
    return nil
}

type job struct{ ID, State string }

func (o *SubmitJob) send(ctx context.Context, method, path string, body []byte) (job, error) {
    req, err := http.NewRequestWithContext(ctx, method, o.baseURL+path, bytes.NewReader(body))
    if err != nil {
        return job{}, err
    }
    resp, err := http.DefaultClient.Do(req)
    if err != nil {
        return job{}, err
    }
    defer resp.Body.Close()
    if resp.StatusCode >= http.StatusBadRequest {
        return job{}, fmt.Errorf("%s %s: %s", method, path, resp.Status)
    }
    var j job
    return j, json.NewDecoder(resp.Body).Decode(&j)
}

func (o *SubmitJob) Execute(actx airflow.Context, args SubmitJobArgs) (string, error) {
    body, _ := json.Marshal(map[string]string{"job": args.Job.Value()})
    // Submit without actx's cancellation: a kill during the request would drop the reply and lose the job ID.
    sctx, sstop := context.WithTimeout(context.WithoutCancel(actx), 30*time.Second)
    defer sstop()
    submitted, err := o.send(sctx, http.MethodPost, "/jobs", body)
    if err != nil {
        return "", err
    }
    o.jobID.Store(&submitted.ID)
    ended, err := o.send(actx, http.MethodGet, "/jobs/"+submitted.ID+"?wait=true", nil)
    if err != nil && actx.Err() != nil {
        // OnKill may have run before the ID was stored, so cancel here too. actx is done, so use a new context.
        ctx, stop := context.WithTimeout(context.WithoutCancel(actx), 10*time.Second)
        defer stop()
        o.cancelJob(ctx)
    }
    return ended.State, err
}

func (o *SubmitJob) OnKill(ctx context.Context) {
    o.cancelJob(ctx)
}

func (o *SubmitJob) cancelJob(ctx context.Context) {
    id := o.jobID.Load()
    if id == nil {
        return
    }
    req, _ := http.NewRequestWithContext(ctx, http.MethodDelete, o.baseURL+"/jobs/"+*id, nil)
    if resp, err := http.DefaultClient.Do(req); err == nil {
        resp.Body.Close()
    }
}

var SubmitJobOperator = provider.Define(provider.Meta{
    Module: module, ClassName: "SubmitJobOperator",
}, func() airflow.Operator[SubmitJobArgs, string] { return &SubmitJob{} })

func NewDag() *airflow.DagRef {
    dag := airflow.Dag("reference_operators", airflow.DagSpec{Queue: "golang"})
    hello := dag.Task(
        BashOperator(BashArgs{BashCommand: airflow.Of("echo {{ run_id }}")}),
        airflow.TaskSpec{TaskID: "hello", Retries: 2},
    )
    dag.Task(
        SubmitJobOperator(SubmitJobArgs{Job: airflow.ResultOf[string](hello)}),
        airflow.TaskSpec{TaskID: "submit"},
    )
    return dag
}
```

## Consequences

- A method whose signature does not match its optional interface is ignored. An assertion such as
  `var _ airflow.Killer = (*SubmitJob)(nil)` catches that at compile time.
- `PostExecute` takes a result even when there is none: `PostExecute(actx, args, _ airflow.NoResult) error`.
- `Execute` has to pass `actx` to what it waits on. Otherwise it runs until the process is ended.
- `OnKill` can run before `Execute` has stored the job ID, so `Execute` cancels the job when its wait is cancelled. The
  job may be cancelled twice, which has to be harmless.
- A task function needs no change. It runs as a `TaskOperator`.

## Alternatives

Rejected for an operator without a result:

- **`struct{}` as `R`.** The value of a task function that returns `(struct{}, error)` is pushed today, so the runner
  could not tell it from no result.
- **A `VoidOperator` whose `Execute` returns only an `error`.** It also needs its own `Define` and `PostExecuter`.
- **One `Define` that accepts both.** Go cannot infer `A`, and a wrong `Execute` fails at startup, not at compile time.
