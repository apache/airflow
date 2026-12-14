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

Date: 2026-12-14

## Status

Proposed.

## Context

Core ADR-0026 defines the operator interface and its lifecycle. This ADR records the Go spelling.

## Decision

1. `airflow.Operator[A, R]` has `Execute`. `PreExecuter`, `PostExecuter` and `Killer` are optional interfaces
   that the runtime finds with a type assertion.
2. `A` is the arguments struct of the provider branch. A field of type `airflow.Templated[T]` is a template field.
3. `provider.DefineOperator` registers an operator type. It takes a constructor, so each task run gets a fresh
   value and `OnKill` sees only that run's state. `provider.Define` keeps taking a plain function.
4. `actx` is cancelled first, then `OnKill` runs with a fresh context that has a short deadline.
5. Scheduling arguments are the `airflow.TaskSpec` given to `dag.Task`.

## Signature

```go
package airflow

type Operator[A, R any] interface {
    Execute(actx Context, args A) (R, error)
}

// PreExecuter is optional. The runtime calls PreExecute after rendering and before Execute.
type PreExecuter[A any] interface {
    PreExecute(actx Context, args A) error
}

// PostExecuter is optional. The runtime calls PostExecute after Execute and before it pushes the result.
type PostExecuter[A, R any] interface {
    PostExecute(actx Context, args A, result R) error
}

// Killer is optional. OnKill runs after actx is cancelled, with a context that has a short deadline.
type Killer interface {
    OnKill(ctx context.Context)
}
```

```go
package provider

func Define[A, R any](meta Meta, execute func(actx airflow.Context, args A) (R, error)) func(args A) airflow.OperatorTask

func DefineOperator[A, R any](meta Meta, newOperator func() airflow.Operator[A, R]) func(args A) airflow.OperatorTask
```

## Tasks as operators

```go
// package airflow, internal. args are the bound arguments after the Context, in order.
type funcOperator struct {
    call func(actx Context, args []any) (any, error)
}

func (f funcOperator) Execute(actx Context, args []any) (any, error) { return f.call(actx, args) }
```

| Task | Becomes |
|---|---|
| `dag.Task(fn, opts...)` | `funcOperator`, built in `addTask` |
| `airflow.TaskHandler(dagID, taskID, fn)` | `funcOperator`, built in `TaskHandler` |
| `provider.Define(meta, fn)` | an operator with only `Execute` |
| `provider.DefineOperator(meta, newOp)` | `newOp()` |

`executeTask` in `pkg/execution/task_runner.go` runs the ADR-0026 steps for all of them.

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

var BashOperator = provider.DefineOperator(provider.Meta{
    Module: module, ClassName: "BashOperator",
}, func() airflow.Operator[BashArgs, string] { return Bash{} })

type SubmitJobArgs struct {
    ConnID *string                   `airflow:"conn_id"`
    Job    airflow.Templated[string] `airflow:"job,required"`
}

type SubmitJob struct {
    baseURL string
    jobID   string
}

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

func (o *SubmitJob) Execute(actx airflow.Context, args SubmitJobArgs) (string, error) {
    body, _ := json.Marshal(map[string]string{"job": args.Job.Value()})
    req, err := http.NewRequestWithContext(actx, http.MethodPost, o.baseURL+"/jobs?wait=true", bytes.NewReader(body))
    if err != nil {
        return "", err
    }
    resp, err := http.DefaultClient.Do(req)
    if err != nil {
        return "", err
    }
    defer resp.Body.Close()
    var job struct{ ID, State string }
    if err := json.NewDecoder(resp.Body).Decode(&job); err != nil {
        return "", err
    }
    o.jobID = job.ID
    return job.State, nil
}

func (o *SubmitJob) OnKill(ctx context.Context) {
    if o.jobID == "" {
        return
    }
    req, _ := http.NewRequestWithContext(ctx, http.MethodDelete, o.baseURL+"/jobs/"+o.jobID, nil)
    if resp, err := http.DefaultClient.Do(req); err == nil {
        resp.Body.Close()
    }
}

var SubmitJobOperator = provider.DefineOperator(provider.Meta{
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

- Existing `provider.Define` functions keep working.
- A method whose signature does not match its optional interface is ignored. An assertion such as
  `var _ airflow.Killer = (*SubmitJob)(nil)` catches that at compile time.
