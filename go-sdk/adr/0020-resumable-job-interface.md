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

# 20. Resumable job interface

Date: 2026-12-14

## Status

Proposed.

## Context

A resumable job stores its external ID in the task state store, so a retry reconnects to the job instead of submitting
a new one. The contract and the per-try decision are in
[`airflow-core/adr/lang-sdk/0030`](../../airflow-core/adr/lang-sdk/0030-resumable-jobs-across-lang-sdks.md). This
ADR records the Go spelling.

## Decision

1. A job implements `airflow.ResumableJob[ID, R]`, where `R` is its result. Resuming a failed job is the optional
   `airflow.FailedJobResumer[ID]` interface, checked by the helper as the runtime checks other optional interfaces.
2. `airflow.ExecuteResumable(actx, job, opts...)` runs it and returns the job's `R`. A job without a result uses
   `airflow.NoResult` as `R`, as an operator does (Go ADR 18). A task function that runs one returns only an `error`.
3. Options are functional: `airflow.ExternalIDKey(key)`, `airflow.NotDurable()`, `airflow.NoResumeOnRetry()`,
   `airflow.ResumeStatusChecks(n)` and `airflow.ResumeStatusCheckInterval(d)`.
4. `ID` is any type that encodes to JSON. The helper decodes the stored ID into `ID` with
   [`UnmarshalJSONValue`](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/go-sdk/sdk/sdk.go#L184-L191), so the ID has the same type on a retry as on the first try.
5. The helper stores a new ID with `context.WithoutCancel(actx)` and a 10 second timeout, because
   `TaskStateStore().Set` with a cancelled context sends nothing. A `SubmitJob` sends its request the same way.

## Example

```go
package main

import (
    "context"
    "time"

    "github.com/apache/airflow/go-sdk/airflow"
)

type sparkJob struct{ spec AppSpec }

func (j sparkJob) SubmitJob(actx airflow.Context) (string, error) {
    // A cancel during the request would drop the reply and lose the job ID.
    ctx, stop := context.WithTimeout(context.WithoutCancel(actx), 30*time.Second)
    defer stop()
    return spark.Submit(ctx, j.spec)
}

func (sparkJob) JobStatus(actx airflow.Context, id string) (string, error) {
    return spark.Status(actx, id)
}

func (sparkJob) IsJobActive(status string) bool    { return status == "SUBMITTED" || status == "RUNNING" }
func (sparkJob) IsJobSucceeded(status string) bool { return status == "FINISHED" }

func (sparkJob) PollUntilComplete(actx airflow.Context, id string) error {
    return spark.Wait(actx, id)
}

func (sparkJob) JobResult(airflow.Context, string) (airflow.NoResult, error) {
    return airflow.NoResult{}, nil
}

func runSpark(actx airflow.Context) error {
    _, err := airflow.ExecuteResumable(actx, sparkJob{spec: appSpec}, airflow.ExternalIDKey("spark_app_id"))
    return err
}

func newDag() *airflow.DagRef {
    dag := airflow.Dag("spark_example", airflow.DagSpec{})
    dag.Task(runSpark)
    return dag
}
```

An operator calls it from `Execute` (Go ADR 18):

```go
type SparkSubmitArgs struct {
    Name airflow.Templated[string] `airflow:"name,required"`
}

type sparkSubmit struct{}

func (sparkSubmit) Execute(actx airflow.Context, args SparkSubmitArgs) (airflow.NoResult, error) {
    job := sparkJob{spec: AppSpec{Name: args.Name.Value()}}
    return airflow.ExecuteResumable(actx, job, airflow.ExternalIDKey("spark_app_id"))
}

var SparkSubmitOperator = provider.Define(provider.Meta{
    Module: "airflow.providers.go.apache.spark.operators.spark", ClassName: "SparkSubmitOperator",
}, func() airflow.Operator[SparkSubmitArgs, airflow.NoResult] { return sparkSubmit{} })
```

## Signature

```go
// package airflow

type ResumableJob[ID, R any] interface {
    SubmitJob(actx Context) (ID, error)
    JobStatus(actx Context, id ID) (string, error)
    IsJobActive(status string) bool
    IsJobSucceeded(status string) bool
    PollUntilComplete(actx Context, id ID) error
    JobResult(actx Context, id ID) (R, error)
}

// FailedJobResumer is optional. It returns the ID to poll, or nil to submit a new job.
type FailedJobResumer[ID any] interface {
    ResumeFailedJob(actx Context, id ID, status string) (*ID, error)
}

type ResumableOption func(*resumableOptions)

func ExternalIDKey(key string) ResumableOption                  // default "remote_job_id"
func NotDurable() ResumableOption                               // store no job ID, so a retry submits a new job
func NoResumeOnRetry() ResumableOption                          // skip ResumeFailedJob; an active job still reconnects
func ResumeStatusChecks(n int) ResumableOption                  // default 3
func ResumeStatusCheckInterval(d time.Duration) ResumableOption // default 10 * time.Second

func ExecuteResumable[ID, R any](actx Context, job ResumableJob[ID, R], opts ...ResumableOption) (R, error)
```

## Consequences

- `PollUntilComplete` gets the task's context. It has to pass that context to what it waits on, and return the error, to
  stop when the task is killed or times out.
- A `ResumeFailedJob` whose signature does not match is ignored. An assertion such as
  `var _ airflow.FailedJobResumer[string] = sparkJob{}` catches that at compile time.
