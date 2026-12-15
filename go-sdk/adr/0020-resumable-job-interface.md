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

1. A job implements `airflow.ResumableJob`. Resuming a failed job is the optional `airflow.FailedJobResumer`
   interface, checked by the helper as the runtime checks other optional interfaces.
2. `airflow.ExecuteResumable(actx, job, opts...)` runs it and returns the job result.
3. Options are functional: `airflow.ExternalIDKey(key)`, `airflow.NotDurable()` and `airflow.NoResumeOnRetry()`.
4. The job ID is `any` and must encode to JSON.

## Example

```go
package main

import "github.com/apache/airflow/go-sdk/airflow"

type sparkJob struct{ spec AppSpec }

func (j sparkJob) SubmitJob(actx airflow.Context) (any, error) { return spark.Submit(actx, j.spec) }

func (sparkJob) JobStatus(actx airflow.Context, id any) (string, error) {
    return spark.Status(actx, id.(string))
}

func (sparkJob) IsJobActive(status string) bool    { return status == "SUBMITTED" || status == "RUNNING" }
func (sparkJob) IsJobSucceeded(status string) bool { return status == "FINISHED" }

func (sparkJob) PollUntilComplete(actx airflow.Context, id any) error {
    return spark.Wait(actx, id.(string))
}

func (sparkJob) JobResult(airflow.Context, any) (any, error) { return nil, nil }

func runSpark(actx airflow.Context) (any, error) {
    return airflow.ExecuteResumable(actx, sparkJob{spec: appSpec}, airflow.ExternalIDKey("spark_app_id"))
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

func (sparkSubmit) Execute(actx airflow.Context, args SparkSubmitArgs) (any, error) {
    job := sparkJob{spec: AppSpec{Name: args.Name.Value()}}
    return airflow.ExecuteResumable(actx, job, airflow.ExternalIDKey("spark_app_id"))
}

var SparkSubmitOperator = provider.Define(provider.Meta{
    Module: "airflow.providers.go.apache.spark.operators.spark", ClassName: "SparkSubmitOperator",
}, func() airflow.Operator[SparkSubmitArgs, any] { return sparkSubmit{} })
```

## Signature

```go
// package airflow

type ResumableJob interface {
    SubmitJob(actx Context) (any, error)
    JobStatus(actx Context, id any) (string, error)
    IsJobActive(status string) bool
    IsJobSucceeded(status string) bool
    PollUntilComplete(actx Context, id any) error
    JobResult(actx Context, id any) (any, error)
}

// FailedJobResumer is optional. It returns the ID to poll, or nil to submit a new job.
type FailedJobResumer interface {
    ResumeFailedJob(actx Context, id any, status string) (any, error)
}

type ResumableOption func(*resumableOptions)

func ExternalIDKey(key string) ResumableOption // default "remote_job_id"
func NotDurable() ResumableOption              // skip the __airflow_durable__ record
func NoResumeOnRetry() ResumableOption         // always submit a new job

func ExecuteResumable(actx Context, job ResumableJob, opts ...ResumableOption) (any, error)
```

## Consequences

`PollUntilComplete` gets the task's context, so it stops when the task is cancelled.
